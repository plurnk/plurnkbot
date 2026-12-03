// {§plurnkbot-chat-bridge}
// Passive SSE Watch client for plurnk-service GET /notifications?passive=1 validated directly
// against @plurnk/plurnk-contracts (DaemonNotificationEnvelope + Validator.assertDaemonNotification).
import {
    Validator,
    type DaemonNotificationEnvelope,
    type DaemonNotificationEvent,
    type NotificationsResync,
    type NotificationsSnapshot,
} from "@plurnk/plurnk-contracts";

export const SUBSCRIBED_NOTIFICATION_EVENTS: readonly DaemonNotificationEvent[] = Object.freeze([
    "workspace/created",
    "workspace/renamed",
    "workspace/deleted",
    "session/created",
    "session/replied",
    "loop/started",
    "loop/terminated",
] as const);

const STABLE_CONNECTION_MS = 10_000;
const DEFAULT_INITIAL_RECONNECT_MS = 250;
const DEFAULT_MAX_RECONNECT_MS = 5_000;

export type {
    DaemonNotificationEnvelope,
    DaemonNotificationEvent,
    NotificationsResync,
    NotificationsSnapshot,
};

export type DaemonEventEnvelope = Exclude<
    DaemonNotificationEnvelope,
    { readonly event: "notifications/snapshot" | "notifications/resync" }
>;

export interface SseFrame {
    readonly event: string;
    readonly data: string;
    readonly id: string | null;
    readonly retryMs: number | null;
}

export interface NotificationsClientOptions {
    readonly daemonOrigin: string;
    readonly passive?: boolean;
    readonly getBearerToken?: () => Promise<string | null>;
    readonly fetchImpl?: typeof globalThis.fetch;
    readonly initialReconnectMs?: number;
    readonly maxReconnectMs?: number;
    readonly onEvent: (envelope: DaemonEventEnvelope) => void | Promise<void>;
    readonly onSnapshot?: (snapshot: NotificationsSnapshot) => void | Promise<void>;
    readonly onResync?: (resync: NotificationsResync) => void | Promise<void>;
    readonly onConnect?: () => void | Promise<void>;
    readonly onError?: (error: unknown) => void;
}

export class SseParser {
    #buffer = "";
    #firstChunk = true;
    #eventType = "message";
    #dataLines: string[] = [];
    #hasData = false;
    #lastEventId: string | null = null;
    #retryMs: number | null = null;

    push(chunk: string): SseFrame[] {
        let input = chunk;
        if (this.#firstChunk) {
            this.#firstChunk = false;
            if (input.startsWith("\uFEFF")) {
                input = input.slice(1);
            }
        }
        this.#buffer += input;
        const lines = this.#buffer.split(/\r\n|\r|\n/u);
        this.#buffer = lines.pop() ?? "";
        const frames: SseFrame[] = [];
        for (const line of lines) {
            const frame = this.#processLine(line);
            if (frame !== null) {
                frames.push(frame);
            }
        }
        return frames;
    }

    flush(): SseFrame[] {
        if (this.#buffer.length === 0) {
            return [];
        }
        const trailing = this.#buffer;
        this.#buffer = "";
        const frames: SseFrame[] = [];
        const first = this.#processLine(trailing);
        if (first !== null) frames.push(first);
        const end = this.#processLine("");
        if (end !== null) frames.push(end);
        return frames;
    }

    #processLine(line: string): SseFrame | null {
        if (line === "") {
            if (!this.#hasData) {
                this.#eventType = "message";
                return null;
            }
            const frame: SseFrame = {
                event: this.#eventType || "message",
                data: this.#dataLines.join("\n"),
                id: this.#lastEventId,
                retryMs: this.#retryMs,
            };
            this.#eventType = "message";
            this.#dataLines = [];
            this.#hasData = false;
            return frame;
        }
        if (line.startsWith(":")) {
            return null;
        }
        const colon = line.indexOf(":");
        let field = line;
        let value = "";
        if (colon !== -1) {
            field = line.slice(0, colon);
            value = line.slice(colon + 1);
            if (value.startsWith(" ")) {
                value = value.slice(1);
            }
        }
        if (field === "event") {
            this.#eventType = value;
        } else if (field === "data") {
            this.#dataLines.push(value);
            this.#hasData = true;
        } else if (field === "id") {
            if (!value.includes("\0")) {
                this.#lastEventId = value;
            }
        } else if (field === "retry" && /^\d+$/u.test(value)) {
            this.#retryMs = Number(value);
        }
        return null;
    }
}

export function buildNotificationsUrl(
    daemonOrigin: string,
    options: { readonly passive?: boolean } = {},
): string {
    const url = new URL("/notifications", daemonOrigin);
    for (const eventName of SUBSCRIBED_NOTIFICATION_EVENTS) {
        url.searchParams.append("event", eventName);
    }
    if (options.passive !== false) {
        url.searchParams.set("passive", "1");
    }
    return url.toString();
}

export default class NotificationsClient {
    readonly #url: string;
    readonly #getBearerToken: (() => Promise<string | null>) | undefined;
    readonly #fetchImpl: typeof globalThis.fetch;
    readonly #initialReconnectMs: number;
    readonly #maxReconnectMs: number;
    readonly #onEvent: NotificationsClientOptions["onEvent"];
    readonly #onSnapshot: NotificationsClientOptions["onSnapshot"];
    readonly #onResync: NotificationsClientOptions["onResync"];
    readonly #onConnect: NotificationsClientOptions["onConnect"];
    readonly #onError: NotificationsClientOptions["onError"];
    #stopped = false;
    #started = false;
    #lastEventId: string | null = null;
    #retryOverrideMs: number | null = null;
    #attempt = 0;
    #abortController: AbortController | null = null;
    #reconnectTimer: NodeJS.Timeout | null = null;
    #resolveReconnect: (() => void) | null = null;
    #stableTimer: NodeJS.Timeout | null = null;
    #loopPromise: Promise<void> | null = null;
    #connected = false;
    #connectedWaiters = new Set<() => void>();

    constructor(options: NotificationsClientOptions) {
        this.#url = buildNotificationsUrl(options.daemonOrigin, {
            ...(options.passive !== undefined ? { passive: options.passive } : {}),
        });
        this.#getBearerToken = options.getBearerToken;
        this.#fetchImpl = options.fetchImpl ?? globalThis.fetch;
        this.#initialReconnectMs = options.initialReconnectMs ?? DEFAULT_INITIAL_RECONNECT_MS;
        this.#maxReconnectMs = options.maxReconnectMs ?? DEFAULT_MAX_RECONNECT_MS;
        this.#onEvent = options.onEvent;
        this.#onSnapshot = options.onSnapshot;
        this.#onResync = options.onResync;
        this.#onConnect = options.onConnect;
        this.#onError = options.onError;
    }

    start(): void {
        if (this.#started || this.#stopped) {
            return;
        }
        this.#started = true;
        this.#loopPromise = this.#runLoop();
    }

    async waitUntilConnected(timeoutMs = 500): Promise<boolean> {
        if (this.#connected) return true;
        if (this.#stopped) return false;
        return await new Promise<boolean>((resolve) => {
            const onConnected = (): void => {
                clearTimeout(timer);
                this.#connectedWaiters.delete(onConnected);
                resolve(true);
            };
            const timer = setTimeout(() => {
                this.#connectedWaiters.delete(onConnected);
                resolve(this.#connected);
            }, timeoutMs);
            timer.unref?.();
            this.#connectedWaiters.add(onConnected);
        });
    }

    async stop(): Promise<void> {
        this.#stopped = true;
        if (this.#reconnectTimer !== null) {
            clearTimeout(this.#reconnectTimer);
            this.#reconnectTimer = null;
        }
        if (this.#resolveReconnect !== null) {
            const wake = this.#resolveReconnect;
            this.#resolveReconnect = null;
            wake();
        }
        if (this.#stableTimer !== null) {
            clearTimeout(this.#stableTimer);
            this.#stableTimer = null;
        }
        this.#abortController?.abort();
        this.#abortController = null;
        if (this.#loopPromise !== null) {
            await this.#loopPromise.catch(() => undefined);
            this.#loopPromise = null;
        }
    }

    async #runLoop(): Promise<void> {
        while (!this.#stopped) {
            const controller = new AbortController();
            this.#abortController = controller;
            try {
                await this.#consumeOnce(controller.signal);
            } catch (error) {
                if (this.#stopped || controller.signal.aborted) {
                    break;
                }
                this.#onError?.(error);
            } finally {
                if (this.#stableTimer !== null) {
                    clearTimeout(this.#stableTimer);
                    this.#stableTimer = null;
                }
                if (this.#abortController === controller) {
                    this.#abortController = null;
                }
            }
            if (this.#stopped) {
                break;
            }
            this.#attempt += 1;
            const backoff =
                this.#retryOverrideMs ??
                Math.min(
                    this.#maxReconnectMs,
                    this.#initialReconnectMs * 2 ** Math.min(this.#attempt - 1, 6),
                );
            await this.#waitDelay(backoff);
        }
    }

    async #consumeOnce(signal: AbortSignal): Promise<void> {
        const bearerToken =
            this.#getBearerToken !== undefined ? await this.#getBearerToken() : null;
        const headers: Record<string, string> = {
            Accept: "text/event-stream",
            "Cache-Control": "no-store",
            ...(bearerToken !== null && bearerToken.length > 0
                ? { Authorization: `Bearer ${bearerToken}` }
                : {}),
        };
        if (this.#lastEventId !== null) {
            headers["Last-Event-ID"] = this.#lastEventId;
        }

        const response = await this.#fetchImpl(this.#url, {
            method: "GET",
            headers,
            signal,
        });
        if (!response.ok) {
            throw new Error(`Plurnk notifications returned HTTP ${response.status}.`);
        }
        const contentType = (response.headers.get("content-type") ?? "")
            .split(";")[0]
            ?.trim()
            .toLowerCase();
        if (contentType !== "text/event-stream" || response.body === null) {
            throw new Error(
                `Plurnk notifications returned unexpected content-type ${JSON.stringify(contentType || "none")}.`,
            );
        }

        this.#stableTimer = setTimeout(() => {
            this.#attempt = 0;
        }, STABLE_CONNECTION_MS);
        this.#stableTimer.unref?.();

        this.#connected = true;
        for (const notify of [...this.#connectedWaiters]) {
            notify();
        }
        await this.#onConnect?.();

        const reader = response.body.getReader();
        const decoder = new TextDecoder("utf-8");
        const parser = new SseParser();
        try {
            for (;;) {
                const { value, done } = await reader.read();
                if (done) break;
                const frames = parser.push(decoder.decode(value, { stream: true }));
                for (const frame of frames) {
                    await this.#dispatchFrame(frame);
                    if (this.#stopped || signal.aborted) return;
                }
            }
            const trailing = parser.push(decoder.decode()).concat(parser.flush());
            for (const frame of trailing) {
                await this.#dispatchFrame(frame);
                if (this.#stopped || signal.aborted) return;
            }
        } finally {
            await reader.cancel().catch(() => undefined);
        }
    }

    async #dispatchFrame(frame: SseFrame): Promise<void> {
        if (frame.id !== null && frame.id.length > 0) {
            this.#lastEventId = frame.id;
        }
        if (frame.retryMs !== null && frame.retryMs > 0) {
            this.#retryOverrideMs = frame.retryMs;
        }
        let envelope: DaemonNotificationEnvelope;
        try {
            envelope = Validator.assertDaemonNotification(JSON.parse(frame.data) as unknown);
        } catch (error) {
            this.#onError?.(error);
            return;
        }
        if (envelope.event === "notifications/snapshot") {
            await this.#onSnapshot?.(envelope.data);
            return;
        }
        if (envelope.event === "notifications/resync") {
            await this.#onResync?.(envelope.data);
            return;
        }
        await this.#onEvent(envelope);
    }

    #waitDelay(delayMs: number): Promise<void> {
        return new Promise<void>((resolve) => {
            if (this.#stopped) {
                resolve();
                return;
            }
            const finish = (): void => {
                if (this.#resolveReconnect === finish) {
                    this.#resolveReconnect = null;
                }
                if (this.#reconnectTimer === timer) {
                    this.#reconnectTimer = null;
                }
                resolve();
            };
            const timer = setTimeout(finish, delayMs);
            timer.unref?.();
            this.#reconnectTimer = timer;
            this.#resolveReconnect = finish;
        });
    }
}
