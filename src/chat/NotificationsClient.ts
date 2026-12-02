// {§plurnkbot-chat-bridge}
// SSE Watch client for plurnk-service GET /notifications (notifications/snapshot + Last-Event-ID
// replay + session/replied) and reply body extraction helpers.
export const SUBSCRIBED_NOTIFICATION_EVENTS = Object.freeze([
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

export interface DaemonNotificationEnvelope {
    readonly id: number;
    readonly event: string;
    readonly timestamp: number;
    readonly workspaceId: number | null;
    readonly sessionId: number | null;
    readonly data: unknown;
}

export interface NotificationsResyncPayload {
    readonly reason: string;
    readonly epoch: string;
    readonly latestId: number;
}

export interface NotificationsSnapshotWorkspace {
    readonly id: number;
    readonly name: string;
    readonly projectRoot: string | null;
    readonly projectLabel: string | null;
}

export interface NotificationsSnapshotSession {
    readonly workspaceId: number;
    readonly id: number;
    readonly name: string;
}

export interface NotificationsSnapshotPayload {
    readonly reason: string;
    readonly epoch: string;
    readonly latestId: number;
    readonly workspaces: readonly NotificationsSnapshotWorkspace[];
    readonly sessions: readonly NotificationsSnapshotSession[];
    readonly omitted: number;
}

export interface SessionReplySummary {
    readonly id: number;
    readonly coordinate: string;
    readonly completion: 200 | 499;
    readonly at: number;
    readonly excerpt: string;
    readonly continued: boolean;
}

export interface SessionRepliedPayload {
    readonly sessionId: number;
    readonly loopId: number;
    readonly loopSeq: number;
    readonly reply: SessionReplySummary;
}

export interface LogCoordinate {
    readonly loopSeq: number;
    readonly turnSeq: number;
    readonly sequence: number;
}

export interface ExtractedLogReply {
    readonly op: "send" | "done" | "fail";
    readonly text: string;
}

export interface SseFrame {
    readonly event: string;
    readonly data: string;
    readonly id: string | null;
    readonly retryMs: number | null;
}

export interface ProjectedAgentReply {
    readonly entryId: number;
    readonly loopId: number;
    readonly sessionName: string;
    readonly op: "send" | "done" | "fail";
    readonly text: string;
}

export interface NotificationsClientOptions {
    readonly daemonOrigin: string;
    readonly getBearerToken?: () => Promise<string | null>;
    readonly fetchImpl?: typeof globalThis.fetch;
    readonly initialReconnectMs?: number;
    readonly maxReconnectMs?: number;
    readonly onEvent: (envelope: DaemonNotificationEnvelope) => void | Promise<void>;
    readonly onSnapshot?: (snapshot: NotificationsSnapshotPayload) => void | Promise<void>;
    readonly onResync?: (resync: NotificationsResyncPayload) => void | Promise<void>;
    readonly onConnect?: () => void | Promise<void>;
    readonly onError?: (error: unknown) => void;
}

function isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseJsonOrValue(raw: unknown): unknown {
    if (typeof raw !== "string") return raw;
    const trimmed = raw.trim();
    if (trimmed.length === 0) return raw;
    if (
        (trimmed.startsWith("{") && trimmed.endsWith("}")) ||
        (trimmed.startsWith("[") && trimmed.endsWith("]"))
    ) {
        try {
            return JSON.parse(trimmed) as unknown;
        } catch {
            return raw;
        }
    }
    return raw;
}

function asAttrRecord(raw: unknown): Record<string, unknown> {
    const parsed = parseJsonOrValue(raw);
    return isRecord(parsed) ? parsed : {};
}

function extractEntryText(
    parsedTx: unknown,
    attrs: Readonly<Record<string, unknown>>,
    parsedRx: unknown,
): string {
    if (typeof parsedTx === "string" && parsedTx.length > 0) {
        return parsedTx;
    }
    if (isRecord(parsedTx)) {
        if (typeof parsedTx.body === "string" && parsedTx.body.length > 0) {
            return parsedTx.body;
        }
        if (isRecord(parsedTx.body)) {
            if (typeof parsedTx.body.raw === "string" && parsedTx.body.raw.length > 0) {
                return parsedTx.body.raw;
            }
            if (parsedTx.body.json !== undefined && parsedTx.body.json !== null) {
                return typeof parsedTx.body.json === "string"
                    ? parsedTx.body.json
                    : JSON.stringify(parsedTx.body.json);
            }
        }
        for (const key of ["text", "message"]) {
            if (typeof parsedTx[key] === "string" && parsedTx[key].length > 0) {
                return parsedTx[key];
            }
        }
    }
    for (const key of ["body", "content", "text", "message"]) {
        if (typeof attrs[key] === "string" && attrs[key].length > 0) {
            return attrs[key];
        }
    }
    if (isRecord(parsedRx)) {
        for (const key of ["content", "text", "message", "body"]) {
            if (typeof parsedRx[key] === "string" && parsedRx[key].length > 0) {
                return parsedRx[key];
            }
        }
    }
    return "";
}

function extractRepliedToList(parsedRx: unknown): readonly unknown[] | null {
    if (!isRecord(parsedRx)) return null;
    if (Array.isArray(parsedRx.repliedTo)) return parsedRx.repliedTo;
    if (isRecord(parsedRx.receipt) && Array.isArray(parsedRx.receipt.repliedTo)) {
        return parsedRx.receipt.repliedTo;
    }
    return null;
}

export function extractLogEntryReply(rawEntry: unknown): ExtractedLogReply | null {
    if (!isRecord(rawEntry)) return null;
    const op = rawEntry.op;
    if (op !== "send" && op !== "done" && op !== "fail") {
        return null;
    }
    const attrs = asAttrRecord(rawEntry.attrs);
    const parsedTx = parseJsonOrValue(rawEntry.tx);
    const parsedRx = parseJsonOrValue(rawEntry.rx);
    const text = extractEntryText(parsedTx, attrs, parsedRx);
    if (text.trim().length === 0) {
        return null;
    }
    return { op, text };
}

export function parseLogCoordinate(coordinate: string): LogCoordinate | null {
    const match = /^([1-9]\d*)\/([1-9]\d*)\/([1-9]\d*)$/u.exec(coordinate.trim());
    if (match === null) return null;
    const loopSeq = Number(match[1]);
    const turnSeq = Number(match[2]);
    const sequence = Number(match[3]);
    if (
        !Number.isSafeInteger(loopSeq) ||
        !Number.isSafeInteger(turnSeq) ||
        !Number.isSafeInteger(sequence)
    ) {
        return null;
    }
    return { loopSeq, turnSeq, sequence };
}

export function parseSessionReplied(raw: unknown): SessionRepliedPayload | null {
    if (!isRecord(raw)) return null;
    const sessionId = raw.sessionId;
    const loopId = raw.loopId;
    const loopSeq = raw.loopSeq;
    const reply = raw.reply;
    if (
        typeof sessionId !== "number" ||
        typeof loopId !== "number" ||
        typeof loopSeq !== "number" ||
        !isRecord(reply)
    ) {
        return null;
    }
    const id = reply.id;
    const coordinate = reply.coordinate;
    const completion = reply.completion;
    const at = reply.at;
    const excerpt = reply.excerpt;
    const continued = reply.continued;
    if (
        typeof id !== "number" ||
        typeof coordinate !== "string" ||
        coordinate.length === 0 ||
        (completion !== 200 && completion !== 499) ||
        typeof at !== "number" ||
        typeof excerpt !== "string" ||
        typeof continued !== "boolean"
    ) {
        return null;
    }
    return {
        sessionId,
        loopId,
        loopSeq,
        reply: { id, coordinate, completion, at, excerpt, continued },
    };
}

export function parseNotificationsSnapshot(raw: unknown): NotificationsSnapshotPayload | null {
    const candidate = isRecord(raw) && isRecord(raw.data) ? raw.data : raw;
    if (!isRecord(candidate)) return null;
    if (
        typeof candidate.reason !== "string" ||
        typeof candidate.epoch !== "string" ||
        typeof candidate.latestId !== "number" ||
        !Array.isArray(candidate.workspaces) ||
        !Array.isArray(candidate.sessions)
    ) {
        return null;
    }
    const workspaces: NotificationsSnapshotWorkspace[] = [];
    for (const item of candidate.workspaces) {
        if (!isRecord(item) || typeof item.id !== "number" || typeof item.name !== "string") {
            continue;
        }
        workspaces.push({
            id: item.id,
            name: item.name,
            projectRoot: typeof item.projectRoot === "string" ? item.projectRoot : null,
            projectLabel: typeof item.projectLabel === "string" ? item.projectLabel : null,
        });
    }
    const sessions: NotificationsSnapshotSession[] = [];
    for (const item of candidate.sessions) {
        if (
            !isRecord(item) ||
            typeof item.workspaceId !== "number" ||
            typeof item.id !== "number" ||
            typeof item.name !== "string"
        ) {
            continue;
        }
        sessions.push({
            workspaceId: item.workspaceId,
            id: item.id,
            name: item.name,
        });
    }
    return {
        reason: candidate.reason,
        epoch: candidate.epoch,
        latestId: candidate.latestId,
        workspaces,
        sessions,
        omitted: typeof candidate.omitted === "number" ? candidate.omitted : 0,
    };
}

export function projectAgentReply(rawEntry: unknown): ProjectedAgentReply | null {
    if (!isRecord(rawEntry)) return null;
    if (rawEntry.inheritedHistory === true || rawEntry.inheritedHistory === 1) return null;

    const entryId = rawEntry.id;
    const loopId = rawEntry.loopId;
    const sessionName = rawEntry.sessionName;
    const origin = rawEntry.origin;
    const op = rawEntry.op;
    const statusRx = rawEntry.statusRx;

    if (
        typeof entryId !== "number" ||
        typeof loopId !== "number" ||
        typeof sessionName !== "string" ||
        sessionName.length === 0 ||
        typeof origin !== "string" ||
        (op !== "send" && op !== "done" && op !== "fail")
    ) {
        return null;
    }

    const numericStatus = typeof statusRx === "number" ? statusRx : 200;
    if (numericStatus < 200 || numericStatus >= 300) {
        return null;
    }

    const attrs = asAttrRecord(rawEntry.attrs);
    const parsedTx = parseJsonOrValue(rawEntry.tx);
    const parsedRx = parseJsonOrValue(rawEntry.rx);
    const text = extractEntryText(parsedTx, attrs, parsedRx);
    if (text.trim().length === 0) {
        return null;
    }

    const deliveredReply = attrs.kind === "reply";
    if (origin !== "model" && !deliveredReply) {
        return null;
    }

    const repliedTo = extractRepliedToList(parsedRx);
    if (deliveredReply) {
        const matchesSession =
            repliedTo !== null &&
            repliedTo.some(
                (addr) => typeof addr === "string" && addr.startsWith(`message://${sessionName}/`),
            );
        if (!matchesSession) return null;
        return { entryId, loopId, sessionName, op, text };
    }

    const scheme = typeof rawEntry.scheme === "string" ? rawEntry.scheme : null;
    const toAttr = typeof attrs.to === "string" ? attrs.to : "";
    const isInternalPeerTarget =
        scheme === "session" ||
        scheme === "workspace" ||
        toAttr.startsWith("session://") ||
        toAttr.startsWith("workspace://");
    const isExternalResponse =
        !isInternalPeerTarget &&
        (repliedTo !== null ||
            attrs.kind === "response" ||
            attrs.kind === "message" ||
            scheme === null ||
            scheme === "acp" ||
            scheme === "message");

    return isExternalResponse ? { entryId, loopId, sessionName, op, text } : null;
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

export function buildNotificationsUrl(daemonOrigin: string): string {
    const url = new URL("/notifications", daemonOrigin);
    for (const eventName of SUBSCRIBED_NOTIFICATION_EVENTS) {
        url.searchParams.append("event", eventName);
    }
    return url.toString();
}

function parseEnvelope(raw: unknown): DaemonNotificationEnvelope | null {
    if (!isRecord(raw)) return null;
    if (
        typeof raw.id !== "number" ||
        typeof raw.event !== "string" ||
        typeof raw.timestamp !== "number"
    ) {
        return null;
    }
    return {
        id: raw.id,
        event: raw.event,
        timestamp: raw.timestamp,
        workspaceId: typeof raw.workspaceId === "number" ? raw.workspaceId : null,
        sessionId: typeof raw.sessionId === "number" ? raw.sessionId : null,
        data: raw.data,
    };
}

function parseResync(raw: unknown): NotificationsResyncPayload | null {
    const candidate = isRecord(raw) && isRecord(raw.data) ? raw.data : raw;
    if (!isRecord(candidate)) return null;
    if (
        typeof candidate.reason !== "string" ||
        typeof candidate.epoch !== "string" ||
        typeof candidate.latestId !== "number"
    ) {
        return null;
    }
    return {
        reason: candidate.reason,
        epoch: candidate.epoch,
        latestId: candidate.latestId,
    };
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
        this.#url = buildNotificationsUrl(options.daemonOrigin);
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
        let parsed: unknown;
        try {
            parsed = JSON.parse(frame.data) as unknown;
        } catch {
            return;
        }
        if (frame.event === "notifications/snapshot") {
            const snapshot = parseNotificationsSnapshot(parsed);
            if (snapshot !== null) {
                await this.#onSnapshot?.(snapshot);
            }
            return;
        }
        if (frame.event === "notifications/resync") {
            const resync = parseResync(parsed);
            if (resync !== null) {
                await this.#onResync?.(resync);
            }
            return;
        }
        const envelope = parseEnvelope(parsed);
        if (envelope !== null) {
            await this.#onEvent(envelope);
        }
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
