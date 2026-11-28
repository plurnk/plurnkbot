// {§plurnkbot-telegram-bridge} {§plurnkbot-runner}
// Resilient Telegram getUpdates long-polling loop for self-hosted deployments behind NAT.
import { extractTelegramUpdateId, type TelegramTransport } from "./TelegramClient.ts";

const DEFAULT_INITIAL_BACKOFF_MS = 250;
const DEFAULT_MAX_BACKOFF_MS = 10_000;

export interface TelegramPollerOptions {
    readonly telegram: TelegramTransport;
    readonly onUpdate: (rawUpdate: unknown) => Promise<void>;
    readonly timeoutSec?: number;
    readonly dropPendingUpdates?: boolean;
    readonly deleteWebhookOnStart?: boolean;
    readonly initialBackoffMs?: number;
    readonly maxBackoffMs?: number;
    readonly onError?: (error: unknown) => void;
}

export default class TelegramPoller {
    readonly #telegram: TelegramTransport;
    readonly #onUpdate: TelegramPollerOptions["onUpdate"];
    readonly #timeoutSec: number;
    readonly #dropPendingUpdates: boolean;
    readonly #deleteWebhookOnStart: boolean;
    readonly #initialBackoffMs: number;
    readonly #maxBackoffMs: number;
    readonly #onError: TelegramPollerOptions["onError"];

    #running = false;
    #stopped = false;
    #offset: number | undefined = undefined;
    #abortController: AbortController | null = null;
    #backoffTimer: ReturnType<typeof setTimeout> | null = null;
    #wakeBackoff: (() => void) | null = null;
    #loopPromise: Promise<void> | null = null;

    constructor(options: TelegramPollerOptions) {
        this.#telegram = options.telegram;
        this.#onUpdate = options.onUpdate;
        this.#timeoutSec = options.timeoutSec ?? 30;
        this.#dropPendingUpdates = options.dropPendingUpdates ?? false;
        this.#deleteWebhookOnStart = options.deleteWebhookOnStart ?? true;
        this.#initialBackoffMs = options.initialBackoffMs ?? DEFAULT_INITIAL_BACKOFF_MS;
        this.#maxBackoffMs = options.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS;
        this.#onError = options.onError;
    }

    async start(): Promise<void> {
        if (this.#running) return;
        if (this.#telegram.getUpdates === undefined) {
            throw new Error("Configured TelegramTransport does not support getUpdates polling.");
        }
        this.#stopped = false;
        this.#running = true;

        if (this.#deleteWebhookOnStart && this.#telegram.deleteWebhook !== undefined) {
            await this.#telegram.deleteWebhook(this.#dropPendingUpdates);
        }

        this.#loopPromise = this.#runLoop();
    }

    async stop(): Promise<void> {
        this.#stopped = true;
        this.#running = false;
        if (this.#backoffTimer !== null) {
            clearTimeout(this.#backoffTimer);
            this.#backoffTimer = null;
        }
        if (this.#wakeBackoff !== null) {
            const wake = this.#wakeBackoff;
            this.#wakeBackoff = null;
            wake();
        }
        this.#abortController?.abort();
        this.#abortController = null;
        if (this.#loopPromise !== null) {
            await this.#loopPromise.catch(() => undefined);
            this.#loopPromise = null;
        }
    }

    async #runLoop(): Promise<void> {
        let failures = 0;
        while (!this.#stopped) {
            const controller = new AbortController();
            this.#abortController = controller;
            try {
                const updates = await this.#telegram.getUpdates!({
                    ...(this.#offset !== undefined ? { offset: this.#offset } : {}),
                    timeoutSec: this.#timeoutSec,
                    signal: controller.signal,
                });
                failures = 0;
                for (const update of updates) {
                    const updateId = extractTelegramUpdateId(update);
                    if (updateId !== null) {
                        const next = updateId + 1;
                        if (this.#offset === undefined || next > this.#offset) {
                            this.#offset = next;
                        }
                    }
                    try {
                        await this.#onUpdate(update);
                    } catch (error) {
                        this.#onError?.(error);
                    }
                    if (this.#stopped) break;
                }
            } catch (error) {
                if (this.#stopped || controller.signal.aborted) {
                    break;
                }
                failures += 1;
                this.#onError?.(error);
                const delay = Math.min(
                    this.#maxBackoffMs,
                    this.#initialBackoffMs * 2 ** Math.min(failures - 1, 6),
                );
                await this.#sleep(delay);
            } finally {
                if (this.#abortController === controller) {
                    this.#abortController = null;
                }
            }
        }
    }

    #sleep(ms: number): Promise<void> {
        return new Promise<void>((resolve) => {
            if (this.#stopped) {
                resolve();
                return;
            }
            const finish = (): void => {
                if (this.#wakeBackoff === finish) {
                    this.#wakeBackoff = null;
                }
                if (this.#backoffTimer === timer) {
                    this.#backoffTimer = null;
                }
                resolve();
            };
            const timer = setTimeout(finish, ms);
            timer.unref?.();
            this.#backoffTimer = timer;
            this.#wakeBackoff = finish;
        });
    }
}
