// {§plurnkbot-chat-bridge}
// Outbound Telegram Bot API pacer with 3 priority tiers (P0 urgent/interactive/moderation,
// P1 content, P2 cosmetic sugar that sheds immediately under load without sleeping),
// enforcing global (~25 req/s), private-DM (1/s burst 3), and group/supergroup (rolling
// 18 msg/60s) ceilings plus bounded HTTP 429 retry_after backoff.

export type TelegramPriority = "p0" | "p1" | "p2";

export interface TelegramAcquireOptions {
    readonly chatId?: string | null;
    readonly chatPaced?: boolean;
    readonly priority?: TelegramPriority;
    readonly signal?: AbortSignal;
}

export interface TelegramRateLimitOptions {
    readonly enabled?: boolean;
    readonly globalPerSec?: number;
    readonly globalBurst?: number;
    readonly p2ReserveTokens?: number;
    readonly privateChatPerSec?: number;
    readonly privateChatBurst?: number;
    readonly groupChatPerMin?: number;
    readonly maxRetryAfterSec?: number;
    readonly now?: () => number;
    readonly sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
}

interface TokenBucket {
    tokens: number;
    lastRefillMs: number;
    readonly capacity: number;
    readonly refillPerMs: number;
    retryUntilMs: number;
}

interface GroupWindow {
    readonly timestamps: number[];
    lastActivityMs: number;
    retryUntilMs: number;
}

interface PriorityWaiter {
    readonly priority: "p0" | "p1";
    settled: boolean;
    wake: () => void;
}

const DEFAULT_GLOBAL_PER_SEC = 25;
const DEFAULT_GLOBAL_BURST = 25;
const DEFAULT_P2_RESERVE_TOKENS = 8;
const DEFAULT_PRIVATE_PER_SEC = 1;
const DEFAULT_PRIVATE_BURST = 3;
const DEFAULT_GROUP_PER_MIN = 18;
const GROUP_WINDOW_MS = 60_000;
const DEFAULT_MAX_RETRY_AFTER_SEC = 15;
const CHAT_BUCKET_IDLE_EVICT_MS = 5 * 60 * 1000;
const MAX_CHAT_BUCKETS = 4096;

function defaultSleep(ms: number, signal?: AbortSignal): Promise<void> {
    if (ms <= 0) return Promise.resolve();
    if (signal?.aborted) {
        return Promise.reject(signal.reason ?? new Error("Aborted"));
    }
    return new Promise<void>((resolve, reject) => {
        const onAbort = (): void => {
            clearTimeout(timer);
            reject(signal?.reason ?? new Error("Aborted"));
        };
        const timer = setTimeout(() => {
            signal?.removeEventListener("abort", onAbort);
            resolve();
        }, ms);
        timer.unref();
        signal?.addEventListener("abort", onAbort, { once: true });
    });
}

function refillBucket(bucket: TokenBucket, nowMs: number): void {
    const elapsed = Math.max(0, nowMs - bucket.lastRefillMs);
    if (elapsed > 0) {
        bucket.tokens = Math.min(bucket.capacity, bucket.tokens + elapsed * bucket.refillPerMs);
        bucket.lastRefillMs = nowMs;
    }
}

function waitMsForBucket(bucket: TokenBucket, nowMs: number): number {
    refillBucket(bucket, nowMs);
    const backoffWait = Math.max(0, bucket.retryUntilMs - nowMs);
    const tokenWait =
        bucket.tokens >= 1 ? 0 : Math.ceil((1 - bucket.tokens) / bucket.refillPerMs);
    return Math.max(backoffWait, tokenWait);
}

function pruneGroupWindow(win: GroupWindow, nowMs: number): void {
    const cutoff = nowMs - GROUP_WINDOW_MS;
    while (win.timestamps.length > 0 && win.timestamps[0]! <= cutoff) {
        win.timestamps.shift();
    }
}

export default class TelegramRateLimiter {
    readonly #enabled: boolean;
    readonly #p2ReserveTokens: number;
    readonly #privatePerMs: number;
    readonly #privateBurst: number;
    readonly #groupPerMin: number;
    readonly #maxRetryAfterSec: number;
    readonly #now: () => number;
    readonly #sleep: (ms: number, signal?: AbortSignal) => Promise<void>;
    readonly #globalBucket: TokenBucket;
    readonly #privateBuckets = new Map<string, TokenBucket>();
    readonly #groupWindows = new Map<string, GroupWindow>();
    readonly #p0Waiters: PriorityWaiter[] = [];
    readonly #p1Waiters: PriorityWaiter[] = [];
    #shedCount = 0;

    constructor(options: TelegramRateLimitOptions = {}) {
        this.#enabled = options.enabled ?? true;
        const globalPerSec = Math.max(1, options.globalPerSec ?? DEFAULT_GLOBAL_PER_SEC);
        const globalBurst = Math.max(1, options.globalBurst ?? DEFAULT_GLOBAL_BURST);
        const rawReserve = options.p2ReserveTokens ?? DEFAULT_P2_RESERVE_TOKENS;
        this.#p2ReserveTokens = Math.max(0, Math.min(globalBurst - 1, Math.floor(rawReserve)));
        const privatePerSec = Math.max(0.1, options.privateChatPerSec ?? DEFAULT_PRIVATE_PER_SEC);
        this.#privatePerMs = privatePerSec / 1000;
        this.#privateBurst = Math.max(1, options.privateChatBurst ?? DEFAULT_PRIVATE_BURST);
        this.#groupPerMin = Math.max(1, Math.floor(options.groupChatPerMin ?? DEFAULT_GROUP_PER_MIN));
        this.#maxRetryAfterSec = Math.max(
            0,
            options.maxRetryAfterSec ?? DEFAULT_MAX_RETRY_AFTER_SEC,
        );
        this.#now = options.now ?? (() => Date.now());
        this.#sleep = options.sleep ?? defaultSleep;

        const nowMs = this.#now();
        this.#globalBucket = {
            tokens: globalBurst,
            lastRefillMs: nowMs,
            capacity: globalBurst,
            refillPerMs: globalPerSec / 1000,
            retryUntilMs: 0,
        };
    }

    get enabled(): boolean {
        return this.#enabled;
    }

    get maxRetryAfterSec(): number {
        return this.#maxRetryAfterSec;
    }

    get shedCount(): number {
        return this.#shedCount;
    }

    async acquire(
        chatIdOrOptions?: string | null | TelegramAcquireOptions,
        signalArg?: AbortSignal,
        priorityArg?: TelegramPriority,
    ): Promise<boolean> {
        if (!this.#enabled) return true;

        let chatId: string | null | undefined;
        let chatPaced: boolean;
        let priority: TelegramPriority;
        let signal: AbortSignal | undefined;

        if (typeof chatIdOrOptions === "object" && chatIdOrOptions !== null) {
            chatId = chatIdOrOptions.chatId;
            chatPaced = chatIdOrOptions.chatPaced ?? (chatId !== undefined && chatId !== null);
            priority = chatIdOrOptions.priority ?? "p1";
            signal = chatIdOrOptions.signal;
        } else {
            chatId = chatIdOrOptions;
            chatPaced = chatId !== undefined && chatId !== null && chatId.length > 0;
            priority = priorityArg ?? "p1";
            signal = signalArg;
        }

        if (signal?.aborted) {
            throw signal.reason ?? new Error("Aborted");
        }

        // P2 cosmetic sugar (typing, automatic wake reactions): shed immediately without sleeping
        // whenever global tokens dip to/below the reserve watermark, higher-priority callers are waiting,
        // or the target chat window is pressured.
        if (priority === "p2") {
            const nowMs = this.#now();
            refillBucket(this.#globalBucket, nowMs);
            if (
                this.#globalBucket.retryUntilMs > nowMs ||
                this.#globalBucket.tokens <= this.#p2ReserveTokens ||
                this.#globalBucket.tokens < 1 ||
                this.#p0Waiters.length > 0 ||
                this.#p1Waiters.length > 0
            ) {
                this.#shedCount += 1;
                return false;
            }
            if (chatId !== undefined && chatId !== null && chatId.length > 0) {
                if (chatId.startsWith("-")) {
                    const win = this.#groupWindows.get(chatId);
                    if (win !== undefined) {
                        pruneGroupWindow(win, nowMs);
                        const groupPressureFloor = Math.max(1, Math.floor(this.#groupPerMin * 0.75));
                        if (
                            win.retryUntilMs > nowMs ||
                            win.timestamps.length >= groupPressureFloor
                        ) {
                            this.#shedCount += 1;
                            return false;
                        }
                    }
                } else {
                    const priv = this.#privateBuckets.get(chatId);
                    if (priv !== undefined) {
                        refillBucket(priv, nowMs);
                        if (priv.retryUntilMs > nowMs || priv.tokens < 1) {
                            this.#shedCount += 1;
                            return false;
                        }
                    }
                }
            }
            this.#globalBucket.tokens = Math.max(0, this.#globalBucket.tokens - 1);
            return true;
        }

        let waiter: PriorityWaiter | null = null;
        try {
            while (true) {
                if (signal?.aborted) {
                    throw signal.reason ?? new Error("Aborted");
                }
                const nowMs = this.#now();
                const globalWait = waitMsForBucket(this.#globalBucket, nowMs);

                let chatWait = 0;
                let privateBucket: TokenBucket | null = null;
                let groupWindow: GroupWindow | null = null;
                if (chatPaced && chatId !== undefined && chatId !== null && chatId.length > 0) {
                    if (chatId.startsWith("-")) {
                        groupWindow = this.#getGroupWindow(chatId, nowMs);
                        pruneGroupWindow(groupWindow, nowMs);
                        const backoffWait = Math.max(0, groupWindow.retryUntilMs - nowMs);
                        const windowWait =
                            groupWindow.timestamps.length < this.#groupPerMin
                                ? 0
                                : Math.max(1, groupWindow.timestamps[0]! + GROUP_WINDOW_MS - nowMs);
                        chatWait = Math.max(backoffWait, windowWait);
                    } else {
                        privateBucket = this.#getPrivateBucket(chatId, nowMs);
                        chatWait = waitMsForBucket(privateBucket, nowMs);
                    }
                }

                // Yield to any ahead-in-line higher/equal-priority waiter when global tokens are tight.
                const hasAheadWaiter =
                    priority === "p1"
                        ? this.#p0Waiters.length > 0 ||
                          (waiter !== null && this.#p1Waiters[0] !== undefined && this.#p1Waiters[0] !== waiter)
                        : waiter !== null && this.#p0Waiters[0] !== undefined && this.#p0Waiters[0] !== waiter;

                const waitMs = Math.max(globalWait, chatWait);
                if (waitMs <= 0 && (!hasAheadWaiter || this.#globalBucket.tokens >= 2)) {
                    this.#globalBucket.tokens = Math.max(0, this.#globalBucket.tokens - 1);
                    if (privateBucket !== null) {
                        privateBucket.tokens = Math.max(0, privateBucket.tokens - 1);
                    }
                    if (groupWindow !== null) {
                        groupWindow.timestamps.push(nowMs);
                        groupWindow.lastActivityMs = nowMs;
                    }
                    return true;
                }

                if (waiter === null) {
                    waiter = { priority, settled: false, wake: () => undefined };
                    if (priority === "p0") {
                        this.#p0Waiters.push(waiter);
                    } else {
                        this.#p1Waiters.push(waiter);
                    }
                }

                const effectiveSleepMs = Math.max(1, waitMs > 0 ? waitMs : Math.ceil(1 / this.#globalBucket.refillPerMs));
                await new Promise<void>((resolve, reject) => {
                    let done = false;
                    waiter!.wake = () => {
                        if (done) return;
                        done = true;
                        resolve();
                    };
                    void this.#sleep(effectiveSleepMs, signal).then(
                        () => {
                            if (done) return;
                            done = true;
                            resolve();
                        },
                        (err) => {
                            if (done) return;
                            done = true;
                            reject(err);
                        },
                    );
                });
            }
        } finally {
            if (waiter !== null) {
                waiter.settled = true;
                const list = waiter.priority === "p0" ? this.#p0Waiters : this.#p1Waiters;
                const idx = list.indexOf(waiter);
                if (idx >= 0) {
                    list.splice(idx, 1);
                }
                const next = this.#p0Waiters[0] ?? this.#p1Waiters[0];
                next?.wake();
            }
        }
    }

    recordRetryAfter(retryAfterSec: number, chatId?: string | null): number {
        const clampedSec = Math.max(0, Math.min(this.#maxRetryAfterSec, Math.ceil(retryAfterSec)));
        if (clampedSec <= 0) return 0;
        const nowMs = this.#now();
        const untilMs = nowMs + clampedSec * 1000;
        if (chatId !== undefined && chatId !== null && chatId.length > 0) {
            if (chatId.startsWith("-")) {
                const win = this.#getGroupWindow(chatId, nowMs);
                win.retryUntilMs = Math.max(win.retryUntilMs, untilMs);
                win.lastActivityMs = nowMs;
            } else {
                const bucket = this.#getPrivateBucket(chatId, nowMs);
                bucket.retryUntilMs = Math.max(bucket.retryUntilMs, untilMs);
                bucket.tokens = 0;
            }
        } else {
            this.#globalBucket.retryUntilMs = Math.max(this.#globalBucket.retryUntilMs, untilMs);
            this.#globalBucket.tokens = 0;
        }
        return clampedSec;
    }

    async waitRetryAfter(
        retryAfterSec: number,
        chatId?: string | null,
        signal?: AbortSignal,
    ): Promise<boolean> {
        if (!this.#enabled || this.#maxRetryAfterSec <= 0) return false;
        if (!Number.isFinite(retryAfterSec) || retryAfterSec <= 0) return false;
        if (retryAfterSec > this.#maxRetryAfterSec) return false;
        const sec = this.recordRetryAfter(retryAfterSec, chatId);
        if (sec <= 0) return false;
        await this.#sleep(sec * 1000, signal);
        return true;
    }

    #getPrivateBucket(chatId: string, nowMs: number): TokenBucket {
        const existing = this.#privateBuckets.get(chatId);
        if (existing !== undefined) {
            return existing;
        }
        if (this.#privateBuckets.size >= MAX_CHAT_BUCKETS) {
            for (const [key, bucket] of this.#privateBuckets) {
                if (nowMs - bucket.lastRefillMs > CHAT_BUCKET_IDLE_EVICT_MS) {
                    this.#privateBuckets.delete(key);
                }
            }
            if (this.#privateBuckets.size >= MAX_CHAT_BUCKETS) {
                const oldest = this.#privateBuckets.keys().next().value;
                if (oldest !== undefined) this.#privateBuckets.delete(oldest);
            }
        }
        const bucket: TokenBucket = {
            tokens: this.#privateBurst,
            lastRefillMs: nowMs,
            capacity: this.#privateBurst,
            refillPerMs: this.#privatePerMs,
            retryUntilMs: 0,
        };
        this.#privateBuckets.set(chatId, bucket);
        return bucket;
    }

    #getGroupWindow(chatId: string, nowMs: number): GroupWindow {
        const existing = this.#groupWindows.get(chatId);
        if (existing !== undefined) {
            return existing;
        }
        if (this.#groupWindows.size >= MAX_CHAT_BUCKETS) {
            for (const [key, win] of this.#groupWindows) {
                if (nowMs - win.lastActivityMs > CHAT_BUCKET_IDLE_EVICT_MS) {
                    this.#groupWindows.delete(key);
                }
            }
            if (this.#groupWindows.size >= MAX_CHAT_BUCKETS) {
                const oldest = this.#groupWindows.keys().next().value;
                if (oldest !== undefined) this.#groupWindows.delete(oldest);
            }
        }
        const win: GroupWindow = {
            timestamps: [],
            lastActivityMs: nowMs,
            retryUntilMs: 0,
        };
        this.#groupWindows.set(chatId, win);
        return win;
    }
}
