// {§plurnkbot-chat-bridge}
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import TelegramClient from "./TelegramClient.ts";
import TelegramRateLimiter from "./TelegramRateLimiter.ts";

describe("{§plurnkbot-chat-bridge} TelegramRateLimiter & TelegramClient 429 retry pacing", () => {
    it("{§plurnkbot-chat-bridge} allows short DM bursts, enforces strict rolling 60s group windows, and paces global traffic", async () => {
        let nowMs = 1_000_000;
        const sleeps: number[] = [];
        const limiter = new TelegramRateLimiter({
            globalPerSec: 10,
            globalBurst: 10,
            privateChatPerSec: 1,
            privateChatBurst: 2,
            groupChatPerMin: 3,
            now: () => nowMs,
            sleep: async (ms) => {
                sleeps.push(ms);
                nowMs += ms;
            },
        });

        // Two private bursts run immediately (0ms sleep)
        await limiter.acquire("555");
        await limiter.acquire("555");
        assert.deepEqual(sleeps, []);

        // Third private message to same chat waits ~1000ms for per-chat token refill
        await limiter.acquire("555");
        assert.equal(sleeps.length, 1);
        assert.ok(sleeps[0]! >= 990 && sleeps[0]! <= 1010, `expected ~1000ms wait, got ${sleeps[0]}`);

        // Group chat permits 3 immediate messages within the rolling 60s window; 4th waits for window expiry
        const beforeGroup = sleeps.length;
        await limiter.acquire("-100123");
        nowMs += 1000;
        await limiter.acquire("-100123");
        nowMs += 1000;
        await limiter.acquire("-100123");
        assert.equal(sleeps.length, beforeGroup);

        await limiter.acquire("-100123");
        assert.equal(sleeps.length, beforeGroup + 1);
        assert.equal(sleeps.at(-1), 58_000);
    });

    it("{§plurnkbot-chat-bridge} retries once on Telegram HTTP 429 with parameters.retry_after and honors maxRetryAfterSec", async () => {
        let nowMs = 5_000_000;
        const sleeps: number[] = [];
        let calls = 0;
        const client = new TelegramClient({
            apiOrigin: "https://api.telegram.test",
            botToken: "12345:secret-token",
            botHandle: "plurnkbot",
            rateLimit: {
                maxRetryAfterSec: 10,
                now: () => nowMs,
                sleep: async (ms) => {
                    sleeps.push(ms);
                    nowMs += ms;
                },
            },
            fetchImpl: async () => {
                calls += 1;
                if (calls === 1) {
                    return new Response(
                        JSON.stringify({
                            ok: false,
                            error_code: 429,
                            description: "Too Many Requests: retry after 2",
                            parameters: { retry_after: 2 },
                        }),
                        { status: 429, headers: { "Content-Type": "application/json" } },
                    );
                }
                return new Response(
                    JSON.stringify({ ok: true, result: { message_id: 999 } }),
                    { status: 200, headers: { "Content-Type": "application/json" } },
                );
            },
        });

        const msgId = await client.sendMessage("-100999", "Hello paced world");
        assert.equal(msgId, "999");
        assert.equal(calls, 2);
        assert.equal(sleeps.includes(2000), true);
    });
});
