// {§plurnkbot-chat-bridge}
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import {
    createSecureServer,
    type ServerHttp2Session,
    type ServerHttp2Stream,
} from "node:http2";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import ChatBridge, { INLINE_PENDING_CALLBACK_DATA } from "../../chat/ChatBridge.ts";
import { SqliteChatStateStore } from "../../chat/ChatStateStore.ts";
import { SingleServiceBackend } from "../../chat/PlurnkBackend.ts";
import TelegramAdapter from "./TelegramAdapter.ts";
import TelegramClient, { TELEGRAM_WEBHOOK_PATH } from "./TelegramClient.ts";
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

    it("{§plurnkbot-chat-bridge} sheds P2 cosmetic calls without sleeping under load and services P0 waiters ahead of P1", async () => {
        let nowMs = 10_000_000;
        const sleeps: number[] = [];
        const executedMethods: string[] = [];

        const client = new TelegramClient({
            apiOrigin: "https://api.telegram.test",
            botToken: "12345:secret-token",
            botHandle: "plurnkbot",
            rateLimit: {
                globalPerSec: 10,
                globalBurst: 5,
                p2ReserveTokens: 3,
                now: () => nowMs,
                sleep: async (ms) => {
                    sleeps.push(ms);
                    nowMs += ms;
                },
            },
            fetchImpl: async (input) => {
                const url = typeof input === "string" ? input : input.toString();
                executedMethods.push(url.slice(url.lastIndexOf("/") + 1));
                return new Response(
                    JSON.stringify({ ok: true, result: { message_id: 101 } }),
                    { status: 200, headers: { "Content-Type": "application/json" } },
                );
            },
        });

        // Above watermark (5 > 3): 2 P2 calls succeed
        await client.sendChatAction("-1001", "typing");
        await client.setMessageReaction("-1001", "10", "👀", { cosmetic: true });
        assert.deepEqual(executedMethods, ["sendChatAction", "setMessageReaction"]);
        assert.equal(client.rateLimiter.shedCount, 0);

        // Now tokens === 3 <= p2ReserveTokens(3): P2 sheds immediately with 0ms sleep and 0 HTTP calls!
        await client.sendChatAction("-1001", "typing");
        await client.setMessageReaction("-1001", "11", "👀", { cosmetic: true });
        assert.deepEqual(executedMethods, ["sendChatAction", "setMessageReaction"]);
        assert.equal(client.rateLimiter.shedCount, 2);
        assert.deepEqual(sleeps, []);

        // Explicit non-cosmetic reaction (P1) still executes cleanly!
        await client.setMessageReaction("-1001", "12", "🔥");
        assert.equal(executedMethods.at(-1), "setMessageReaction");

        // Verify P0 jumps ahead of queued P1 when global bucket is exhausted
        const order: string[] = [];
        const wakeResolvers: Array<() => void> = [];
        let clock = 20_000_000;
        const prioLimiter = new TelegramRateLimiter({
            globalPerSec: 10,
            globalBurst: 1,
            p2ReserveTokens: 0,
            now: () => clock,
            sleep: () =>
                new Promise<void>((resolve) => {
                    wakeResolvers.push(resolve);
                }),
        });
        // Drain the single initial token
        await prioLimiter.acquire({ priority: "p1" });

        const p1Promise = prioLimiter
            .acquire({ priority: "p1" })
            .then(() => {
                order.push("p1");
            });
        const p0Promise = prioLimiter
            .acquire({ priority: "p0" })
            .then(() => {
                order.push("p0");
            });

        // Advance time by 100ms (refills exactly 1 token) and wake sleepers -> P0 must win first!
        clock += 100;
        for (const r of wakeResolvers.splice(0)) r();
        await p0Promise;
        assert.deepEqual(order, ["p0"]);

        clock += 100;
        for (const r of wakeResolvers.splice(0)) r();
        await p1Promise;
        assert.deepEqual(order, ["p0", "p1"]);
    });

    it("{§plurnkbot-chat-bridge} coalesces rapid per-chat deleteMessage calls into batch deleteMessages and piggybacks webhook 200 OK replies", async (t) => {
        const apiCalls: Array<{ method: string; body: Record<string, unknown> }> = [];
        const client = new TelegramClient({
            apiOrigin: "https://api.telegram.test",
            botToken: "12345:secret-token",
            botHandle: "plurnkbot",
            publicOrigin: "https://bot.example.com",
            deleteBatchMs: 40,
            fetchImpl: async (input, init) => {
                const url = typeof input === "string" ? input : input.toString();
                const method = url.slice(url.lastIndexOf("/") + 1);
                const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
                apiCalls.push({ method, body });
                return new Response(JSON.stringify({ ok: true, result: true }), {
                    status: 200,
                    headers: { "Content-Type": "application/json" },
                });
            },
        });
        t.after(() => client.close());

        // 1. Five concurrent deleteMessage calls for same chat coalesce into ONE deleteMessages call
        await Promise.all([
            client.deleteMessage("-100777", "101"),
            client.deleteMessage("-100777", "102"),
            client.deleteMessage("-100777", "102"), // duplicate deduplicated
            client.deleteMessage("-100777", "103"),
            client.deleteMessage("-100777", "104"),
        ]);
        assert.equal(apiCalls.length, 1);
        assert.equal(apiCalls[0]?.method, "deleteMessages");
        assert.deepEqual(apiCalls[0]?.body, {
            chat_id: "-100777",
            message_ids: [101, 102, 103, 104],
        });

        // Single deleteMessage still calls singular deleteMessage
        await client.deleteMessage("-100777", "205");
        assert.equal(apiCalls.length, 2);
        assert.equal(apiCalls[1]?.method, "deleteMessage");
        assert.deepEqual(apiCalls[1]?.body, { chat_id: "-100777", message_id: 205 });

        // 2. Webhook HTTP 200 OK JSON body piggybacks answerCallbackQuery with ZERO outbound HTTP calls
        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());
        const adapter = new TelegramAdapter({ telegram: client, botHandle: "plurnkbot" });
        const bridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend: new SingleServiceBackend({
                plurnkUrl: "http://127.0.0.1:1066",
                ownerIds: ["1001"],
            }),
            adapter,
            acpBridge: {
                async promptSession(req) {
                    return {
                        messageId: req.messageId,
                        loopId: 1,
                        acpSessionId: "1#dm",
                        daemonWorkspaceId: 1,
                    };
                },
                async appendPassiveStream(req) {
                    return {
                        entryId: 1,
                        target: req.target,
                        channel: "",
                        mimetype: "application/jsonl",
                        state: "passive",
                        firstLine: 1,
                        lines: 1,
                        retainedBytes: req.content.length,
                        created: true,
                    };
                },
                async stopOwner() {},
                async stopAll() {},
            },
        });

        const server = createHttpServer((req, res) => {
            void adapter.handleWebhook(req, res, bridge);
        });
        await new Promise<void>((resolveReady) => server.listen(0, "127.0.0.1", resolveReady));
        t.after(() => new Promise<void>((resolveClose) => server.close(() => resolveClose())));
        const port = (server.address() as AddressInfo).port;

        const apiCallsBeforeWebhook = apiCalls.length;
        const webhookRes = await fetch(`http://127.0.0.1:${port}${TELEGRAM_WEBHOOK_PATH}`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-Telegram-Bot-Api-Secret-Token": client.webhookSecret,
            },
            body: JSON.stringify({
                update_id: 9001,
                callback_query: {
                    id: "cb_piggy_1",
                    from: { id: 1001, is_bot: false, first_name: "Alice", username: "alice" },
                    inline_message_id: "inl_1",
                    data: INLINE_PENDING_CALLBACK_DATA,
                },
            }),
        });
        assert.equal(webhookRes.status, 200);
        const piggyJson = (await webhookRes.json()) as Record<string, unknown>;
        assert.equal(piggyJson.method, "answerCallbackQuery");
        assert.equal(piggyJson.callback_query_id, "cb_piggy_1");
        assert.equal(
            apiCalls.length,
            apiCallsBeforeWebhook,
            "piggybacked answerCallbackQuery must make zero outbound HTTP calls",
        );
    });

    it("{§plurnkbot-chat-bridge} multiplexes concurrent https: Bot API requests over one persistent node:http2 session and reconnects after GOAWAY", async (t) => {
        const certDir = await mkdtemp(join(tmpdir(), "plurnkbot-h2-cert-"));
        t.after(() => rm(certDir, { recursive: true, force: true }));
        const keyPath = join(certDir, "key.pem");
        const certPath = join(certDir, "cert.pem");
        execFileSync("openssl", [
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            keyPath,
            "-out",
            certPath,
            "-days",
            "1",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ], { stdio: "ignore" });
        const [key, cert] = await Promise.all([
            readFile(keyPath),
            readFile(certPath),
        ]);

        const serverSessions = new Set<ServerHttp2Session>();
        let nextMsgId = 1000;
        const h2Server = createSecureServer({ key, cert, allowHTTP1: false });
        h2Server.on("session", (sess) => {
            serverSessions.add(sess);
        });
        h2Server.on("stream", (stream: ServerHttp2Stream) => {
            const chunks: Buffer[] = [];
            stream.on("data", (c: Buffer) => chunks.push(c));
            stream.on("end", () => {
                nextMsgId += 1;
                const payload = JSON.stringify({
                    ok: true,
                    result: { message_id: nextMsgId },
                });
                stream.respond({
                    ":status": 200,
                    "content-type": "application/json",
                });
                stream.end(payload);
            });
        });
        await new Promise<void>((resolveReady) => h2Server.listen(0, "127.0.0.1", resolveReady));
        t.after(() => {
            for (const s of serverSessions) {
                if (!s.destroyed) s.destroy();
            }
            return new Promise<void>((resolveClose) => h2Server.close(() => resolveClose()));
        });

        const port = (h2Server.address() as AddressInfo).port;
        const client = new TelegramClient({
            apiOrigin: `https://127.0.0.1:${port}`,
            botToken: "555:h2-test-token",
            botHandle: "plurnkbot",
            http2: true,
            http2Options: {
                connectOptions: { ca: cert },
            },
            rateLimit: { enabled: false },
        });
        t.after(() => client.close());

        const sentIds = await Promise.all(
            Array.from({ length: 8 }, (_, idx) =>
                client.sendMessage(`100${idx}`, `Independent reply #${idx}`),
            ),
        );
        assert.equal(sentIds.length, 8);
        assert.equal(
            client.http2SessionCount,
            1,
            "8 concurrent sendMessage requests must multiplex over 1 persistent HTTP/2 session",
        );
        assert.equal(serverSessions.size, 1);

        // Server sends GOAWAY -> next request transparently opens a fresh HTTP/2 session
        for (const s of serverSessions) {
            s.goaway();
        }
        await new Promise((r) => setTimeout(r, 20));
        const afterGoaway = await client.sendMessage("1009", "After GOAWAY");
        assert.ok(afterGoaway !== null);
        assert.equal(client.http2SessionCount, 2);
    });
});
