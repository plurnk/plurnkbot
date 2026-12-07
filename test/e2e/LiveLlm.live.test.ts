// {§plurnkbot-chat-bridge} {§plurnkbot-mcp}
// Tier B real-LLM live E2E: exercises the full unmocked Plurnkbot + real plurnk-service
// stack against a live local OpenAI/llama-server endpoint (default http://127.0.0.1:11435)
// to verify real model tool calling, transcript tail reads, readOnlyHint MCP execution,
// reply threading, and zero Watch double-delivery.
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Plurnkbot, readConfig, type DiagnosticEvent } from "../../src/index.ts";
import {
    bootRealPlurnkService,
    getFreePort,
    startFakeTelegramServer,
    waitFor,
} from "./harness.ts";

const LIVE_BASE_URL = (process.env.PLURNKBOT_LIVE_LLM_BASE_URL ?? "http://127.0.0.1:11435").replace(
    /\/+$/u,
    "",
);
const LIVE_ADAPTER = process.env.PLURNKBOT_LIVE_LLM_ADAPTER ?? "llama-server";
const LIVE_TIMEOUT_MS = Number(process.env.PLURNKBOT_LIVE_TIMEOUT_MS ?? "90000");

describe("{§plurnkbot-chat-bridge} {§plurnkbot-mcp} Live real-LLM E2E suite", () => {
    it("{§plurnkbot-chat-bridge} {§plurnkbot-mcp} verifies real LLM transcript tail reading, zero-friction MCP room_info, 1:1 reply threading, and DM replies", async (t) => {
        const probeRes = await fetch(`${LIVE_BASE_URL}/v1/models`).catch((err: unknown) => {
            throw new Error(
                `Live LLM endpoint ${LIVE_BASE_URL}/v1/models is unreachable (${err instanceof Error ? err.message : String(err)}). Start local llama-server or set PLURNKBOT_LIVE_LLM_BASE_URL.`,
            );
        });
        assert.equal(probeRes.status, 200, `Expected 200 from ${LIVE_BASE_URL}/v1/models`);
        const modelsPayload = (await probeRes.json()) as { data?: Array<{ id?: string }> };
        const servedModel = modelsPayload.data?.[0]?.id;
        assert.ok(
            typeof servedModel === "string" && servedModel.length > 0,
            `Expected at least one served model from ${LIVE_BASE_URL}/v1/models`,
        );

        const fakeTg = await startFakeTelegramServer({
            botToken: "777888:live-llm-e2e-token",
            botHandle: "plurnkbot",
            botId: 999111,
            canReadAllGroupMessages: true,
        });
        t.after(() => fakeTg.close());

        const svcPort = await getFreePort();
        const diagnostics: DiagnosticEvent[] = [];
        const config = readConfig({
            ...process.env,
            PLURNK_URL: `http://127.0.0.1:${svcPort}`,
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_BOT_HANDLE: "",
            PLURNKBOT_TELEGRAM_API_ORIGIN: fakeTg.origin,
            PLURNKBOT_TRANSPORT: "polling",
            PLURNKBOT_POLL_TIMEOUT_SEC: "1",
            PLURNKBOT_HOST: "127.0.0.1",
            PLURNKBOT_PORT: "0",
            PLURNKBOT_MCP_ENABLED: "1",
            PLURNKBOT_MCP_ALIAS: "plurnkbot",
            PLURNKBOT_GROUP_PROPOSALS: "review",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_STOP_TIMEOUT_MS: "5000",
            TELEGRAM_BOT_TOKEN: fakeTg.botToken,
            PLURNKBOT_MCP_TOKEN: "live-llm-e2e-mcp-token",
        });

        const bot = new Plurnkbot({
            config,
            onDiagnostic: (ev) => {
                diagnostics.push(ev);
            },
        });
        const started = await bot.start();
        t.after(() => bot.stop());
        assert.ok(started.mcpUrl !== null);

        const providerEnv: Record<string, string> =
            LIVE_ADAPTER === "llama-server"
                ? {
                      PLURNK_PROVIDERS_PROVIDER_LOCAL_ADAPTER: "llama-server",
                      PLURNK_PROVIDERS_PROVIDER_LOCAL_BASE_URL: LIVE_BASE_URL,
                      PLURNK_MODEL_live: "local/live",
                      PLURNK_PROVIDERS_EFFORT_LIVE: "off",
                      PLURNK_MODEL: "live",
                  }
                : {
                      OPENAI_BASE_URL: `${LIVE_BASE_URL}/v1`,
                      OPENAI_API_KEY: process.env.PLURNKBOT_LIVE_LLM_API_KEY ?? "live-local-key",
                      PLURNK_MODEL_live: `openai/${process.env.PLURNKBOT_LIVE_LLM_MODEL ?? servedModel}`,
                      PLURNK_PROVIDERS_EFFORT_LIVE: "off",
                      PLURNK_MODEL: "live",
                  };

        const svc = await bootRealPlurnkService({
            port: svcPort,
            env: {
                ...providerEnv,
                PLURNK_SERVICE_PROPOSALS: "accept",
                PLURNK_MCP_WORKSPACE_TRANSPORTS: "streamable-http",
                PLURNK_MCP_PUBLIC_ONLY: "1",
                PLURNK_MCP_plurnkbot: JSON.stringify({
                    type: "streamable-http",
                    url: started.mcpUrl,
                    headers: {
                        "X-Plurnk-Workspace": "${PLURNK_WORKSPACE}",
                        Authorization: "Bearer live-llm-e2e-mcp-token",
                    },
                }),
            },
        });
        t.after(() => svc.stop());

        const groupChatId = -100555444;
        const alice = { id: 1001, is_bot: false, first_name: "Alice", username: "alice" };
        const bob = { id: 2002, is_bot: false, first_name: "Bob", username: "bob" };
        const groupChat = { id: groupChatId, type: "supergroup", title: "Live Ops Room" };
        fakeTg.roles.set(`${groupChatId}:1001`, "creator");
        fakeTg.roles.set(`${groupChatId}:2002`, "member");

        try {
            // Link group workspace
            fakeTg.pushUpdate({
                my_chat_member: {
                    chat: groupChat,
                    from: alice,
                    date: Math.floor(Date.now() / 1000),
                    old_chat_member: {
                        status: "left",
                        user: { id: fakeTg.botId, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" },
                    },
                    new_chat_member: {
                        status: "member",
                        user: { id: fakeTg.botId, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" },
                    },
                },
            });
            await waitFor(
                () =>
                    fakeTg.sentMessages.some(
                        (m) =>
                            m.chatId === String(groupChatId) &&
                            m.text.includes("Hello, I'm @plurnkbot") &&
                            m.text.includes("I will remember everything in here"),
                    ),
                "group join disclosure",
            );

            // 1. Real LLM transcript tail read: Bob drops a codename in untagged chatter, Alice asks @plurnkbot
            const nowSec = Math.floor(Date.now() / 1000);
            fakeTg.pushUpdate({
                message: {
                    message_id: 501,
                    from: bob,
                    chat: groupChat,
                    date: nowSec,
                    text: "Quick note for the team: Thursday's release codename is GOLDEN-OTTER-42.",
                },
            });
            await new Promise((r) => setTimeout(r, 250));

            const sentBefore1 = fakeTg.sentMessages.length;
            fakeTg.pushUpdate({
                message: {
                    message_id: 502,
                    from: alice,
                    chat: groupChat,
                    date: nowSec + 1,
                    text: "@plurnkbot What is Thursday's release codename mentioned earlier in this group chat? Read the room transcript and reply concisely with the exact codename.",
                    entities: [{ type: "mention", offset: 0, length: 10 }],
                },
            });

            await waitFor(
                () =>
                    fakeTg.sentMessages
                        .slice(sentBefore1)
                        .some((m) => m.chatId === String(groupChatId) && m.text.includes("GOLDEN-OTTER-42")),
                "live LLM reply reading GOLDEN-OTTER-42 from session:// transcript",
                LIVE_TIMEOUT_MS,
            );
            await new Promise((r) => setTimeout(r, 500));

            const codenameReplies = fakeTg.sentMessages
                .slice(sentBefore1)
                .filter((m) => m.chatId === String(groupChatId) && m.text.includes("GOLDEN-OTTER-42"));
            assert.equal(codenameReplies.length, 1, "live LLM reply must not double-deliver via Watch");
            assert.equal(codenameReplies[0].replyToMessageId, 502, "live LLM reply must thread 1:1 to message 502");

            // 2. Real LLM calls plurnkbot.room_info (readOnlyHint: true) with ZERO proposal cards
            const sentBefore2 = fakeTg.sentMessages.length;
            fakeTg.pushUpdate({
                message: {
                    message_id: 503,
                    from: alice,
                    chat: groupChat,
                    date: nowSec + 5,
                    text: "@plurnkbot Use the plurnkbot room_info tool to inspect this chat and reply with its exact room title.",
                    entities: [{ type: "mention", offset: 0, length: 10 }],
                },
            });

            await waitFor(
                () =>
                    fakeTg.sentMessages
                        .slice(sentBefore2)
                        .some((m) => m.chatId === String(groupChatId) && m.text.includes("Live Ops Room")),
                "live LLM reply with room title from plurnkbot.room_info",
                LIVE_TIMEOUT_MS,
            );
            assert.equal(
                fakeTg.sentMessages.slice(sentBefore2).some((m) => m.chatId === "1001" && m.inlineKeyboard !== null),
                false,
                "read-only plurnkbot.room_info must NEVER trigger an owner proposal card",
            );

            // 3. Real LLM owner-DM reply
            const sentBefore3 = fakeTg.sentMessages.length;
            fakeTg.pushUpdate({
                message: {
                    message_id: 601,
                    from: alice,
                    chat: { id: 1001, type: "private" },
                    date: nowSec + 10,
                    text: "Reply with the exact token LIVE-DM-OK-99 and nothing else.",
                },
            });

            await waitFor(
                () =>
                    fakeTg.sentMessages
                        .slice(sentBefore3)
                        .some((m) => m.chatId === "1001" && m.text.includes("LIVE-DM-OK-99")),
                "live LLM DM reply containing LIVE-DM-OK-99",
                LIVE_TIMEOUT_MS,
            );

            const fatalDiagnostics = diagnostics.filter((d) => d.event.includes("error"));
            assert.deepEqual(
                fatalDiagnostics,
                [],
                `unexpected error diagnostics during live LLM E2E: ${JSON.stringify(fatalDiagnostics)}`,
            );
        } catch (err) {
            const detail = [
                "--- LIVE LLM E2E FAILURE DIAGNOSTICS ---",
                `servedModel = ${servedModel}`,
                `diagnostics = ${JSON.stringify(diagnostics, null, 2)}`,
                `sentMessages = ${JSON.stringify(fakeTg.sentMessages, null, 2)}`,
                `svc.stdout = ${svc.getStdout()}`,
                `svc.stderr = ${svc.getStderr()}`,
            ].join("\n");
            if (err instanceof Error) {
                err.message = `${err.message}\n${detail}`;
            }
            throw err;
        }
    });
});
