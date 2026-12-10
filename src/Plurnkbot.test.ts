import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { describe, it } from "node:test";
import { ConfigurationError } from "@plurnk/plurnk-meta";
import TelegramAdapter from "./adapters/telegram/TelegramAdapter.ts";
import TelegramClient from "./adapters/telegram/TelegramClient.ts";
import { readConfig } from "./Config.ts";
import Plurnkbot, {
    DEFAULT_MINI_APP_MENU_BUTTON_TEXT,
    type DiagnosticEvent,
} from "./Plurnkbot.ts";
import type {
    AcpBridgePort,
    PassiveStreamAppendRequest,
    PassiveStreamResult,
    PromptSessionReceipt,
    PromptSessionRequest,
} from "./chat/PlurnkAcpBridge.ts";

class StubAcpBridge implements AcpBridgePort {
    readonly prompts: PromptSessionRequest[] = [];
    async promptSession(request: PromptSessionRequest): Promise<PromptSessionReceipt> {
        this.prompts.push(request);
        return {
            messageId: request.messageId,
            loopId: 1,
            acpSessionId: `1#${request.sessionName}`,
            daemonWorkspaceId: 1,
        };
    }
    async appendPassiveStream(request: PassiveStreamAppendRequest): Promise<PassiveStreamResult> {
        return {
            entryId: 1,
            target: request.target,
            channel: "",
            mimetype: request.mimetype ?? "application/jsonl",
            state: "passive",
            firstLine: 1,
            lines: 1,
            retainedBytes: Buffer.byteLength(request.content, "utf8"),
            created: true,
        };
    }
    async stopOwner(): Promise<void> {}
    async stopAll(): Promise<void> {}
}

describe("{§plurnkbot-runner} Standalone Plurnkbot polling lifecycle and getMe auto-discovery", () => {
    it("{§plurnkbot-runner} auto-discovers botHandle via getMe, deletes stale webhook, long-polls updates without opening a port, and shuts down cleanly", async (t) => {
        const apiCalls: Array<{ method: string; body: Record<string, unknown> }> = [];
        let updatesDelivered = false;
        const pendingPollResponses = new Set<ServerResponse>();

        const fakeTelegramApi = createServer((req: IncomingMessage, res: ServerResponse) => {
            const url = req.url ?? "";
            const method = url.slice(url.lastIndexOf("/") + 1);
            const chunks: Buffer[] = [];
            req.on("data", (chunk: Buffer) => chunks.push(chunk));
            req.on("end", () => {
                const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}") as Record<
                    string,
                    unknown
                >;
                apiCalls.push({ method, body });

                if (method === "getMe") {
                    res.writeHead(200, { "Content-Type": "application/json" });
                    res.end(
                        JSON.stringify({
                            ok: true,
                            result: { id: 999, is_bot: true, first_name: "Local Bot", username: "plurnklocalbot" },
                        }),
                    );
                    return;
                }
                if (method === "deleteWebhook" || method === "setMyCommands" || method === "sendChatAction") {
                    res.writeHead(200, { "Content-Type": "application/json" });
                    res.end(JSON.stringify({ ok: true, result: true }));
                    return;
                }
                if (method === "getUpdates") {
                    if (!updatesDelivered) {
                        updatesDelivered = true;
                        res.writeHead(200, { "Content-Type": "application/json" });
                        res.end(
                            JSON.stringify({
                                ok: true,
                                result: [
                                    {
                                        update_id: 500,
                                        message: {
                                            message_id: 7,
                                            date: 1_700_000_000,
                                            from: { id: 1001, is_bot: false, first_name: "Alice", username: "alice" },
                                            chat: { id: 1001, type: "private" },
                                            text: "hello from polling",
                                        },
                                    },
                                ],
                            }),
                        );
                        return;
                    }
                    // Hold subsequent long-poll open until client aborts on app.stop()
                    pendingPollResponses.add(res);
                    res.once("close", () => pendingPollResponses.delete(res));
                    return;
                }
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ ok: true, result: { message_id: 1 } }));
            });
        });

        await new Promise<void>((resolve) => fakeTelegramApi.listen(0, "127.0.0.1", () => resolve()));
        const apiPort = (fakeTelegramApi.address() as AddressInfo).port;
        t.after(async () => {
            for (const r of pendingPollResponses) r.destroy();
            pendingPollResponses.clear();
            await new Promise<void>((resolve) => {
                fakeTelegramApi.close(() => resolve());
                fakeTelegramApi.closeIdleConnections?.();
            });
        });

        const acpBridge = new StubAcpBridge();
        const config = readConfig({
            ...process.env,
            PLURNK_URL: "http://127.0.0.1:1066",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_BOT_HANDLE: "",
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_TELEGRAM_API_ORIGIN: `http://127.0.0.1:${apiPort}`,
            PLURNKBOT_TRANSPORT: "polling",
            PLURNKBOT_MCP_ENABLED: "0",
            TELEGRAM_BOT_TOKEN: "123456:poll-secret",
        });

        const app = new Plurnkbot({ config, acpBridge });
        const summary = await app.start();
        t.after(() => app.stop());

        assert.equal(summary.botHandle, "plurnklocalbot");
        assert.equal(summary.transport, "polling");
        assert.equal(summary.httpUrl, null, "polling without MCP opens zero listening ports");
        assert.equal(summary.mcpUrl, null);

        const deadline = Date.now() + 4000;
        while (acpBridge.prompts.length === 0) {
            if (Date.now() > deadline) {
                throw new Error("Timed out waiting for polled DM prompt dispatch");
            }
            await new Promise((r) => setTimeout(r, 15));
        }

        assert.equal(acpBridge.prompts[0].text, "hello from polling");
        assert.equal(acpBridge.prompts[0].ownerId, "1001");
        assert.ok(apiCalls.some((c) => c.method === "getMe"));
        assert.ok(apiCalls.some((c) => c.method === "deleteWebhook"));
        assert.ok(apiCalls.some((c) => c.method === "getUpdates" && c.body.offset === 501));
        assert.equal(
            apiCalls.filter((c) => c.method === "setChatMenuButton").length,
            0,
            "empty PLURNK_PUBLIC_URL must not invoke setChatMenuButton",
        );

        // Verify stop() aborts the open long-poll cleanly without hanging
        await app.stop();
    });

    it("{§plurnkbot-runner} {§plurnkbot-configuration} registers and updates DM Mini App menu button from HTTPS PLURNK_PUBLIC_URL and handles non-HTTPS or API failures non-fatally", async (t) => {
        const apiCalls: Array<{ method: string; body: Record<string, unknown> }> = [];
        let failMenuButton = false;
        const pendingPollResponses = new Set<ServerResponse>();

        const fakeTelegramApi = createServer((req: IncomingMessage, res: ServerResponse) => {
            const url = req.url ?? "";
            const method = url.slice(url.lastIndexOf("/") + 1);
            const chunks: Buffer[] = [];
            req.on("data", (chunk: Buffer) => chunks.push(chunk));
            req.on("end", () => {
                const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}") as Record<
                    string,
                    unknown
                >;
                apiCalls.push({ method, body });

                if (method === "setChatMenuButton") {
                    if (failMenuButton) {
                        res.writeHead(500, { "Content-Type": "application/json" });
                        res.end(JSON.stringify({ ok: false, description: "Telegram outage" }));
                        return;
                    }
                    res.writeHead(200, { "Content-Type": "application/json" });
                    res.end(JSON.stringify({ ok: true, result: true }));
                    return;
                }
                if (method === "deleteWebhook" || method === "setMyCommands") {
                    res.writeHead(200, { "Content-Type": "application/json" });
                    res.end(JSON.stringify({ ok: true, result: true }));
                    return;
                }
                if (method === "getUpdates") {
                    pendingPollResponses.add(res);
                    res.once("close", () => pendingPollResponses.delete(res));
                    return;
                }
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ ok: true, result: true }));
            });
        });

        await new Promise<void>((resolve) => fakeTelegramApi.listen(0, "127.0.0.1", () => resolve()));
        const apiPort = (fakeTelegramApi.address() as AddressInfo).port;
        t.after(async () => {
            for (const r of pendingPollResponses) r.destroy();
            pendingPollResponses.clear();
            await new Promise<void>((resolve) => {
                fakeTelegramApi.close(() => resolve());
                fakeTelegramApi.closeIdleConnections?.();
            });
        });

        const baseEnv = {
            ...process.env,
            PLURNK_URL: "http://127.0.0.1:1066",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_BOT_HANDLE: "plurnklocalbot",
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_TELEGRAM_API_ORIGIN: `http://127.0.0.1:${apiPort}`,
            PLURNKBOT_TRANSPORT: "polling",
            PLURNKBOT_MCP_ENABLED: "0",
            TELEGRAM_BOT_TOKEN: "123456:menu-secret",
        };

        // 1. HTTPS PLURNK_PUBLIC_URL registers bot-wide DM menu button.
        const diag1: DiagnosticEvent[] = [];
        const app1 = new Plurnkbot({
            config: readConfig({ ...baseEnv, PLURNK_PUBLIC_URL: "https://web1.example.test" }),
            acpBridge: new StubAcpBridge(),
            onDiagnostic: (e) => diag1.push(e),
        });
        await app1.start();
        await app1.stop();

        const firstCalls = apiCalls.filter((c) => c.method === "setChatMenuButton");
        assert.equal(firstCalls.length, 1);
        assert.equal(firstCalls[0].body.chat_id, undefined);
        assert.deepEqual(firstCalls[0].body.menu_button, {
            type: "web_app",
            text: DEFAULT_MINI_APP_MENU_BUTTON_TEXT,
            web_app: { url: "https://web1.example.test" },
        });
        assert.equal(diag1.length, 0);

        // 2. Changing PLURNK_PUBLIC_URL updates Telegram's button on restart (no stale URL).
        const app2 = new Plurnkbot({
            config: readConfig({ ...baseEnv, PLURNK_PUBLIC_URL: "https://web2.example.test" }),
            acpBridge: new StubAcpBridge(),
        });
        await app2.start();
        await app2.stop();

        const secondCalls = apiCalls.filter((c) => c.method === "setChatMenuButton");
        assert.equal(secondCalls.length, 2);
        assert.deepEqual(secondCalls[1].body.menu_button, {
            type: "web_app",
            text: DEFAULT_MINI_APP_MENU_BUTTON_TEXT,
            web_app: { url: "https://web2.example.test" },
        });

        // 3. Non-HTTPS PLURNK_PUBLIC_URL skips setChatMenuButton with a single warning diagnostic.
        const diagHttp: DiagnosticEvent[] = [];
        const appHttp = new Plurnkbot({
            config: readConfig({ ...baseEnv, PLURNK_PUBLIC_URL: "http://127.0.0.1:1066" }),
            acpBridge: new StubAcpBridge(),
            onDiagnostic: (e) => diagHttp.push(e),
        });
        await appHttp.start();
        await appHttp.stop();

        assert.equal(apiCalls.filter((c) => c.method === "setChatMenuButton").length, 2);
        assert.equal(diagHttp.length, 1);
        assert.equal(diagHttp[0].level, "warn");
        assert.equal(diagHttp[0].event, "telegram.menu_button.skipped");

        // 4. Bot API error reports once via diagnostics without crashing startup or polling.
        failMenuButton = true;
        const diagErr: DiagnosticEvent[] = [];
        const appErr = new Plurnkbot({
            config: readConfig({ ...baseEnv, PLURNK_PUBLIC_URL: "https://web3.example.test" }),
            acpBridge: new StubAcpBridge(),
            onDiagnostic: (e) => diagErr.push(e),
        });
        await appErr.start();
        const pollDeadline = Date.now() + 2000;
        while (!apiCalls.some((c) => c.method === "getUpdates")) {
            if (Date.now() > pollDeadline) throw new Error("Polling failed to start after menu button error");
            await new Promise((r) => setTimeout(r, 10));
        }
        await appErr.stop();

        assert.equal(apiCalls.filter((c) => c.method === "setChatMenuButton").length, 3);
        assert.equal(diagErr.length, 1);
        assert.equal(diagErr[0].level, "warn");
        assert.equal(diagErr[0].event, "telegram.menu_button");
        assert.match(diagErr[0].detail ?? "", /HTTP 500/);
    });

    it("{§plurnkbot-backend-seam} {§plurnkbot-chat-bridge} TelegramAdapter declares miniAppMenuButton capability, supports default/per-DM/reset calls, and refuses group IDs or invalid inputs", async () => {
        const calls: Array<{ method: string; body: Record<string, unknown> }> = [];
        const client = new TelegramClient({
            botToken: "123:test",
            botHandle: "plurnkbot",
            apiOrigin: "http://127.0.0.1:9999",
            fetchImpl: async (input, init) => {
                const url = typeof input === "string" ? input : input.toString();
                const method = url.slice(url.lastIndexOf("/") + 1);
                const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
                calls.push({ method, body });
                return new Response(JSON.stringify({ ok: true, result: true }), {
                    status: 200,
                    headers: { "Content-Type": "application/json" },
                });
            },
        });
        const adapter = new TelegramAdapter({ telegram: client, botHandle: "plurnkbot" });
        assert.equal(adapter.capabilities.miniAppMenuButton, true);

        await adapter.setMiniAppMenuButton({ text: "Files", url: "https://plurnk.ai" });
        await adapter.setMiniAppMenuButton(
            { text: "Workspace Files", url: "https://plurnk.ai/w/1" },
            { userId: "1001" },
        );
        await adapter.setMiniAppMenuButton(null, { userId: "1001" });

        assert.equal(calls.length, 3);
        assert.deepEqual(calls[0], {
            method: "setChatMenuButton",
            body: {
                menu_button: {
                    type: "web_app",
                    text: "Files",
                    web_app: { url: "https://plurnk.ai" },
                },
            },
        });
        assert.deepEqual(calls[1], {
            method: "setChatMenuButton",
            body: {
                chat_id: "1001",
                menu_button: {
                    type: "web_app",
                    text: "Workspace Files",
                    web_app: { url: "https://plurnk.ai/w/1" },
                },
            },
        });
        assert.deepEqual(calls[2], {
            method: "setChatMenuButton",
            body: {
                chat_id: "1001",
                menu_button: { type: "default" },
            },
        });

        // Per-group negative chat IDs, non-HTTPS URLs, and invalid labels are rejected before hitting Telegram.
        await assert.rejects(
            () => adapter.setMiniAppMenuButton({ text: "Files", url: "https://plurnk.ai" }, { userId: "-1001234567890" }),
            /private chats/i,
        );
        await assert.rejects(
            () => client.setChatMenuButton({ type: "web_app", text: "Files", web_app: { url: "https://plurnk.ai" } }, "-1001234567890"),
            /private chats/i,
        );
        await assert.rejects(
            () => adapter.setMiniAppMenuButton({ text: "Files", url: "http://plurnk.ai" }),
            /https:/i,
        );
        await assert.rejects(
            () => adapter.setMiniAppMenuButton({ text: "   ", url: "https://plurnk.ai" }),
            /1 and 64 characters/i,
        );
        await assert.rejects(
            () => adapter.setMiniAppMenuButton({ text: "x".repeat(65), url: "https://plurnk.ai" }),
            /1 and 64 characters/i,
        );
        assert.equal(calls.length, 3, "rejected invalid calls must never hit the Telegram Bot API");
    });

    it("{§plurnkbot-runner} fails fast when required runtime secrets or owner IDs are absent", async () => {
        const noOwners = readConfig({
            ...process.env,
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_OWNER_TGIDS: "",
            TELEGRAM_BOT_TOKEN: "123:abc",
        });
        await assert.rejects(() => new Plurnkbot({ config: noOwners }).start(), ConfigurationError);

        const noToken = readConfig({
            ...process.env,
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_OWNER_TGIDS: "1001",
            TELEGRAM_BOT_TOKEN: "",
        });
        await assert.rejects(() => new Plurnkbot({ config: noToken }).start(), ConfigurationError);

        const noMcpToken = readConfig({
            ...process.env,
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_MCP_ENABLED: "1",
            PLURNKBOT_MCP_TOKEN: "",
            TELEGRAM_BOT_TOKEN: "123:abc",
        });
        await assert.rejects(() => new Plurnkbot({ config: noMcpToken }).start(), ConfigurationError);
    });
});
