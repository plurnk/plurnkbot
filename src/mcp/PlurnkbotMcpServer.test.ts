import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { readConfig } from "../Config.ts";
import Plurnkbot from "../Plurnkbot.ts";
import type { AcpBridgePort } from "../telegram/PlurnkAcpBridge.ts";
import type {
    TelegramChatRole,
    TelegramInboundEvent,
    TelegramParticipant,
    TelegramSendOptions,
    TelegramTransport,
} from "../telegram/TelegramClient.ts";
import { SqliteTelegramStateStore } from "../telegram/TelegramStateStore.ts";
import { MCP_ENDPOINT_PATH } from "./PlurnkbotMcpServer.ts";

class MockTelegramForMcp implements TelegramTransport {
    readonly sent: Array<{
        readonly chatId: string;
        readonly text: string;
        readonly options?: TelegramSendOptions;
    }> = [];
    readonly reactions: Array<{
        readonly chatId: string;
        readonly messageId: string;
        readonly emoji: string;
    }> = [];
    #nextId = 800;

    verifyWebhookSecret(): void {}
    async registerWebhook(): Promise<void> {}
    async deleteWebhook(): Promise<void> {}
    async getUpdates(options?: { readonly signal?: AbortSignal }): Promise<readonly unknown[]> {
        await new Promise<void>((resolve) => {
            if (options?.signal?.aborted) {
                resolve();
                return;
            }
            options?.signal?.addEventListener("abort", () => resolve(), { once: true });
        });
        return [];
    }
    parseUpdate(): readonly TelegramInboundEvent[] {
        return [];
    }
    async getChatMember(): Promise<TelegramChatRole | null> {
        return "admin";
    }
    async listChatAdministrators(): Promise<readonly TelegramParticipant[]> {
        return [{ tgid: "1001", username: "alice", displayName: "Alice", isBot: false }];
    }
    async sendMessage(
        chatId: string,
        text: string,
        options?: TelegramSendOptions,
    ): Promise<string | null> {
        this.sent.push({ chatId, text, ...(options === undefined ? {} : { options }) });
        this.#nextId += 1;
        return String(this.#nextId);
    }
    async sendChatAction(): Promise<void> {}
    async setMessageReaction(chatId: string, messageId: string, emoji: string): Promise<void> {
        this.reactions.push({ chatId, messageId, emoji });
    }
}

describe("{§plurnkbot-mcp} Workspace-scoped loopback /mcp server", () => {
    it("{§plurnkbot-mcp} enforces loopback-only access, bearer auth, X-Plurnk-Workspace/X-Plurnk-Session scoping, and tool execution", async (t) => {
        const store = await SqliteTelegramStateStore.open(":memory:");
        t.after(() => store.close());

        const telegram = new MockTelegramForMcp();
        const stubAcpBridge: AcpBridgePort = {
            async promptSession(req) {
                return { messageId: req.messageId, loopId: 1, acpSessionId: `1#${req.sessionName}` };
            },
            async appendSessionEntry() {},
            async stopOwner() {},
            async stopAll() {},
        };
        const mcpToken = "plurnkbot_mcp_secret_token_0123456789abcdef";
        const config = readConfig({
            ...process.env,
            PLURNK_URL: "http://127.0.0.1:1",
            PLURNKBOT_HOST: "127.0.0.1",
            PLURNKBOT_PORT: "0",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_BOT_HANDLE: "plurnkbot",
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_MCP_ENABLED: "1",
            PLURNKBOT_MCP_TOKEN: mcpToken,
            PLURNKBOT_STOP_TIMEOUT_MS: "2000",
        });

        const app = new Plurnkbot({ config, store, telegram, acpBridge: stubAcpBridge });
        const summary = await app.start();
        t.after(() => app.stop());
        assert.ok(summary.mcpUrl !== null);

        const groupWs = await store.upsertWorkspace({
            ownerTgid: "1001",
            workspaceId: "tg-111",
            label: "Alpha Group",
            kind: "group",
            chatId: "-100111",
            active: true,
        });
        await store.upsertWorkspace({
            ownerTgid: "1001",
            workspaceId: "tg-222",
            label: "Paused Group",
            kind: "group",
            chatId: "-100222",
            active: false,
        });
        await store.upsertWorkspace({
            ownerTgid: "1001",
            workspaceId: "personal",
            label: "Personal",
            kind: "personal",
            chatId: null,
            active: true,
        });
        await store.upsertWorkspace({
            ownerTgid: "2002",
            workspaceId: "tg-999",
            label: "Other Owner Group",
            kind: "group",
            chatId: "-100999",
            active: true,
        });
        await store.upsertTopic(groupWs.id, 42, "Deploy Pipeline", false);

        const callMcp = (
            token: string | null,
            workspace: string | null,
            body: unknown,
            extraHeaders: Record<string, string> = {},
        ) =>
            fetch(`${summary.httpUrl}${MCP_ENDPOINT_PATH}`, {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    ...(token ? { Authorization: `Bearer ${token}` } : {}),
                    ...(workspace ? { "X-Plurnk-Workspace": workspace } : {}),
                    ...extraHeaders,
                },
                body: JSON.stringify(body),
            });

        // 1. Forwarded headers rejected as 404
        const forwardedRes = await callMcp(
            mcpToken,
            "tg-111",
            { jsonrpc: "2.0", id: 1, method: "ping" },
            { "X-Forwarded-For": "203.0.113.5" },
        );
        assert.equal(forwardedRes.status, 404);

        // 2. Missing/invalid bearer rejected as 401
        assert.equal(
            (await callMcp(null, "tg-111", { jsonrpc: "2.0", id: 1, method: "ping" })).status,
            401,
        );
        assert.equal(
            (await callMcp("wrong-token", "tg-111", { jsonrpc: "2.0", id: 1, method: "ping" }))
                .status,
            401,
        );

        // 3. Missing X-Plurnk-Workspace rejected as 400
        assert.equal(
            (await callMcp(mcpToken, null, { jsonrpc: "2.0", id: 1, method: "ping" })).status,
            400,
        );

        // 4. initialize + tools/list + notification + DELETE
        const initRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 1,
            method: "initialize",
        });
        assert.equal(initRes.status, 200);
        const initJson = (await initRes.json()) as {
            result: { protocolVersion: string; serverInfo: { name: string } };
        };
        assert.equal(initJson.result.serverInfo.name, "plurnkbot");

        const listRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 2,
            method: "tools/list",
        });
        const listJson = (await listRes.json()) as {
            result: { tools: Array<{ name: string }> };
        };
        assert.deepEqual(
            listJson.result.tools.map((tool) => tool.name),
            ["send_message", "react", "room_info"],
        );

        const notifRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            method: "notifications/initialized",
        });
        assert.equal(notifRes.status, 202);

        const delRes = await fetch(`${summary.httpUrl}${MCP_ENDPOINT_PATH}`, { method: "DELETE" });
        assert.equal(delRes.status, 204);

        // 5. Cross-owner isolation: 1001 cannot access 2002's workspace
        const crossRes = await callMcp(mcpToken, "tg-999", {
            jsonrpc: "2.0",
            id: 3,
            method: "tools/call",
            params: { name: "send_message", arguments: { text: "cross-owner" } },
        });
        const crossJson = (await crossRes.json()) as { result: { isError?: boolean } };
        assert.equal(crossJson.result.isError, true);

        // 6. Paused group rejects send_message
        const pausedRes = await callMcp(mcpToken, "tg-222", {
            jsonrpc: "2.0",
            id: 4,
            method: "tools/call",
            params: { name: "send_message", arguments: { text: "paused" } },
        });
        const pausedJson = (await pausedRes.json()) as { result: { isError?: boolean } };
        assert.equal(pausedJson.result.isError, true);

        // 7. send_message to active group & topic thread
        const sendRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 5,
            method: "tools/call",
            params: { name: "send_message", arguments: { text: "Hello Alpha", replyToMessageId: "77" } },
        });
        const sendJson = (await sendRes.json()) as {
            result: { content: Array<{ text: string }> };
        };
        const sendPayload = JSON.parse(sendJson.result.content[0].text) as {
            ok: boolean;
            chatId: string;
        };
        assert.equal(sendPayload.ok, true);
        assert.equal(sendPayload.chatId, "-100111");

        const topicRes = await callMcp(
            mcpToken,
            "tg-111",
            {
                jsonrpc: "2.0",
                id: 6,
                method: "tools/call",
                params: { name: "send_message", arguments: { text: "Topic update" } },
            },
            { "X-Plurnk-Session": "topic-42" },
        );
        const topicJson = (await topicRes.json()) as {
            result: { content: Array<{ text: string }> };
        };
        const topicPayload = JSON.parse(topicJson.result.content[0].text) as {
            ok: boolean;
            threadId: number;
            sessionName: string;
        };
        assert.equal(topicPayload.ok, true);
        assert.equal(topicPayload.threadId, 42);
        assert.equal(topicPayload.sessionName, "topic-42");

        // 8. room_info returns topic metadata and chat admins
        const infoRes = await callMcp(
            mcpToken,
            "tg-111",
            {
                jsonrpc: "2.0",
                id: 7,
                method: "tools/call",
                params: { name: "room_info", arguments: {} },
            },
            { "X-Plurnk-Session": "topic-42" },
        );
        const infoJson = (await infoRes.json()) as {
            result: { content: Array<{ text: string }> };
        };
        const infoPayload = JSON.parse(infoJson.result.content[0].text) as {
            topicTitle: string;
            admins: Array<{ tgid: string }>;
        };
        assert.equal(infoPayload.topicTitle, "Deploy Pipeline");
        assert.equal(infoPayload.admins[0].tgid, "1001");

        // 9. react and personal DM send_message
        await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 8,
            method: "tools/call",
            params: { name: "react", arguments: { messageId: "77", emoji: "🔥" } },
        });
        assert.equal(telegram.reactions.length, 1);
        assert.equal(telegram.reactions[0].emoji, "🔥");

        await callMcp(mcpToken, "personal", {
            jsonrpc: "2.0",
            id: 9,
            method: "tools/call",
            params: { name: "send_message", arguments: { text: "DM hello" } },
        });
        assert.equal(telegram.sent.length, 3);
        assert.equal(telegram.sent[1].options?.threadId, 42);
        assert.equal(telegram.sent[2].chatId, "1001");
    });
});
