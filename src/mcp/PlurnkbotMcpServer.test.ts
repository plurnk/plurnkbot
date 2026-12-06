import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type {
    TelegramChatRole,
    TelegramDownloadedFile,
    TelegramDownloadOptions,
    TelegramInboundEvent,
    TelegramParticipant,
    TelegramSendOptions,
    TelegramTransport,
} from "../adapters/telegram/TelegramClient.ts";
import { SqliteChatStateStore } from "../chat/ChatStateStore.ts";
import type { AcpBridgePort } from "../chat/PlurnkAcpBridge.ts";
import { readConfig } from "../Config.ts";
import Plurnkbot from "../Plurnkbot.ts";
import {
    buildChatMediaResourceUri,
    buildPlurnkMcpResourceUri,
    MCP_ENDPOINT_PATH,
    parseChatMediaResourceUri,
} from "./PlurnkbotMcpServer.ts";

class MockTelegramForMcp implements TelegramTransport {
    readonly files = new Map<string, Uint8Array>();
    readonly downloads: Array<{ readonly fileId: string; readonly maxBytes?: number }> = [];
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
    async downloadFile(
        fileId: string,
        options?: TelegramDownloadOptions,
    ): Promise<TelegramDownloadedFile> {
        this.downloads.push({
            fileId,
            ...(options?.maxBytes !== undefined ? { maxBytes: options.maxBytes } : {}),
        });
        const bytes = this.files.get(fileId);
        if (bytes === undefined) {
            throw new Error(`Unknown test file ${fileId}`);
        }
        return {
            bytes,
            filePath: `voice/${fileId}`,
            sizeBytes: bytes.byteLength,
        };
    }
}

describe("{§plurnkbot-mcp} Workspace-scoped loopback /mcp server", () => {
    it("{§plurnkbot-mcp} enforces loopback-only access, bearer auth, X-Plurnk-Workspace/X-Plurnk-Session scoping, and tool/resource execution", async (t) => {
        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());

        const telegram = new MockTelegramForMcp();
        const stubAcpBridge: AcpBridgePort = {
            async promptSession(req) {
                return {
                    messageId: req.messageId,
                    loopId: 1,
                    acpSessionId: `1#${req.sessionName}`,
                    daemonWorkspaceId: 1,
                };
            },
            async appendPassiveStream(req) {
                return {
                    entryId: 1,
                    target: req.target,
                    channel: "",
                    mimetype: req.mimetype ?? "application/jsonl",
                    state: "passive",
                    firstLine: 1,
                    lines: 1,
                    retainedBytes: Buffer.byteLength(req.content, "utf8"),
                    created: true,
                };
            },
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
            ownerId: "1001",
            workspaceId: "tg-111",
            label: "Alpha Group",
            kind: "group",
            engine: "telegram",
            roomId: "-100111",
            active: true,
        });
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "tg-222",
            label: "Paused Group",
            kind: "group",
            engine: "telegram",
            roomId: "-100222",
            active: false,
        });
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "personal",
            label: "Personal",
            kind: "personal",
            engine: "telegram",
            roomId: null,
            active: true,
        });
        await store.upsertWorkspace({
            ownerId: "2002",
            workspaceId: "tg-999",
            label: "Other Owner Group",
            kind: "group",
            engine: "telegram",
            roomId: "-100999",
            active: true,
        });
        await store.upsertTopic(groupWs.id, "42", "Deploy Pipeline", false);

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

        const initParams = {
            protocolVersion: "2025-03-26",
            capabilities: {},
            clientInfo: { name: "test-client", version: "1.0.0" },
        };

        // 4. initialize + tools/list + notification + DELETE
        const initRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 1,
            method: "initialize",
            params: initParams,
        });
        assert.equal(initRes.status, 200);
        const initJson = (await initRes.json()) as {
            result: { protocolVersion: string; serverInfo: { name: string; version: string } };
        };
        assert.equal(initJson.result.serverInfo.name, "plurnkbot");
        assert.notEqual(initJson.result.serverInfo.version, "0.1.0");

        const listRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 2,
            method: "tools/list",
        });
        const listJson = (await listRes.json()) as {
            result: {
                tools: Array<{
                    name: string;
                    annotations?: {
                        readOnlyHint?: boolean;
                        destructiveHint?: boolean;
                        idempotentHint?: boolean;
                        openWorldHint?: boolean;
                    };
                }>;
            };
        };
        assert.deepEqual(
            listJson.result.tools.map((tool) => tool.name),
            ["send_message", "react", "room_info"],
        );
        const byName = new Map(listJson.result.tools.map((tool) => [tool.name, tool]));
        assert.equal(byName.get("room_info")?.annotations?.readOnlyHint, true);
        assert.equal(byName.get("send_message")?.annotations?.readOnlyHint, false);
        assert.equal(byName.get("react")?.annotations?.readOnlyHint, false);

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
            roomId: string;
            engine: string;
        };
        assert.equal(sendPayload.ok, true);
        assert.equal(sendPayload.roomId, "-100111");
        assert.equal(sendPayload.engine, "telegram");

        // _meta.plurnkWorkspace + _meta.plurnkSession authorize even without X-Plurnk-Workspace header
        const topicRes = await callMcp(mcpToken, null, {
            jsonrpc: "2.0",
            id: 6,
            method: "tools/call",
            params: {
                name: "send_message",
                arguments: { text: "Topic update" },
                _meta: { plurnkWorkspace: "tg-111", plurnkSession: "topic-42" },
            },
        });
        const topicJson = (await topicRes.json()) as {
            result: { content: Array<{ text: string }> };
        };
        const topicPayload = JSON.parse(topicJson.result.content[0].text) as {
            ok: boolean;
            threadId: string;
            sessionName: string;
        };
        assert.equal(topicPayload.ok, true);
        assert.equal(topicPayload.threadId, "42");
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
            engine: string;
            admins: Array<{ userId: string }>;
        };
        assert.equal(infoPayload.topicTitle, "Deploy Pipeline");
        assert.equal(infoPayload.engine, "telegram");
        assert.equal(infoPayload.admins[0].userId, "1001");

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

        // 10. Lazy MCP media resources: canonical chat://media/{messageId} only (no legacy telegram://)
        assert.equal(
            buildPlurnkMcpResourceUri(
                "plurnkbot",
                buildChatMediaResourceUri("42", "voice.ogg"),
            ),
            "plurnkbot:///resources/chat%3A%2F%2Fmedia%2F42%2Fvoice.ogg",
        );
        assert.deepEqual(parseChatMediaResourceUri("chat://media/42/voice.ogg"), {
            messageId: "42",
            fileName: "voice.ogg",
        });
        assert.deepEqual(parseChatMediaResourceUri("chat://media/%24ev12345/pic.png"), {
            messageId: "$ev12345",
            fileName: "pic.png",
        });
        assert.equal(parseChatMediaResourceUri("chat://media/42/.."), null);
        assert.equal(parseChatMediaResourceUri("telegram://media/42/voice.ogg"), null);
        assert.equal(parseChatMediaResourceUri("file:///etc/passwd"), null);

        const initCapsRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 10,
            method: "initialize",
            params: initParams,
        });
        const initCaps = (await initCapsRes.json()) as {
            result: { capabilities: { tools?: unknown; resources?: unknown } };
        };
        assert.ok(initCaps.result.capabilities.resources !== undefined);

        const templatesRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 11,
            method: "resources/templates/list",
        });
        const templatesJson = (await templatesRes.json()) as {
            result: { resourceTemplates: Array<{ uriTemplate: string }> };
        };
        assert.equal(templatesJson.result.resourceTemplates[0]?.uriTemplate, "chat://media/{messageId}");

        const oggBytes = new Uint8Array([0x4f, 0x67, 0x67, 0x53, 0x00, 0x02]);
        const noteBytes = new TextEncoder().encode("hello from notes\n");
        telegram.files.set("voice-file-42", oggBytes);
        telegram.files.set("note-file-43", noteBytes);
        await store.upsertChatMedia({
            workspaceBindingId: groupWs.id,
            messageId: "42",
            sessionName: "chat",
            mediaRef: "voice-file-42",
            kind: "voice",
            mimeType: "audio/ogg",
            fileName: "voice.ogg",
            sizeBytes: oggBytes.byteLength,
            durationSec: 14,
        });
        await store.upsertChatMedia({
            workspaceBindingId: groupWs.id,
            messageId: "43",
            sessionName: "chat",
            mediaRef: "note-file-43",
            kind: "document",
            mimeType: "text/plain",
            fileName: "notes.txt",
            sizeBytes: noteBytes.byteLength,
            durationSec: null,
        });
        await store.upsertChatMedia({
            workspaceBindingId: groupWs.id,
            messageId: "44",
            sessionName: "chat",
            mediaRef: "huge-file-44",
            kind: "audio",
            mimeType: "audio/mpeg",
            fileName: "huge.mp3",
            sizeBytes: 15 * 1024 * 1024,
            durationSec: 600,
        });

        const resList = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 12,
            method: "resources/list",
        });
        const resListJson = (await resList.json()) as {
            result: { resources: Array<{ uri: string; mimeType: string }> };
        };
        assert.equal(resListJson.result.resources.length, 3);
        assert.ok(
            resListJson.result.resources.some(
                (r) => r.uri === "chat://media/42/voice.ogg" && r.mimeType === "audio/ogg",
            ),
        );
        assert.equal(telegram.downloads.length, 0, "resources/list must never eagerly download bytes");

        // Lazy binary read fetches bytes on demand and returns base64 blob
        const readVoiceRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 13,
            method: "resources/read",
            params: { uri: "chat://media/42/voice.ogg" },
        });
        const readVoiceJson = (await readVoiceRes.json()) as {
            result: { contents: Array<{ uri: string; mimeType: string; blob?: string }> };
        };
        assert.equal(readVoiceJson.result.contents.length, 1);
        assert.equal(readVoiceJson.result.contents[0].mimeType, "audio/ogg");
        assert.deepEqual(
            Buffer.from(readVoiceJson.result.contents[0].blob ?? "", "base64"),
            Buffer.from(oggBytes),
        );
        assert.equal(telegram.downloads.length, 1);

        // Text document read returns UTF-8 text instead of base64 blob
        const readNoteRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 14,
            method: "resources/read",
            params: { uri: "chat://media/43/notes.txt" },
        });
        const readNoteJson = (await readNoteRes.json()) as {
            result: { contents: Array<{ uri: string; mimeType: string; text?: string }> };
        };
        assert.equal(readNoteJson.result.contents[0].text, "hello from notes\n");

        // Oversized media is rejected without calling downloadFile
        const oversizedRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 15,
            method: "resources/read",
            params: { uri: "chat://media/44/huge.mp3" },
        });
        const oversizedJson = (await oversizedRes.json()) as { error?: { code: number } };
        assert.equal(oversizedJson.error?.code, -32603);
        assert.equal(telegram.downloads.length, 2);

        // Cross-workspace isolation: personal workspace cannot read tg-111's media #42
        // (MCP 2026-07-28 maps ResourceNotFoundError -> -32602 Invalid Params)
        const crossMediaRes = await callMcp(mcpToken, "personal", {
            jsonrpc: "2.0",
            id: 16,
            method: "resources/read",
            params: { uri: "chat://media/42/voice.ogg" },
        });
        const crossMediaJson = (await crossMediaRes.json()) as { error?: { code: number } };
        assert.equal(crossMediaJson.error?.code, -32602);

        // Inactive group rejects resource reads, unregistered scheme and traversal both return -32602
        const pausedMediaRes = await callMcp(mcpToken, "tg-222", {
            jsonrpc: "2.0",
            id: 17,
            method: "resources/read",
            params: { uri: "chat://media/42/voice.ogg" },
        });
        assert.equal(
            ((await pausedMediaRes.json()) as { error?: { code: number } }).error?.code,
            -32602,
        );

        const badSchemeRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 18,
            method: "resources/read",
            params: { uri: "telegram://media/42/voice.ogg" },
        });
        assert.equal(
            ((await badSchemeRes.json()) as { error?: { code: number } }).error?.code,
            -32602,
        );

        const traversalUriRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 19,
            method: "resources/read",
            params: { uri: "chat://media/42/.." },
        });
        assert.equal(
            ((await traversalUriRes.json()) as { error?: { code: number } }).error?.code,
            -32602,
        );
    });
});
