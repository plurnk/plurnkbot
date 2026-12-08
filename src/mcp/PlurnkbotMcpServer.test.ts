import assert from "node:assert/strict";
import { describe, it } from "node:test";
import TelegramAdapter from "../adapters/telegram/TelegramAdapter.ts";
import TelegramClient, {
    type TelegramChatRole,
    type TelegramDownloadedFile,
    type TelegramDownloadOptions,
    type TelegramInboundEvent,
    type TelegramParticipant,
    type TelegramSendOptions,
    type TelegramTransport,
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

        // 7. send_message to active group & topic thread returns lean domain receipts ({§plurnkbot-model-perspective})
        const sendRes = await callMcp(mcpToken, "tg-111", {
            jsonrpc: "2.0",
            id: 5,
            method: "tools/call",
            params: { name: "send_message", arguments: { text: "Hello Alpha", replyToMessageId: "77" } },
        });
        const sendJson = (await sendRes.json()) as {
            result: { content: Array<{ text: string }> };
        };
        const sendPayload = JSON.parse(sendJson.result.content[0].text) as Record<string, unknown>;
        assert.deepEqual(sendPayload, { ok: true, messageId: "801" });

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
        const topicPayload = JSON.parse(topicJson.result.content[0].text) as Record<
            string,
            unknown
        >;
        assert.deepEqual(topicPayload, { ok: true, threadId: "42", messageId: "802" });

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

    it("{§plurnkbot-mcp} {§plurnkbot-model-perspective} dynamically filters tools/list and schema properties per workspace without leaking Bot API internals, and executes full room, forum, channel, and moderation tools over TelegramClient", async (t) => {
        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());

        const botId = 999000;
        const apiCalls: Array<{ method: string; body: Record<string, unknown> }> = [];
        const roomMeta = new Map<string, Record<string, unknown>>([
            [
                "-100301",
                {
                    id: -100301,
                    type: "supergroup",
                    title: "Non-Admin Group",
                    is_forum: false,
                    permissions: { can_send_messages: true },
                },
            ],
            [
                "-100302",
                {
                    id: -100302,
                    type: "supergroup",
                    title: "Forum Mod Group",
                    linked_chat_id: -100303,
                    is_forum: true,
                    slow_mode_delay: 10,
                    description: "Engineering forum",
                    permissions: { can_send_messages: true, can_send_polls: true },
                },
            ],
            [
                "-100303",
                {
                    id: -100303,
                    type: "channel",
                    title: "Announcements Channel",
                    username: "ann_chan",
                    linked_chat_id: -100302,
                    description: "Official broadcasts",
                },
            ],
            [
                "-100304",
                {
                    id: -100304,
                    type: "supergroup",
                    title: "Non-Forum Admin Supergroup",
                    is_forum: false,
                    permissions: { can_send_messages: true },
                },
            ],
        ]);
        const botMemberByRoom = new Map<string, Record<string, unknown>>([
            ["-100301", { status: "member", user: { id: botId, is_bot: true, first_name: "Bot" } }],
            [
                "-100302",
                {
                    status: "administrator",
                    user: { id: botId, is_bot: true, first_name: "Bot" },
                    can_delete_messages: true,
                    can_restrict_members: true,
                    can_manage_topics: true,
                },
            ],
            [
                "-100303",
                {
                    status: "administrator",
                    user: { id: botId, is_bot: true, first_name: "Bot" },
                    can_post_messages: true,
                    can_edit_messages: true,
                    can_pin_messages: true,
                    can_change_info: true,
                    can_invite_users: true,
                    can_promote_members: true,
                },
            ],
            [
                "-100304",
                {
                    status: "administrator",
                    user: { id: botId, is_bot: true, first_name: "Bot" },
                    can_delete_messages: true,
                    can_manage_topics: true,
                },
            ],
        ]);

        const client = new TelegramClient({
            apiOrigin: "http://127.0.0.1:1",
            botToken: `${botId}:test-full-mcp-token`,
            botHandle: "plurnkbot",
            botUserId: String(botId),
            deleteBatchMs: 0,
            rateLimit: { enabled: false },
            fetchImpl: async (input, init) => {
                const url = String(input);
                const method = url.slice(url.lastIndexOf("/") + 1);
                const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
                apiCalls.push({ method, body });

                if (method === "getUpdates") {
                    await new Promise<void>((resolve) => {
                        if (init?.signal?.aborted) {
                            resolve();
                            return;
                        }
                        init?.signal?.addEventListener("abort", () => resolve(), { once: true });
                    });
                    return new Response(JSON.stringify({ ok: true, result: [] }), { status: 200 });
                }
                if (method === "getChat") {
                    const chat = roomMeta.get(String(body.chat_id));
                    return new Response(
                        JSON.stringify({ ok: true, result: chat ?? { id: Number(body.chat_id), type: "supergroup" } }),
                        { status: 200 },
                    );
                }
                if (method === "getChatMemberCount") {
                    return new Response(JSON.stringify({ ok: true, result: 42 }), { status: 200 });
                }
                if (method === "getChatAdministrators") {
                    return new Response(
                        JSON.stringify({
                            ok: true,
                            result: [
                                {
                                    status: "creator",
                                    user: { id: 1001, is_bot: false, first_name: "Alice", username: "alice" },
                                },
                            ],
                        }),
                        { status: 200 },
                    );
                }
                if (method === "getChatMember") {
                    if (Number(body.user_id) === botId) {
                        return new Response(
                            JSON.stringify({
                                ok: true,
                                result:
                                    botMemberByRoom.get(String(body.chat_id)) ?? {
                                        status: "member",
                                        user: { id: botId, is_bot: true, first_name: "Bot" },
                                    },
                            }),
                            { status: 200 },
                        );
                    }
                    return new Response(
                        JSON.stringify({
                            ok: true,
                            result: {
                                status: "restricted",
                                is_member: true,
                                until_date: 1_800_000_000,
                                can_send_messages: false,
                                user: { id: Number(body.user_id), is_bot: false, first_name: "Bob", username: "bob" },
                            },
                        }),
                        { status: 200 },
                    );
                }
                if (method === "deleteMessage" && Number(body.message_id) === 9999) {
                    return new Response(
                        JSON.stringify({
                            ok: false,
                            error_code: 400,
                            description: "Bad Request: message can't be deleted for everyone",
                        }),
                        { status: 400 },
                    );
                }
                if (
                    method === "sendMessage" ||
                    method === "copyMessage" ||
                    method === "forwardMessage" ||
                    method === "sendPhoto"
                ) {
                    return new Response(
                        JSON.stringify({ ok: true, result: { message_id: 700 + apiCalls.length } }),
                        { status: 200 },
                    );
                }
                if (method === "sendPoll") {
                    return new Response(
                        JSON.stringify({
                            ok: true,
                            result: { message_id: 888, poll: { id: "poll_1", question: body.question } },
                        }),
                        { status: 200 },
                    );
                }
                if (method === "stopPoll") {
                    return new Response(
                        JSON.stringify({
                            ok: true,
                            result: {
                                id: "poll_1",
                                question: "Ship today?",
                                total_voter_count: 5,
                                is_closed: true,
                                options: [
                                    { text: "Yes", voter_count: 4 },
                                    { text: "No", voter_count: 1 },
                                ],
                            },
                        }),
                        { status: 200 },
                    );
                }
                if (method === "createForumTopic") {
                    return new Response(
                        JSON.stringify({
                            ok: true,
                            result: { message_thread_id: 77, name: body.name },
                        }),
                        { status: 200 },
                    );
                }
                if (
                    method === "createChatInviteLink" ||
                    method === "editChatInviteLink" ||
                    method === "revokeChatInviteLink"
                ) {
                    return new Response(
                        JSON.stringify({
                            ok: true,
                            result: {
                                invite_link: "https://t.me/+invite777",
                                name: body.name ?? "VIP",
                                ...(typeof body.expire_date === "number"
                                    ? { expire_date: body.expire_date }
                                    : {}),
                                creates_join_request: body.creates_join_request === true,
                                is_revoked: method === "revokeChatInviteLink",
                            },
                        }),
                        { status: 200 },
                    );
                }
                return new Response(JSON.stringify({ ok: true, result: true }), { status: 200 });
            },
        });
        t.after(() => client.close());

        const adapter = new TelegramAdapter({ telegram: client, botHandle: "plurnkbot" });
        const mcpToken = "full-mcp-secret-token-0123456789";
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
        const stubAcp: AcpBridgePort = {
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
                    retainedBytes: req.content.length,
                    created: true,
                };
            },
            async stopOwner() {},
            async stopAll() {},
        };
        const app = new Plurnkbot({ config, store, adapter, acpBridge: stubAcp });
        const summary = await app.start();
        t.after(() => app.stop());

        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "dm-ws",
            label: "DM",
            kind: "personal",
            engine: "telegram",
            roomId: null,
            active: true,
        });
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "paused-ws",
            label: "Paused",
            kind: "group",
            engine: "telegram",
            roomId: "-100300",
            active: false,
        });
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "member-ws",
            label: "Member Group",
            kind: "group",
            engine: "telegram",
            roomId: "-100301",
            active: true,
        });
        const modWs = await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "mod-ws",
            label: "Mod Group",
            kind: "group",
            engine: "telegram",
            roomId: "-100302",
            active: true,
        });
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "chan-ws",
            label: "Channel",
            kind: "group",
            engine: "telegram",
            roomId: "-100303",
            active: true,
        });
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "nonforum-admin-ws",
            label: "Non-Forum Admin",
            kind: "group",
            engine: "telegram",
            roomId: "-100304",
            active: true,
        });
        await store.upsertChatMedia({
            workspaceBindingId: modWs.id,
            messageId: "55",
            sessionName: "chat",
            mediaRef: "tg_photo_file_55",
            kind: "photo",
            mimeType: "image/jpeg",
            fileName: "snap.jpg",
            sizeBytes: 1024,
            durationSec: null,
        });

        const rpc = async (workspace: string, method: string, params: Record<string, unknown> = {}) => {
            const res = await fetch(`${summary.httpUrl}${MCP_ENDPOINT_PATH}`, {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    Authorization: `Bearer ${mcpToken}`,
                    "X-Plurnk-Workspace": workspace,
                },
                body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
            });
            return (await res.json()) as {
                result?: {
                    tools?: Array<{
                        name: string;
                        description: string;
                        inputSchema: { properties?: Record<string, unknown> };
                    }>;
                    resourceTemplates?: Array<{ uriTemplate: string }>;
                    content?: Array<{ text: string }>;
                    isError?: boolean;
                };
            };
        };

        // 1. Unbound & paused workspaces return [] tools and [] resourceTemplates!
        assert.deepEqual((await rpc("unbound-code-repo", "tools/list")).result?.tools, []);
        assert.deepEqual(
            (await rpc("unbound-code-repo", "resources/templates/list")).result?.resourceTemplates,
            [],
        );
        assert.deepEqual((await rpc("paused-ws", "tools/list")).result?.tools, []);

        // 2. Personal DM exposes only 1:1 DM tools (omitting room_info, topic/moderation/invite tools, and threadId!)
        const dmToolEntries = (await rpc("dm-ws", "tools/list")).result!.tools!;
        const dmTools = dmToolEntries.map((x) => x.name);
        assert.deepEqual(dmTools, [
            "send_message",
            "edit_message",
            "copy_message",
            "forward_message",
            "send_media",
            "send_poll",
            "stop_poll",
            "react",
        ]);
        for (const tool of dmToolEntries) {
            assert.equal(
                "threadId" in (tool.inputSchema.properties ?? {}),
                false,
                `DM tool ${tool.name} must not advertise forum threadId`,
            );
        }

        // 3. Non-admin & non-forum groups omit forum topic tools AND omit threadId from schemas!
        const memberToolEntries = (await rpc("member-ws", "tools/list")).result!.tools!;
        const memberTools = memberToolEntries.map((x) => x.name);
        assert.deepEqual(memberTools, [
            "send_message",
            "edit_message",
            "copy_message",
            "forward_message",
            "send_media",
            "send_poll",
            "stop_poll",
            "react",
            "room_info",
            "get_member",
        ]);
        assert.equal("threadId" in (memberToolEntries[0].inputSchema.properties ?? {}), false);

        const nonForumAdminTools = (await rpc("nonforum-admin-ws", "tools/list")).result!.tools!.map(
            (x) => x.name,
        );
        assert.ok(nonForumAdminTools.includes("delete_message"));
        assert.ok(
            !nonForumAdminTools.includes("create_topic") &&
                !nonForumAdminTools.includes("edit_topic") &&
                !nonForumAdminTools.includes("close_topic"),
            "non-forum supergroup must not advertise forum topic tools even when can_manage_topics is set",
        );

        // 4. Partial-admin forum supergroup exposes granted delete + restrict/ban + topic tools & threadId,
        //    omitting ungranted promote_member / create_invite_link / pin_message, with zero Bot API wire leaks
        const modToolEntries = (await rpc("mod-ws", "tools/list")).result!.tools!;
        const modTools = modToolEntries.map((x) => x.name);
        assert.ok(modTools.includes("delete_message"));
        assert.ok(modTools.includes("delete_messages"));
        assert.ok(modTools.includes("restrict_member"));
        assert.ok(modTools.includes("ban_member"));
        assert.ok(modTools.includes("set_room_permissions"));
        assert.ok(modTools.includes("create_topic"));
        assert.ok(!modTools.includes("promote_member"));
        assert.ok(!modTools.includes("create_invite_link"));
        assert.ok(!modTools.includes("pin_message"));
        assert.equal("threadId" in (modToolEntries[0].inputSchema.properties ?? {}), true);
        const deleteDesc = modToolEntries.find((x) => x.name === "delete_message")!.description;
        assert.ok(deleteDesc.includes("48-hour"), "delete_message must note 48h deletion window");

        const chanToolEntries = (await rpc("chan-ws", "tools/list")).result!.tools!;
        for (const tool of [...modToolEntries, ...chanToolEntries]) {
            const serialized = JSON.stringify(tool);
            assert.doesNotMatch(
                serialized,
                /can_[a-z_]+|chat_join_request|file_id|Numeric Telegram|untilDateSec|expireDateSec|iconCustomEmojiId|7322096/u,
                `tool ${tool.name} leaked Telegram wire internals: ${serialized}`,
            );
        }

        // 5. Broadcast channel exposes channel publishing + pins + invites + promote,
        //    omitting supergroup-only restrict_member / set_room_permissions / create_topic
        const chanTools = chanToolEntries.map((x) => x.name);
        assert.ok(chanTools.includes("send_message"));
        assert.ok(chanTools.includes("pin_message"));
        assert.ok(chanTools.includes("create_invite_link"));
        assert.ok(chanTools.includes("approve_join_request"));
        assert.ok(chanTools.includes("promote_member"));
        assert.ok(!chanTools.includes("restrict_member"));
        assert.ok(!chanTools.includes("set_room_permissions"));
        assert.ok(!chanTools.includes("create_topic"));

        // 6. Execute tools across mod-ws and chan-ws
        const callTool = async (
            ws: string,
            name: string,
            args: Record<string, unknown>,
        ): Promise<{ isError: boolean; payload: Record<string, unknown> }> => {
            const out = await rpc(ws, "tools/call", { name, arguments: args });
            return {
                isError: out.result?.isError === true,
                payload: JSON.parse(out.result!.content![0].text) as Record<string, unknown>,
            };
        };

        const info = await callTool("mod-ws", "room_info", {});
        assert.equal(info.isError, false);
        assert.equal(info.payload.roomType, "supergroup");
        assert.equal(info.payload.linkedRoomId, "-100303");
        assert.equal(info.payload.memberCount, 42);
        assert.equal(
            (info.payload.botPermissions as Record<string, unknown>).canDeleteMessages,
            true,
        );

        assert.equal((await callTool("mod-ws", "edit_message", { messageId: "12", text: "Updated" })).isError, false);
        assert.equal((await callTool("mod-ws", "delete_message", { messageId: "13" })).isError, false);
        assert.equal(
            (await callTool("mod-ws", "delete_messages", { messageIds: ["14", "15"] })).payload.deletedCount,
            2,
        );

        // >48h Telegram error surfaces honestly as structured chat-api-error
        const oldDel = await callTool("mod-ws", "delete_message", { messageId: "9999" });
        assert.equal(oldDel.isError, true);
        assert.equal(oldDel.payload.error, "chat-api-error");
        assert.ok(String(oldDel.payload.detail).includes("message can't be deleted"));

        // copy_message & forward_message allow linked chat (-100303) and reject foreign unowned chat (-100999999)
        assert.equal(
            (await callTool("mod-ws", "copy_message", { fromRoomId: "-100303", messageId: "7", caption: "Repost" })).isError,
            false,
        );
        assert.equal(
            (await callTool("mod-ws", "copy_message", { fromRoomId: "-100999999", messageId: "7" })).payload.error,
            "forbidden-source-room",
        );
        assert.equal(
            (await callTool("mod-ws", "forward_message", { fromRoomId: "-100303", messageId: "8" })).isError,
            false,
        );

        // send_media resolves chat://media/55 -> tg_photo_file_55, rejects raw file_ids, and blocks loopback http:// URLs
        assert.equal(
            (await callTool("mod-ws", "send_media", { kind: "photo", media: "chat://media/55", caption: "Indexed" })).isError,
            false,
        );
        assert.equal(
            apiCalls.find((c) => c.method === "sendPhoto")?.body.photo,
            "tg_photo_file_55",
        );
        assert.equal(
            (await callTool("mod-ws", "send_media", { kind: "photo", media: "tg_photo_file_55" })).isError,
            true,
        );
        assert.equal(
            (await callTool("mod-ws", "send_media", { kind: "photo", media: "http://127.0.0.1:9000/secret.png" })).isError,
            true,
        );

        // Polls, pins, room settings, topics (semantic iconColor -> Bot API RGB), invites (ISO expiresAt), members (ISO until), joins, promote
        const poll = await callTool("mod-ws", "send_poll", {
            question: "Ship today?",
            options: ["Yes", "No"],
        });
        assert.equal(poll.payload.pollId, "poll_1");
        assert.equal("roomId" in poll.payload, false);
        const stopped = await callTool("mod-ws", "stop_poll", { messageId: "888" });
        assert.equal((stopped.payload.poll as Record<string, unknown>).totalVoterCount, 5);

        assert.equal((await callTool("chan-ws", "pin_message", { messageId: "21", disableNotification: true })).isError, false);
        assert.equal((await callTool("chan-ws", "unpin_message", { messageId: "21" })).isError, false);
        assert.equal((await callTool("chan-ws", "set_room_title", { title: "Plurnk Official" })).isError, false);
        assert.equal((await callTool("chan-ws", "set_room_description", { description: "Updates" })).isError, false);
        assert.equal(
            (await callTool("mod-ws", "set_room_permissions", { canSendMessages: true, canSendPolls: false })).isError,
            false,
        );

        const createdTopic = await callTool("mod-ws", "create_topic", {
            name: "Incidents",
            iconColor: "violet",
        });
        assert.equal(createdTopic.payload.threadId, "77");
        assert.equal(createdTopic.payload.sessionName, "topic-77");
        assert.equal("roomId" in createdTopic.payload, false);
        assert.equal(
            apiCalls.find((c) => c.method === "createForumTopic")?.body.icon_color,
            13338331,
        );
        assert.equal((await callTool("mod-ws", "edit_topic", { threadId: "77", name: "Resolved Incidents" })).isError, false);
        assert.equal((await callTool("mod-ws", "close_topic", { threadId: "77" })).isError, false);
        assert.equal((await callTool("mod-ws", "reopen_topic", { threadId: "77" })).isError, false);
        assert.equal((await callTool("mod-ws", "delete_topic", { threadId: "77" })).isError, false);

        const invite = await callTool("chan-ws", "create_invite_link", {
            name: "Subscribers",
            expiresAt: "2027-01-15T08:00:00Z",
            createsJoinRequest: true,
        });
        assert.equal(invite.payload.inviteLink, "https://t.me/+invite777");
        assert.equal(invite.payload.expiresAt, "2027-01-15T08:00:00Z");
        assert.equal("expireDateSec" in invite.payload, false);
        assert.equal("roomId" in invite.payload, false);
        assert.equal(
            apiCalls.find((c) => c.method === "createChatInviteLink")?.body.expire_date,
            1_800_000_000,
        );
        assert.equal(
            (await callTool("chan-ws", "edit_invite_link", { inviteLink: "https://t.me/+invite777", name: "VIP2" })).isError,
            false,
        );
        assert.equal(
            (await callTool("chan-ws", "revoke_invite_link", { inviteLink: "https://t.me/+invite777" })).payload.isRevoked,
            true,
        );

        const memberInfo = await callTool("mod-ws", "get_member", { userId: "2002" });
        const memberObj = memberInfo.payload.member as Record<string, unknown>;
        assert.equal(memberObj.status, "restricted");
        assert.equal(memberObj.until, "2027-01-15T08:00:00Z");
        assert.equal("untilDateSec" in memberObj, false);
        assert.equal("roomId" in memberInfo.payload, false);
        const restrictRes = await callTool("mod-ws", "restrict_member", {
            userId: "2002",
            permissions: { canSendMessages: false },
            until: "2027-01-15T08:00:00Z",
        });
        assert.equal(restrictRes.isError, false);
        assert.equal(restrictRes.payload.until, "2027-01-15T08:00:00Z");
        assert.equal(
            apiCalls.find((c) => c.method === "restrictChatMember")?.body.until_date,
            1_800_000_000,
        );
        assert.equal((await callTool("mod-ws", "ban_member", { userId: "2002", revokeMessages: true })).isError, false);
        assert.equal((await callTool("mod-ws", "unban_member", { userId: "2002" })).isError, false);
        assert.equal((await callTool("chan-ws", "approve_join_request", { userId: "3003" })).payload.decision, "approved");
        assert.equal((await callTool("chan-ws", "decline_join_request", { userId: "3004" })).payload.decision, "declined");
        assert.equal(
            (await callTool("chan-ws", "promote_member", { userId: "2002", canPostMessages: true, customTitle: "Editor" })).isError,
            false,
        );
        assert.ok(apiCalls.some((c) => c.method === "setChatAdministratorCustomTitle"));
    });
});
