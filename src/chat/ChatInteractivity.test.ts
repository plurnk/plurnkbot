import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { describe, it } from "node:test";
import { createNodeHttpHandler } from "@agentclientprotocol/sdk/experimental/node";
import { AcpServer } from "@agentclientprotocol/sdk/experimental/server";
import {
    agent as createAcpAgent,
    methods,
    PROTOCOL_VERSION,
    RequestError,
    type AgentConnection,
} from "@agentclientprotocol/sdk/experimental/v2/unstable";
import { Problems } from "@plurnk/plurnk-contracts";
import TelegramAdapter, { TELEGRAM_ENGINE } from "../adapters/telegram/TelegramAdapter.ts";
import TelegramClient, {
    chunkTelegramMarkdown,
    TELEGRAM_WEBHOOK_PATH,
    type TelegramBotCommand,
    type TelegramCallbackAnswerOptions,
    type TelegramChatActionOptions,
    type TelegramChatRole,
    type TelegramCommandScope,
    type TelegramEditOptions,
    type TelegramInboundEvent,
    type TelegramParticipant,
    type TelegramSendOptions,
    type TelegramTransport,
} from "../adapters/telegram/TelegramClient.ts";
import {
    fitMarkdownForTelegramHtml,
    markdownToTelegramHtml,
} from "../adapters/telegram/TelegramFormatting.ts";
import { readConfig } from "../Config.ts";
import Plurnkbot from "../Plurnkbot.ts";
import {
    classifyOutboundMediaKind,
    type ChatParticipant,
    type ChatSendMediaOptions,
} from "./ChatAdapter.ts";
import ChatBridge, {
    DEFAULT_GROUP_BOT_COMMANDS,
    DEFAULT_PRIVATE_BOT_COMMANDS,
    resolveGroupBotCommands,
    fenceJsonCodeBlock,
    formatAgentReplyMarkdown,
    GROUP_SESSION_NAME,
    isStandaloneJsonPayload,
    sessionNameForThread,
} from "./ChatBridge.ts";
import { SqliteChatStateStore } from "./ChatStateStore.ts";
import PlurnkAcpBridge, {
    extractDirectAcpActorId,
    extractPlurnkProblem,
    type AcpBridgePort,
    type AgentElicitationRequest,
    type PassiveStreamAppendRequest,
    type PassiveStreamResult,
    type PromptSessionReceipt,
    type PromptSessionRequest,
    type SetSessionTitleRequest,
} from "./PlurnkAcpBridge.ts";
import { extractPlurnkActors } from "../mcp/PlurnkbotMcpServer.ts";
import { SingleServiceBackend, type PlurnkBackend } from "./PlurnkBackend.ts";

class InteractiveMockTelegram implements TelegramTransport {
    readonly #parser: TelegramClient;
    readonly roles = new Map<string, TelegramChatRole | null>();
    readonly sent: Array<{
        readonly messageId: string;
        readonly chatId: string;
        readonly text: string;
        readonly options?: TelegramSendOptions;
    }> = [];
    readonly edits: Array<{
        readonly chatId: string;
        readonly messageId: string;
        readonly text: string;
        readonly options?: TelegramEditOptions;
    }> = [];
    readonly inlineEdits: Array<{
        readonly inlineMessageId: string;
        readonly text: string;
        readonly options?: TelegramEditOptions;
    }> = [];
    readonly answers: Array<{
        readonly callbackQueryId: string;
        readonly options?: TelegramCallbackAnswerOptions;
    }> = [];
    readonly actions: Array<{
        readonly chatId: string;
        readonly action: string;
        readonly options?: TelegramChatActionOptions;
    }> = [];
    readonly reactions: Array<{
        readonly chatId: string;
        readonly messageId: string;
        readonly emoji: string;
    }> = [];
    readonly webhooks: string[] = [];
    readonly commands: Array<{
        readonly commands: readonly TelegramBotCommand[];
        readonly scope?: TelegramCommandScope;
    }> = [];
    #nextId = 500;

    constructor(botToken = "test-bot-token", publicOrigin = "https://bot.example.com") {
        this.#parser = new TelegramClient({
            apiOrigin: "https://api.telegram.org",
            botToken,
            botHandle: "plurnkbot",
            publicOrigin,
        });
    }

    get webhookSecret(): string {
        return this.#parser.webhookSecret;
    }
    verifyWebhookSecret(suppliedToken: string | undefined): void {
        this.#parser.verifyWebhookSecret(suppliedToken);
    }
    async registerWebhook(webhookUrl: string): Promise<void> {
        this.webhooks.push(webhookUrl);
    }
    async registerCommands(
        commands: readonly TelegramBotCommand[],
        scope?: TelegramCommandScope,
    ): Promise<void> {
        this.commands.push({ commands, ...(scope === undefined ? {} : { scope }) });
    }
    parseUpdate(payload: unknown): readonly TelegramInboundEvent[] {
        return this.#parser.parseUpdate(payload);
    }
    async getChatMember(chatId: string, tgid: string): Promise<TelegramChatRole | null> {
        return this.roles.get(`${chatId}:${tgid}`) ?? null;
    }
    async listChatAdministrators(): Promise<readonly TelegramParticipant[]> {
        return [];
    }
    async sendMessage(
        chatId: string,
        text: string,
        options?: TelegramSendOptions,
    ): Promise<string | null> {
        this.#nextId += 1;
        const messageId = String(this.#nextId);
        this.sent.push({
            messageId,
            chatId,
            text,
            ...(options === undefined ? {} : { options }),
        });
        return messageId;
    }
    async editMessageText(
        chatId: string,
        messageId: string,
        text: string,
        options?: TelegramEditOptions,
    ): Promise<void> {
        this.edits.push({
            chatId,
            messageId,
            text,
            ...(options === undefined ? {} : { options }),
        });
    }
    async editInlineMessageText(
        inlineMessageId: string,
        text: string,
        options?: TelegramEditOptions,
    ): Promise<void> {
        this.inlineEdits.push({
            inlineMessageId,
            text,
            ...(options === undefined ? {} : { options }),
        });
    }
    async answerCallbackQuery(
        callbackQueryId: string,
        options?: TelegramCallbackAnswerOptions,
    ): Promise<void> {
        this.answers.push({
            callbackQueryId,
            ...(options === undefined ? {} : { options }),
        });
    }
    async sendChatAction(
        chatId: string,
        action: "typing",
        options?: TelegramChatActionOptions,
    ): Promise<void> {
        this.actions.push({ chatId, action, ...(options === undefined ? {} : { options }) });
    }
    async setMessageReaction(chatId: string, messageId: string, emoji: string): Promise<void> {
        this.reactions.push({ chatId, messageId, emoji });
    }
}

class RecordingBridge implements AcpBridgePort {
    readonly prompts: PromptSessionRequest[] = [];
    readonly appends: PassiveStreamAppendRequest[] = [];
    readonly sessionTitles: SetSessionTitleRequest[] = [];
    async promptSession(request: PromptSessionRequest): Promise<PromptSessionReceipt> {
        this.prompts.push(request);
        return {
            messageId: request.messageId,
            loopId: this.prompts.length,
            acpSessionId: `1#${request.sessionName}`,
            daemonWorkspaceId: 1,
        };
    }
    async appendPassiveStream(request: PassiveStreamAppendRequest): Promise<PassiveStreamResult> {
        this.appends.push(request);
        return {
            entryId: this.appends.length,
            target: request.target,
            channel: "",
            mimetype: request.mimetype ?? "application/jsonl",
            state: "passive",
            firstLine: 1,
            lines: this.appends.length,
            retainedBytes: Buffer.byteLength(request.content, "utf8"),
            created: true,
        };
    }
    async setSessionTitle(request: SetSessionTitleRequest): Promise<void> {
        this.sessionTitles.push(request);
    }
    async stopOwner(): Promise<void> {}
    async stopAll(): Promise<void> {}
}

describe("{§plurnkbot-chat-bridge} Chat interactivity: HTML formatting, Forum Topics, inline proposals, typing, Watch plane, elicitations, and storage", () => {
    it("{§plurnkbot-chat-bridge} renders Markdown safely to Telegram HTML and falls back to plain text on HTTP 400 entity parse errors", async () => {
        const md = [
            "## Deploy **Status**",
            "Hello @alice_dev — see `foo_bar` & <script>alert(1)</script>!",
            "> Line 1",
            "> Line 2 with *italic* and ~~old~~ and [docs](https://example.com/docs?a=1&b=2)",
            "```ts",
            "const x = a < b && c > d;",
            "```",
        ].join("\n");
        const html = markdownToTelegramHtml(md);
        assert.match(html, /<b>Deploy <b>Status<\/b><\/b>/u);
        assert.ok(html.includes("@alice_dev"), "snake_case handles must never italicize");
        assert.ok(html.includes("<code>foo_bar</code>"));
        assert.ok(html.includes("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert.ok(html.includes("<blockquote>Line 1\nLine 2 with <i>italic</i> and <s>old</s>"));
        assert.ok(html.includes('<a href="https://example.com/docs?a=1&amp;b=2">docs</a>'));
        assert.ok(
            html.includes(
                '<pre><code class="language-ts">const x = a &lt; b &amp;&amp; c &gt; d;</code></pre>',
            ),
        );

        const calls: Array<{ method: string; body: Record<string, unknown> }> = [];
        let failFirstSend = true;
        const client = new TelegramClient({
            apiOrigin: "https://api.telegram.test",
            botToken: "123:secret",
            botHandle: "plurnkbot",
            publicOrigin: "https://bot.example.com",
            fetchImpl: async (input, init) => {
                const url = String(input);
                const method = url.slice(url.lastIndexOf("/") + 1);
                const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
                calls.push({ method, body });
                if (method === "sendMessage" && failFirstSend) {
                    failFirstSend = false;
                    return new Response(
                        JSON.stringify({
                            ok: false,
                            description: "Bad Request: can't parse entities: Can't find end of entity",
                        }),
                        { status: 400, headers: { "Content-Type": "application/json" } },
                    );
                }
                return new Response(JSON.stringify({ ok: true, result: { message_id: 901 } }), {
                    status: 200,
                    headers: { "Content-Type": "application/json" },
                });
            },
        });

        const msgId = await client.sendMessage("1001", "**Hello** world", { format: "markdown" });
        assert.equal(msgId, "901");
        assert.equal(calls.length, 2);
        assert.equal(calls[0].body.parse_mode, "HTML");
        assert.equal(calls[1].body.parse_mode, undefined);
    });

    it("{§plurnkbot-chat-bridge} maps Forum Topics to #topic-<T> sessions, ignores implicit topic-root replies, registers commands, and respects local-only Review-in-Web omission", async (t) => {
        const telegram = new InteractiveMockTelegram();
        telegram.roles.set("-100555:1001", "admin");
        const acpBridge = new RecordingBridge();

        const config = readConfig({
            ...process.env,
            PLURNKBOT_HOST: "127.0.0.1",
            PLURNKBOT_PORT: "0",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_BOT_HANDLE: "plurnkbot",
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_TRANSPORT: "webhook",
            PLURNKBOT_PUBLIC_ORIGIN: "https://bot.example.com",
            PLURNKBOT_TYPING_INITIAL_DELAY_MS: "0",
            PLURNKBOT_WAKE_DEBOUNCE_MS: "0",
            PLURNK_PUBLIC_URL: "",
        });

        const app = new Plurnkbot({ config, telegram, acpBridge });
        const summary = await app.start();
        t.after(() => app.stop());

        assert.equal(telegram.commands.length, 2);
        assert.deepEqual(telegram.commands[0].commands, DEFAULT_PRIVATE_BOT_COMMANDS);
        assert.deepEqual(telegram.commands[1].commands, DEFAULT_GROUP_BOT_COMMANDS);
        assert.deepEqual(
            resolveGroupBotCommands({ discoverRemoteWorkspaces: false }).map((c) => c.command),
            ["status", "help"],
        );

        const postUpdate = async (payload: unknown): Promise<void> => {
            const res = await fetch(`${summary.httpUrl}${TELEGRAM_WEBHOOK_PATH}`, {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    "X-Telegram-Bot-Api-Secret-Token": telegram.webhookSecret,
                },
                body: JSON.stringify(payload),
            });
            assert.equal(res.status, 200);
        };

        await postUpdate({
            update_id: 1,
            my_chat_member: {
                chat: { id: -100555, type: "supergroup", title: "Dev Forum" },
                from: { id: 1001, is_bot: false, first_name: "Alice", username: "alice" },
                new_chat_member: {
                    status: "member",
                    user: { id: 999, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" },
                },
            },
        });
        await app.chatBridge.drain();

        // Untagged message inside topic 42 with implicit topic-root reply authored by bot must NOT wake
        await postUpdate({
            update_id: 2,
            message: {
                message_id: 10,
                message_thread_id: 42,
                is_topic_message: true,
                date: 1_700_000_000,
                from: { id: 2002, is_bot: false, first_name: "Bob", username: "bob" },
                chat: { id: -100555, type: "supergroup", title: "Dev Forum" },
                text: "Deploying candidate build now",
                reply_to_message: {
                    message_id: 42,
                    from: { id: 999, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" },
                    forum_topic_created: { name: "Release 2.0" },
                },
            },
        });
        await app.chatBridge.drain();
        assert.equal(acpBridge.prompts.length, 0);

        // Tagged message in topic 42 wakes #topic-42 with topic title + typing (no automatic 👀 spam)
        await postUpdate({
            update_id: 3,
            message: {
                message_id: 11,
                message_thread_id: 42,
                is_topic_message: true,
                date: 1_700_000_005,
                from: { id: 2002, is_bot: false, first_name: "Bob", username: "bob" },
                chat: { id: -100555, type: "supergroup", title: "Dev Forum" },
                text: "@plurnkbot summarize this topic",
                entities: [{ type: "mention", offset: 0, length: 10 }],
            },
        });
        await app.chatBridge.drain();

        assert.equal(acpBridge.prompts.length, 1);
        assert.equal(acpBridge.prompts[0].sessionName, sessionNameForThread("42"));
        assert.equal(acpBridge.prompts[0].systemPrompt, "Forum topic: Release 2.0");
        assert.equal(acpBridge.prompts[0].text, "summarize this topic");
        assert.ok(
            acpBridge.sessionTitles.some(
                (t) => t.sessionName === "topic-42" && t.title === "Release 2.0",
            ),
            "forum topic title must sync via session/set_title",
        );
        assert.equal(telegram.actions[0].options?.threadId, 42);
        assert.equal(telegram.reactions.length, 0);

        // Reply routes back to topic 42 in markdown format
        await app.chatBridge.deliverAcpReply({
            ownerId: "1001",
            workspaceId: "plurnkbot_dev_forum",
            sessionName: "topic-42",
            text: "Release 2.0 is **green**.",
            op: "done",
            replyToMessageId: "11",
        });
        const replyMsg = telegram.sent.at(-1)!;
        assert.equal(replyMsg.options?.threadId, 42);
        assert.equal(replyMsg.options?.format, "markdown");

        // Local-only setup (PLURNK_PUBLIC_URL empty) omits "Review in Web" button on proposal cards
        // and posts zero approval clutter into the group room when DM delivery succeeds!
        const sentBeforeProp = telegram.sent.length;
        const ac = new AbortController();
        await app.chatBridge.deliverProposal({
            requestId: "local-prop-1",
            ownerId: "1001",
            workspaceId: "plurnkbot_dev_forum",
            sessionName: "topic-42",
            title: "Run tests",
            description: "npm test",
            op: "exec",
            target: null,
            logEntryId: 1,
            signal: ac.signal,
            resolve: () => true,
        });
        const dmCard = telegram.sent.find(
            (m) => m.chatId === "1001" && m.text.includes("Approval requested"),
        )!;
        assert.equal(
            dmCard.options?.inlineKeyboard?.length,
            1,
            "local-only DM card omits Review in Web row",
        );
        assert.equal(
            telegram.sent.slice(sentBeforeProp).filter((m) => m.chatId === "-100555").length,
            0,
            "group room must stay uncluttered when owner DM card delivers cleanly",
        );
        assert.equal(GROUP_SESSION_NAME, "chat");
    });

    it("{§plurnkbot-chat-bridge} races session/requestPermission inline via PlurnkAcpBridge, gates callbacks to owner DM, and collapses on web abort", async (t) => {
        let agentConn: AgentConnection | null = null;
        const activeSseResponses = new Set<ServerResponse>();
        const recordedPromptMeta: Array<Record<string, unknown>> = [];
        const acpServer = new AcpServer({
            createAgent: () =>
                createAcpAgent()
                    .onConnect((conn) => {
                        agentConn = conn;
                    })
                    .onRequest(methods.agent.initialize, () => ({
                        protocolVersion: PROTOCOL_VERSION,
                        info: { name: "mock-plurnk", version: "1.0.0" },
                        capabilities: {},
                    }))
                    .onRequest(methods.agent.session.list, () => ({
                        sessions: [],
                        _meta: { plurnk: { workspaces: [{ id: 1, name: "telegram-100777" }] } },
                    }))
                    .onRequest(methods.agent.session.new, ({ params }) => {
                        const p = (
                            params._meta as {
                                plurnk?: { workspaceName?: string; sessionName?: string };
                            }
                        )?.plurnk;
                        const wsName = p?.workspaceName ?? "telegram-100777";
                        const sessName = p?.sessionName ?? "chat";
                        return {
                            sessionId: `1#${sessName}`,
                            _meta: {
                                plurnk: {
                                    sessionId: 7,
                                    workspace: { id: 1, name: wsName },
                                    session: { id: 7, name: sessName },
                                },
                            },
                        };
                    })
                    .onRequest(methods.agent.session.prompt, ({ params }) => {
                        const plurnkMeta = (params._meta as { plurnk?: Record<string, unknown> } | undefined)
                            ?.plurnk;
                        recordedPromptMeta.push(plurnkMeta ?? {});
                        return {
                            stopReason: "end_turn",
                            messageId: "m-1",
                            _meta: { plurnk: { loopId: 99 } },
                        };
                    })
                    .onRequest(
                        "_plurnk/action",
                        (raw) => raw as Record<string, unknown>,
                        async ({ params }) => {
                            if (params.kind === "stream.append") {
                                const p = (params.params ?? {}) as {
                                    target?: string;
                                    content?: string;
                                };
                                return {
                                    entryId: 1,
                                    target: p.target ?? "telegram:///chat.jsonl",
                                    channel: "",
                                    mimetype: "application/jsonl",
                                    state: "passive",
                                    firstLine: 1,
                                    lines: 1,
                                    retainedBytes: Buffer.byteLength(p.content ?? "", "utf8"),
                                    created: true,
                                };
                            }
                            return { results: [{ status: 200 }] };
                        },
                    ),
        });
        const acpHandler = createNodeHttpHandler(acpServer);
        const mockDaemon = createServer((req: IncomingMessage, res: ServerResponse) => {
            if (req.url?.startsWith("/acp")) {
                void acpHandler(req, res);
                return;
            }
            if (req.url?.startsWith("/notifications")) {
                activeSseResponses.add(res);
                res.once("close", () => activeSseResponses.delete(res));
                res.writeHead(200, {
                    "Content-Type": "text/event-stream; charset=utf-8",
                    "Cache-Control": "no-store",
                });
                res.write(": connected\n\n");
                return;
            }
            res.writeHead(200).end("ok");
        });
        await new Promise<void>((resolve) => mockDaemon.listen(0, "127.0.0.1", () => resolve()));
        const daemonPort = (mockDaemon.address() as AddressInfo).port;
        t.after(async () => {
            for (const sseRes of activeSseResponses) sseRes.destroy();
            activeSseResponses.clear();
            await acpServer.close();
            await new Promise<void>((resolve) => {
                mockDaemon.close(() => resolve());
                mockDaemon.closeAllConnections();
            });
        });

        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "telegram-100777",
            label: "Approval Group",
            kind: "group",
            engine: TELEGRAM_ENGINE,
            roomId: "-100777",
            active: true,
        });

        const telegram = new InteractiveMockTelegram();
        telegram.roles.set("-100777:1001", "admin");
        const adapter = new TelegramAdapter({ telegram, botHandle: "plurnkbot" });
        const backend = new SingleServiceBackend({
            plurnkUrl: `http://127.0.0.1:${daemonPort}`,
            ownerIds: ["1001"],
            publicUrl: "https://plurnk.example.com",
        });

        let bridgeRef: ChatBridge | null = null;
        const acpBridge = new PlurnkAcpBridge({
            onReply: async (reply) => {
                await bridgeRef?.deliverAcpReply(reply);
            },
            onProposal: async (proposal) => {
                await bridgeRef?.deliverProposal(proposal);
            },
            onLoopState: (event) => {
                bridgeRef?.handleLoopState(event);
            },
            onWorkspaceDeleted: async (event) => {
                await bridgeRef?.handleWorkspaceDeleted(event);
            },
        });
        t.after(() => acpBridge.stopAll());

        const bridgeErrors: Array<{ stage: string; error: unknown }> = [];
        const bridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend,
            adapter,
            acpBridge,
            onError: (stage, error) => bridgeErrors.push({ stage, error }),
        });
        bridgeRef = bridge;

        const waitFor = async (predicate: () => boolean, label: string): Promise<void> => {
            const deadline = Date.now() + 5000;
            while (!predicate()) {
                if (Date.now() > deadline) {
                    throw new Error(
                        `Timed out waiting for: ${label} | sent=${JSON.stringify(telegram.sent.map((m) => ({ chatId: m.chatId, text: m.text.slice(0, 80) })))} | errors=${JSON.stringify(bridgeErrors.map((e) => ({ stage: e.stage, msg: String(e.error) })))}`,
                    );
                }
                await new Promise((r) => setTimeout(r, 15));
            }
        };

        await bridge.processEvent({
            kind: "room_message",
            room: { engine: TELEGRAM_ENGINE, roomId: "-100777", title: "Approval Group" },
            sender: {
                engine: TELEGRAM_ENGINE,
                userId: "1001",
                username: "alice",
                displayName: "Alice",
                isBot: false,
            },
            messageId: "50",
            threadId: "42",
            topicTitle: "Production",
            replyToMessageId: null,
            dateSec: 1_700_000_000,
            rawText: "@plurnkbot run migration",
            isMention: true,
            isReplyToBot: false,
            isCommand: false,
            promptText: "run migration",
        });

        assert.equal(recordedPromptMeta.at(-1)?.proposalPolicy, "review");
        const conn = agentConn as AgentConnection | null;
        assert.ok(conn !== null);

        // 1. Daemon requests permission -> sends Approve / Reject / Review in Web card ONLY to owner DM,
        //    leaving the group room uncluttered when DM delivery succeeds.
        const sentBeforePerm = telegram.sent.length;
        const permPromise = conn.client.request(methods.client.session.requestPermission, {
            sessionId: "1#topic-42",
            title: "Run git push",
            description: "Push release tag v1.2.3",
            subject: {
                type: "tool_call",
                toolCall: { toolCallId: "prop-1", title: "Run git push" },
            },
            options: [
                { optionId: "allow", name: "Allow", kind: "allow_once" },
                { optionId: "reject", name: "Reject", kind: "reject_once" },
            ],
            _meta: { plurnk: { proposal: { op: "exec", loopId: 99, logEntryId: 7 } } },
        });

        await waitFor(
            () => telegram.sent.some((m) => m.chatId === "1001" && m.text.includes("Approval requested")),
            "DM proposal card",
        );
        const card = telegram.sent.find(
            (m) => m.chatId === "1001" && m.text.includes("Approval requested"),
        )!;
        assert.equal(
            telegram.sent.slice(sentBeforePerm).filter((m) => m.chatId === "-100777").length,
            0,
            "group room must receive zero approval status messages when owner DM succeeds",
        );
        assert.match(card.text, /Approval Group/u);
        assert.equal(card.options?.threadId, undefined);
        const approveBtn = card.options!.inlineKeyboard![0][0];
        const webBtn = card.options!.inlineKeyboard![1][0];
        assert.ok("callbackData" in approveBtn && approveBtn.callbackData.startsWith("prop:a:"));
        assert.ok("url" in webBtn && webBtn.url === "https://plurnk.example.com/~/telegram-100777#topic-42");

        // Non-owner tap is refused with showAlert: true
        await bridge.processEvent({
            kind: "interaction",
            engine: TELEGRAM_ENGINE,
            interactionId: "cb-stranger",
            actor: {
                engine: TELEGRAM_ENGINE,
                userId: "2002",
                username: "bob",
                displayName: "Bob",
                isBot: false,
            },
            roomId: "-100777",
            isDirectMessage: false,
            messageId: card.messageId,
            threadId: "42",
            data: approveBtn.callbackData,
        });
        assert.equal(telegram.answers.at(-1)?.options?.showAlert, true);

        // Even owner callback claiming a non-DM roomId is refused
        await bridge.processEvent({
            kind: "interaction",
            engine: TELEGRAM_ENGINE,
            interactionId: "cb-wrong-chat",
            actor: {
                engine: TELEGRAM_ENGINE,
                userId: "1001",
                username: "alice",
                displayName: "Alice",
                isBot: false,
            },
            roomId: "-100777",
            isDirectMessage: false,
            messageId: card.messageId,
            threadId: "42",
            data: approveBtn.callbackData,
        });
        assert.equal(telegram.answers.at(-1)?.options?.showAlert, true);

        // Owner tap from private DM approves and collapses DM card without posting to group
        await bridge.processEvent({
            kind: "interaction",
            engine: TELEGRAM_ENGINE,
            interactionId: "cb-owner",
            actor: {
                engine: TELEGRAM_ENGINE,
                userId: "1001",
                username: "alice",
                displayName: "Alice",
                isBot: false,
            },
            roomId: "1001",
            isDirectMessage: true,
            messageId: card.messageId,
            threadId: null,
            data: approveBtn.callbackData,
        });
        const permOutcome = await permPromise;
        assert.deepEqual(permOutcome, {
            outcome: { outcome: "selected", optionId: "allow" },
        });
        assert.ok(
            telegram.edits.some((e) => e.chatId === "1001" && /Approved/u.test(e.text)),
            "DM card must collapse to Approved",
        );
        assert.equal(
            telegram.edits.filter((e) => e.chatId === "-100777").length,
            0,
            "group room must receive zero approval edits",
        );

        // 2. Second proposal aborted by daemon -> DM card collapses cleanly
        const ac = new AbortController();
        const secondPerm = conn.client
            .request(
                methods.client.session.requestPermission,
                {
                    sessionId: "1#topic-42",
                    title: "Delete temp file",
                    description: "rm tmp.txt",
                    subject: {
                        type: "tool_call",
                        toolCall: { toolCallId: "prop-2", title: "Delete temp file" },
                    },
                    options: [
                        { optionId: "allow", name: "Allow", kind: "allow_once" },
                        { optionId: "reject", name: "Reject", kind: "reject_once" },
                    ],
                },
                { cancellationSignal: ac.signal, stopWaitingOnCancel: true },
            )
            .catch(() => "aborted");

        await waitFor(
            () => telegram.sent.some((m) => m.chatId === "1001" && m.text.includes("Delete temp file")),
            "second DM proposal card",
        );
        ac.abort();
        await secondPerm;
        await waitFor(
            () =>
                telegram.edits.some(
                    (e) => e.chatId === "1001" && e.text.includes("Resolved elsewhere or expired"),
                ),
            "aborted DM card collapse",
        );

        // 3. When owner DM initiation fails (e.g., Telegram 403 before /start), fail closed with button-free hint in group
        const origSend = telegram.sendMessage.bind(telegram);
        telegram.sendMessage = async (chatId, text, options) => {
            if (chatId === "1001") {
                throw new Error("403 Forbidden: bot can't initiate conversation with a user");
            }
            return origSend(chatId, text, options);
        };
        const ac3 = new AbortController();
        const thirdPerm = conn.client
            .request(
                methods.client.session.requestPermission,
                {
                    sessionId: "1#topic-42",
                    title: "Secret command",
                    description: "cat /etc/shadow",
                    subject: {
                        type: "tool_call",
                        toolCall: { toolCallId: "prop-3", title: "Secret command" },
                    },
                    options: [
                        { optionId: "allow", name: "Allow", kind: "allow_once" },
                        { optionId: "reject", name: "Reject", kind: "reject_once" },
                    ],
                },
                { cancellationSignal: ac3.signal, stopWaitingOnCancel: true },
            )
            .catch(() => "aborted");

        await waitFor(
            () => telegram.sent.some((m) => m.chatId === "-100777" && m.text.includes("open a private DM")),
            "button-free DM-required fallback notice in group",
        );
        const fallbackMsg = telegram.sent.find(
            (m) => m.chatId === "-100777" && m.text.includes("open a private DM"),
        )!;
        assert.ok(!fallbackMsg.text.includes("Secret command"));
        assert.ok(!fallbackMsg.text.includes("/etc/shadow"));
        const fallbackButtons = fallbackMsg.options?.inlineKeyboard?.flat() ?? [];
        assert.ok(
            fallbackButtons.every((b) => "url" in b),
            "fallback notice in group must never include Approve/Reject callback buttons",
        );
        assert.ok(bridgeErrors.some((e) => e.stage === "proposal-dm-delivery"));
        ac3.abort();
        await thirdPerm;
    });

    it("{§plurnkbot-chat-bridge} hydrates Watch snapshot, delivers session/replied directly or via entry.read when continued, handles workspace/renamed, and deduplicates replays", async (t) => {
        const logReadRequests: Array<Record<string, unknown>> = [];
        const promptPayloads: Array<readonly Record<string, unknown>[]> = [];
        const activeSseResponses = new Set<ServerResponse>();
        let resolveSseReady!: (entry: { readonly res: ServerResponse; readonly url: string }) => void;
        const sseReady = new Promise<{ readonly res: ServerResponse; readonly url: string }>(
            (resolve) => {
                resolveSseReady = resolve;
            },
        );

        const acpServer = new AcpServer({
            createAgent: () =>
                createAcpAgent()
                    .onRequest(methods.agent.initialize, () => ({
                        protocolVersion: PROTOCOL_VERSION,
                        info: { name: "mock-plurnk", version: "1.0.0" },
                        capabilities: {},
                    }))
                    .onRequest(methods.agent.session.list, () => ({
                        sessions: [],
                        _meta: { plurnk: { workspaces: [] } },
                    }))
                    .onRequest(methods.agent.session.new, ({ params }) => {
                        const p = (
                            params._meta as {
                                plurnk?: { workspaceName?: string; sessionName?: string };
                            }
                        )?.plurnk;
                        const wsName = p?.workspaceName ?? "alpha";
                        const sessName = p?.sessionName ?? "chat";
                        return {
                            sessionId: `1#${sessName}`,
                            _meta: {
                                plurnk: {
                                    sessionId: 7,
                                    workspace: { id: 1, name: wsName },
                                    session: { id: 7, name: sessName },
                                },
                            },
                        };
                    })
                    .onRequest(methods.agent.session.prompt, ({ params }) => {
                        promptPayloads.push(
                            params.prompt as unknown as readonly Record<string, unknown>[],
                        );
                        return {
                            stopReason: "end_turn",
                            messageId: "m-watch-1",
                            _meta: { plurnk: { loopId: 44 } },
                        };
                    })
                    .onRequest(
                        "_plurnk/action",
                        (raw) => raw as Record<string, unknown>,
                        async ({ params }) => {
                            if (params.kind === "stream.append") {
                                const p = (params.params ?? {}) as {
                                    target?: string;
                                    content?: string;
                                };
                                return {
                                    entryId: 1,
                                    target: p.target ?? "telegram:///chat.jsonl",
                                    channel: "",
                                    mimetype: "application/jsonl",
                                    state: "passive",
                                    firstLine: 1,
                                    lines: 1,
                                    retainedBytes: Buffer.byteLength(p.content ?? "", "utf8"),
                                    created: true,
                                };
                            }
                            if (params.kind === "entry.read") {
                                logReadRequests.push(params);
                                const content =
                                    "First line of report\nSecond line with **bold** detail";
                                const len = Array.from(content).length;
                                return {
                                    status: 200,
                                    entry: {
                                        entryId: 202,
                                        target: "log:///2/1/3/done",
                                        channels: {
                                            "": {
                                                content,
                                                contentOffset: 0,
                                                contentLength: len,
                                                mimetype: "text/markdown",
                                                weight: len,
                                                state: "static",
                                            },
                                        },
                                    },
                                };
                            }
                            return { results: [{ status: 200 }] };
                        },
                    ),
        });
        const acpHandler = createNodeHttpHandler(acpServer);
        const mockDaemon = createServer((req: IncomingMessage, res: ServerResponse) => {
            if (req.url?.startsWith("/acp")) {
                void acpHandler(req, res);
                return;
            }
            if (req.url?.startsWith("/notifications")) {
                activeSseResponses.add(res);
                res.once("close", () => activeSseResponses.delete(res));
                res.writeHead(200, {
                    "Content-Type": "text/event-stream; charset=utf-8",
                    "Cache-Control": "no-store",
                });
                res.write(": connected\n\n");
                resolveSseReady({ res, url: req.url });
                return;
            }
            res.writeHead(200).end("ok");
        });
        await new Promise<void>((resolve) => mockDaemon.listen(0, "127.0.0.1", () => resolve()));
        const daemonPort = (mockDaemon.address() as AddressInfo).port;
        t.after(async () => {
            for (const sseRes of activeSseResponses) sseRes.destroy();
            activeSseResponses.clear();
            await acpServer.close();
            await new Promise<void>((resolve) => {
                mockDaemon.close(() => resolve());
                mockDaemon.closeAllConnections();
            });
        });

        const replies: Array<{
            workspaceId: string;
            sessionName: string;
            text: string;
            op: string;
            replyToMessageId?: string;
        }> = [];
        const loopStates: Array<{ workspaceId: string; sessionName: string; state: string }> = [];

        const acpBridge = new PlurnkAcpBridge({
            onReply: (reply) => {
                replies.push({
                    workspaceId: reply.workspaceId,
                    sessionName: reply.sessionName,
                    text: reply.text,
                    op: reply.op,
                    ...(reply.replyToMessageId !== undefined
                        ? { replyToMessageId: reply.replyToMessageId }
                        : {}),
                });
            },
            onLoopState: (event) => {
                loopStates.push({
                    workspaceId: event.workspaceId,
                    sessionName: event.sessionName,
                    state: event.state,
                });
            },
        });
        t.after(() => acpBridge.stopAll());

        const waitFor = async (predicate: () => boolean, label: string): Promise<void> => {
            const deadline = Date.now() + 5000;
            while (!predicate()) {
                if (Date.now() > deadline) {
                    throw new Error(`Timed out waiting for: ${label}`);
                }
                await new Promise((r) => setTimeout(r, 15));
            }
        };

        await acpBridge.promptSession({
            ownerId: "1001",
            origin: `http://127.0.0.1:${daemonPort}`,
            workspaceId: "alpha",
            sessionName: "chat",
            actor: { id: "1001", handle: "alice", name: "Alice" },
            text: "Status?",
            messageId: "77",
        });

        const { res: sse, url: sseUrl } = await sseReady;
        assert.ok(!sseUrl.includes("log%2Fentry"));

        // 1. Watch snapshot hydrates workspace 2 + session 8 without delivering historical replies
        const snapshotFrame = JSON.stringify({
            id: 0,
            event: "notifications/snapshot",
            timestamp: Date.now(),
            workspaceId: null,
            sessionId: null,
            data: {
                reason: "initial",
                epoch: "ep-1",
                latestId: 10,
                workspaces: [
                    { id: 1, name: "alpha", projectRoot: null, projectLabel: null },
                    { id: 2, name: "beta", projectRoot: "/srv/beta", projectLabel: "beta" },
                ],
                sessions: [
                    {
                        workspaceId: 2,
                        id: 8,
                        name: "dm",
                        parentSessionId: null,
                        parentName: null,
                        parentOrigin: null,
                        kind: "root",
                        lifecycle: "idle",
                        gates: 0,
                        reply: {
                            id: 100,
                            coordinate: "1/1/1",
                            completion: 200,
                            at: Date.now() - 60_000,
                            excerpt: "Historical reply that must not be re-sent",
                            continued: false,
                        },
                    },
                ],
                proposals: [],
                interactions: [],
                omitted: 0,
            },
        });
        sse.write(`id: ep-1:10\nevent: notifications/snapshot\ndata: ${snapshotFrame}\n\n`);

        // 2. loop/started with numeric sessionId drives typing state on snapshot-hydrated session
        sse.write(
            `id: ep-1:11\nevent: loop/started\ndata: ${JSON.stringify({
                id: 11,
                event: "loop/started",
                timestamp: Date.now(),
                workspaceId: 2,
                sessionId: 8,
                data: { sessionId: 8, loopId: 50, loopSeq: 1 },
            })}\n\n`,
        );

        // 3. Short single-line session/replied (continued: false) delivers directly with zero entry.read RPC
        sse.write(
            `id: ep-1:12\nevent: session/replied\ndata: ${JSON.stringify({
                id: 12,
                event: "session/replied",
                timestamp: Date.now(),
                workspaceId: 2,
                sessionId: 8,
                data: {
                    sessionId: 8,
                    workspaceName: "beta",
                    sessionName: "dm",
                    loopId: 50,
                    loopSeq: 1,
                    op: "done",
                    uri: "log:///1/1/1/done",
                    reply: {
                        id: 201,
                        coordinate: "1/1/1",
                        completion: 200,
                        at: Date.now(),
                        excerpt: "Short reply direct from Watch plane.",
                        continued: false,
                    },
                },
            })}\n\n`,
        );

        await waitFor(() => replies.length === 1, "direct session/replied delivery");
        assert.equal(logReadRequests.length, 0);
        assert.deepEqual(replies[0], {
            workspaceId: "beta",
            sessionName: "dm",
            text: "Short reply direct from Watch plane.",
            op: "done",
        });
        assert.deepEqual(loopStates, [{ workspaceId: "beta", sessionName: "dm", state: "started" }]);

        // 3b. loop/parked pauses typing cleanly via projectSessionStatus (no perpetual typing while parked!)
        sse.write(
            `id: ep-1:12b\nevent: loop/parked\ndata: ${JSON.stringify({
                id: 120,
                event: "loop/parked",
                timestamp: Date.now(),
                workspaceId: 2,
                sessionId: 8,
                data: { sessionId: 8, loopId: 50, loopSeq: 1, status: 202 },
            })}\n\n`,
        );
        await waitFor(
            () => loopStates.some((e) => e.workspaceId === "beta" && e.state === "terminated"),
            "loop/parked pauses typing",
        );

        // 4. workspace/renamed re-keys cached workspace cleanly
        sse.write(
            `id: ep-1:13\nevent: workspace/renamed\ndata: ${JSON.stringify({
                id: 13,
                event: "workspace/renamed",
                timestamp: Date.now(),
                workspaceId: 1,
                sessionId: null,
                data: { id: 1, name: "alpha-renamed" },
            })}\n\n`,
        );

        // 5. Multi-line session/replied (continued: true) resolves full body via entry.read(uri) and preserves originMessageId
        const longRepliedEnvelope = JSON.stringify({
            id: 14,
            event: "session/replied",
            timestamp: Date.now(),
            workspaceId: 1,
            sessionId: 7,
            data: {
                sessionId: 7,
                workspaceName: "alpha-renamed",
                sessionName: "chat",
                loopId: 44,
                loopSeq: 2,
                op: "done",
                uri: "log:///2/1/3/done",
                originMessageId: "77",
                repliedToMessageIds: ["77"],
                reply: {
                    id: 202,
                    coordinate: "2/1/3",
                    completion: 200,
                    at: Date.now(),
                    excerpt: "First line of report",
                    continued: true,
                },
            },
        });
        sse.write(`id: ep-1:14\nevent: session/replied\ndata: ${longRepliedEnvelope}\n\n`);
        // Replay duplicate reply id 202 -> must be deduplicated!
        sse.write(`id: ep-1:14\nevent: session/replied\ndata: ${longRepliedEnvelope}\n\n`);
        sse.write(
            `id: ep-1:15\nevent: loop/terminated\ndata: ${JSON.stringify({
                id: 15,
                event: "loop/terminated",
                timestamp: Date.now(),
                workspaceId: 1,
                sessionId: 7,
                data: {
                    sessionId: 7,
                    loopId: 44,
                    loopSeq: 2,
                    result: { status: 200 },
                    hitMaxTurns: false,
                    turnIds: [1],
                    attributions: [],
                    terminatedAt: Date.now(),
                    usage: {
                        accounting: {
                            requests: [],
                            usage: null,
                            knownUsage: null,
                            costUsd: null,
                            knownCostUsd: null,
                        },
                        curationWeight: null,
                        curationBudget: null,
                        contextTokens: null,
                        contextCapacity: null,
                        meta: {},
                    },
                },
            })}\n\n`,
        );

        await waitFor(
            () => loopStates.some((e) => e.workspaceId === "alpha-renamed" && e.state === "terminated"),
            "loop/terminated after continued session/replied",
        );
        assert.equal(replies.length, 2, "duplicate replay of reply id 202 must be ignored");
        assert.equal(logReadRequests.length, 1);
        assert.deepEqual(logReadRequests[0], {
            kind: "entry.read",
            workspaceId: 1,
            workspace: "alpha-renamed",
            session: "chat",
            params: {
                target: "log:///2/1/3/done",
            },
        });
        assert.deepEqual(replies[1], {
            workspaceId: "alpha-renamed",
            sessionName: "chat",
            text: "First line of report\nSecond line with **bold** detail",
            op: "done",
            replyToMessageId: "77",
        });
        assert.deepEqual(loopStates.at(-1), {
            workspaceId: "alpha-renamed",
            sessionName: "chat",
            state: "terminated",
        });

        // 6. Multimodal ACP session/prompt wire encoding: image (with uri), audio (with & without uri), PDF blob resource, and UTF-8 text resource
        const pngBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47]);
        const oggBytes = new Uint8Array([0x4f, 0x67, 0x67, 0x53]);
        const wavBytes = new Uint8Array([0x52, 0x49, 0x46, 0x46]);
        const pdfBytes = new Uint8Array([0x25, 0x50, 0x44, 0x46]);
        const mdBytes = new TextEncoder().encode("# Notes\n");
        await acpBridge.promptSession({
            ownerId: "1001",
            origin: `http://127.0.0.1:${daemonPort}`,
            workspaceId: "alpha-renamed",
            sessionName: "chat",
            actor: { id: "1001", handle: "alice", name: "Alice" },
            text: "Inspect these",
            attachments: [
                {
                    kind: "image",
                    name: "photo.png",
                    mimeType: "image/png",
                    bytes: pngBytes,
                    uri: "chat://media/10/photo.png",
                },
                {
                    kind: "audio",
                    name: "voice.ogg",
                    mimeType: "audio/ogg",
                    bytes: oggBytes,
                    uri: "chat://media/11/voice.ogg",
                },
                {
                    kind: "audio",
                    name: "raw.wav",
                    mimeType: "audio/wav",
                    bytes: wavBytes,
                },
                {
                    kind: "resource",
                    name: "brief.pdf",
                    mimeType: "application/pdf",
                    bytes: pdfBytes,
                    uri: "chat://media/12/brief.pdf",
                },
                {
                    kind: "resource",
                    name: "notes.md",
                    mimeType: "text/markdown",
                    bytes: mdBytes,
                    uri: "chat://media/13/notes.md",
                },
            ],
            messageId: "msg-media-1",
        });
        const mediaPrompt = promptPayloads.at(-1);
        assert.ok(mediaPrompt !== undefined);
        assert.equal(mediaPrompt.length, 6);
        assert.deepEqual(mediaPrompt[0], { type: "text", text: "Inspect these" });
        assert.deepEqual(mediaPrompt[1], {
            type: "image",
            data: Buffer.from(pngBytes).toString("base64"),
            mimeType: "image/png",
            uri: "chat://media/10/photo.png",
            _meta: { plurnk: { name: "photo.png", uri: "chat://media/10/photo.png" } },
        });
        assert.deepEqual(mediaPrompt[2], {
            type: "audio",
            data: Buffer.from(oggBytes).toString("base64"),
            mimeType: "audio/ogg",
            _meta: { plurnk: { name: "voice.ogg", uri: "chat://media/11/voice.ogg" } },
        });
        assert.deepEqual(mediaPrompt[3], {
            type: "audio",
            data: Buffer.from(wavBytes).toString("base64"),
            mimeType: "audio/wav",
            _meta: { plurnk: { name: "raw.wav" } },
        });
        assert.deepEqual(mediaPrompt[4], {
            type: "resource",
            resource: {
                uri: "chat://media/12/brief.pdf",
                mimeType: "application/pdf",
                blob: Buffer.from(pdfBytes).toString("base64"),
            },
        });
        assert.deepEqual(mediaPrompt[5], {
            type: "resource",
            resource: {
                uri: "chat://media/13/notes.md",
                mimeType: "text/markdown",
                text: "# Notes\n",
            },
        });
    });

    it("{§plurnkbot-chat-bridge} delivers ACP session/update speech with 1:1 reply threading, deduplicates Watch session/replied, and handles owner-DM elicitation/create (form + url) and /storage", async (t) => {
        let agentConn: AgentConnection | null = null;
        const activeSseResponses = new Set<ServerResponse>();
        const recordedPromptMeta: Array<Record<string, unknown>> = [];
        const storageActionCalls: Array<Record<string, unknown>> = [];
        let logReadCount = 0;

        const acpServer = new AcpServer({
            createAgent: () =>
                createAcpAgent()
                    .onConnect((conn) => {
                        agentConn = conn;
                    })
                    .onRequest(methods.agent.initialize, () => ({
                        protocolVersion: PROTOCOL_VERSION,
                        info: { name: "mock-plurnk", version: "1.0.0" },
                        capabilities: {},
                    }))
                    .onRequest(methods.agent.session.list, () => ({
                        sessions: [],
                        _meta: {
                            plurnk: {
                                workspaces: [
                                    { id: 1, name: "telegram-100888" },
                                    { id: 2, name: "plurnkbot" },
                                ],
                            },
                        },
                    }))
                    .onRequest(methods.agent.session.new, ({ params }) => {
                        const p = (
                            params._meta as {
                                plurnk?: { workspaceName?: string; sessionName?: string };
                            }
                        )?.plurnk;
                        const wsName = p?.workspaceName ?? "plurnkbot";
                        const sessName = p?.sessionName ?? "dm";
                        const wsId = wsName === "telegram-100888" ? 1 : 2;
                        return {
                            sessionId: `${wsId}#${sessName}`,
                            _meta: {
                                plurnk: {
                                    sessionId: wsId === 1 ? 11 : 22,
                                    workspace: { id: wsId, name: wsName },
                                    session: { id: wsId === 1 ? 11 : 22, name: sessName },
                                },
                            },
                        };
                    })
                    .onRequest(methods.agent.session.prompt, ({ params }) => {
                        const plurnkMeta =
                            (params._meta as { plurnk?: Record<string, unknown> } | undefined)
                                ?.plurnk ?? {};
                        recordedPromptMeta.push(plurnkMeta);
                        return {
                            stopReason: "end_turn",
                            messageId: String(plurnkMeta.messageId ?? "m-1"),
                            _meta: { plurnk: { loopId: 77 } },
                        };
                    })
                    .onRequest(
                        "_plurnk/action",
                        (raw) => raw as Record<string, unknown>,
                        async ({ params }) => {
                            if (params.kind === "stream.append") {
                                const p = (params.params ?? {}) as {
                                    target?: string;
                                    content?: string;
                                };
                                return {
                                    entryId: 1,
                                    target: p.target ?? "telegram:///chat.jsonl",
                                    channel: "",
                                    mimetype: "application/jsonl",
                                    state: "passive",
                                    firstLine: 1,
                                    lines: 1,
                                    retainedBytes: Buffer.byteLength(p.content ?? "", "utf8"),
                                    created: true,
                                };
                            }
                            if (params.kind === "entry.read") {
                                logReadCount += 1;
                            }
                            if (params.kind === "workspace.list") {
                                return {
                                    workspaces: [
                                        { id: 1, name: "telegram-100888" },
                                        { id: 2, name: "plurnkbot" },
                                    ],
                                };
                            }
                            if (params.kind === "service.storage.status") {
                                storageActionCalls.push(
                                    (params.params ?? {}) as Record<string, unknown>,
                                );
                                return {
                                    state: "pressure",
                                    scope: "auto",
                                    quotaBytes: 104857600,
                                    pressureThreshold: 0.8,
                                    headroomBytes: 8_388_608,
                                    usedBytes: 85_000_000,
                                    percent: 81,
                                    reclaimableBytes: 1_048_576,
                                    breakdown: {
                                        filesBytes: 40_000_000,
                                        extendedBytes: 15_000_000,
                                        sessionsBytes: 25_000_000,
                                        otherBytes: 5_000_000,
                                    },
                                    workspaces: [],
                                    largest: [],
                                    measuredAt: "2026-12-01T00:00:00.000Z",
                                };
                            }
                            return { results: [{ status: 200 }] };
                        },
                    ),
        });
        const acpHandler = createNodeHttpHandler(acpServer);
        const acpUrls: string[] = [];
        const storageUrls: string[] = [];
        const mockDaemon = createServer((req: IncomingMessage, res: ServerResponse) => {
            if (req.url?.startsWith("/acp")) {
                acpUrls.push(req.url);
                void acpHandler(req, res);
                return;
            }
            if (req.url?.startsWith("/storage")) {
                storageUrls.push(req.url);
                res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
                res.end(
                    JSON.stringify({
                        state: "pressure",
                        scope: "auto",
                        quotaBytes: 104857600,
                        pressureThreshold: 0.8,
                        headroomBytes: 8_388_608,
                        usedBytes: 85_000_000,
                        percent: 81,
                        reclaimableBytes: 1_048_576,
                        breakdown: {
                            filesBytes: 40_000_000,
                            extendedBytes: 15_000_000,
                            sessionsBytes: 25_000_000,
                            otherBytes: 5_000_000,
                        },
                        workspaces: [],
                        largest: [],
                        measuredAt: "2026-12-01T00:00:00.000Z",
                    }),
                );
                return;
            }
            if (req.url?.startsWith("/notifications")) {
                activeSseResponses.add(res);
                res.once("close", () => activeSseResponses.delete(res));
                res.writeHead(200, {
                    "Content-Type": "text/event-stream; charset=utf-8",
                    "Cache-Control": "no-store",
                });
                res.write(": connected\n\n");
                return;
            }
            res.writeHead(200).end("ok");
        });
        await new Promise<void>((resolve) => mockDaemon.listen(0, "127.0.0.1", () => resolve()));
        const daemonPort = (mockDaemon.address() as AddressInfo).port;
        t.after(async () => {
            for (const sseRes of activeSseResponses) sseRes.destroy();
            activeSseResponses.clear();
            await acpServer.close();
            await new Promise<void>((resolve) => {
                mockDaemon.close(() => resolve());
                mockDaemon.closeAllConnections();
            });
        });

        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "telegram-100888",
            label: "Voice Group",
            kind: "group",
            engine: TELEGRAM_ENGINE,
            roomId: "-100888",
            active: true,
        });
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "plurnkbot",
            label: "Personal",
            kind: "personal",
            engine: TELEGRAM_ENGINE,
            roomId: null,
            active: true,
        });
        await store.setDmActiveWorkspace("1001", "plurnkbot");

        const telegram = new InteractiveMockTelegram();
        telegram.roles.set("-100888:1001", "admin");
        const adapter = new TelegramAdapter({ telegram, botHandle: "plurnkbot" });
        const backend = new SingleServiceBackend({
            plurnkUrl: `http://127.0.0.1:${daemonPort}`,
            ownerIds: ["1001"],
            publicUrl: "https://plurnk.example.com",
        });

        let bridgeRef: ChatBridge | null = null;
        const bridgeErrors: Array<{ stage: string; error: unknown }> = [];
        const acpBridge = new PlurnkAcpBridge({
            onReply: async (reply) => {
                await bridgeRef?.deliverAcpReply(reply);
            },
            onProposal: async (proposal) => {
                await bridgeRef?.deliverProposal(proposal);
            },
            onElicitation: async (elicitation) => {
                await bridgeRef?.deliverElicitation(elicitation);
            },
            onLoopState: (event) => {
                bridgeRef?.handleLoopState(event);
            },
            onWorkspaceDeleted: async (event) => {
                await bridgeRef?.handleWorkspaceDeleted(event);
            },
            onError: (_ownerId, stage, error) => {
                bridgeErrors.push({ stage, error });
            },
        });
        t.after(() => acpBridge.stopAll());

        const bridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend,
            adapter,
            acpBridge,
        });
        bridgeRef = bridge;

        const waitFor = async (predicate: () => boolean, label: string): Promise<void> => {
            const deadline = Date.now() + 5000;
            while (!predicate()) {
                if (Date.now() > deadline) {
                    throw new Error(
                        `Timed out waiting for: ${label} | sent=${JSON.stringify(telegram.sent.map((m) => ({ chatId: m.chatId, text: m.text.slice(0, 80) })))} | errors=${JSON.stringify(bridgeErrors.map((e) => ({ stage: e.stage, msg: String(e.error) })))}`,
                    );
                }
                await new Promise((r) => setTimeout(r, 15));
            }
        };

        const alice = {
            engine: TELEGRAM_ENGINE,
            userId: "1001",
            username: "alice",
            displayName: "Alice",
            isBot: false,
        };
        const bob = {
            engine: TELEGRAM_ENGINE,
            userId: "2002",
            username: "bob",
            displayName: "Bob",
            isBot: false,
        };
        const voiceRoom = { engine: TELEGRAM_ENGINE, roomId: "-100888", title: "Voice Group" };

        // 1. Two group messages folded into same loop -> group interactive=false; ACP session/update threads 1:1 via repliedToMessageIds!
        await bridge.processEvent({
            kind: "room_message",
            room: voiceRoom,
            sender: alice,
            messageId: "50",
            threadId: null,
            topicTitle: null,
            replyToMessageId: null,
            dateSec: 1_700_000_000,
            rawText: "@plurnkbot first question",
            isMention: true,
            isReplyToBot: false,
            isCommand: false,
            promptText: "first question",
        });
        assert.equal(recordedPromptMeta.at(-1)?.interactive, false);

        await bridge.processEvent({
            kind: "room_message",
            room: voiceRoom,
            sender: bob,
            messageId: "51",
            threadId: null,
            topicTitle: null,
            replyToMessageId: null,
            dateSec: 1_700_000_005,
            rawText: "@plurnkbot second question",
            isMention: true,
            isReplyToBot: false,
            isCommand: false,
            promptText: "second question",
        });

        const conn = agentConn as AgentConnection | null;
        assert.ok(conn !== null);

        // Proposed speech must be ignored
        conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/1/2",
                content: { type: "text", text: "proposed text should not send" },
                _meta: {
                    plurnk: { id: 501, op: "send", state: "proposed", coordinate: "1/1/2", loopId: 77 },
                },
            },
        });

        // Intermediate progress `send` targeting Alice's message #50 even though Bob's #51 came later!
        conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/2/1",
                content: { type: "text", text: "Working on Alice's request..." },
                _meta: {
                    plurnk: {
                        id: 502,
                        op: "send",
                        state: "resolved",
                        coordinate: "1/2/1",
                        loopId: 77,
                        originMessageId: "50",
                        inReplyTo: "50",
                        repliedToMessageIds: ["50"],
                    },
                },
            },
        });
        await waitFor(
            () => telegram.sent.some((m) => m.text.includes("Working on Alice's request")),
            "intermediate ACP send progress delivery",
        );
        const progressMsg = telegram.sent.find((m) => m.text.includes("Working on Alice's request"))!;
        assert.equal(progressMsg.chatId, "-100888");
        assert.equal(progressMsg.options?.replyToMessageId, "50");
        assert.ok(!telegram.sent.some((m) => m.text.includes("waiting on background stream")));
        assert.ok(!telegram.sent.some((m) => m.text.includes("proposed text should not send")));

        // Terminal `done` delivered via ACP session/update -> subsequent Watch session/replied with same id is deduplicated!
        conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/2/2",
                content: { type: "text", text: "Final answer for Alice (full inline body)." },
                _meta: {
                    plurnk: {
                        id: 503,
                        op: "done",
                        state: "resolved",
                        coordinate: "1/2/2",
                        loopId: 77,
                        originMessageId: "50",
                        repliedToMessageIds: ["50"],
                    },
                },
            },
        });
        await waitFor(
            () => telegram.sent.some((m) => m.text.includes("Final answer for Alice")),
            "terminal ACP done delivery",
        );
        const sentCountBeforeWatchDup = telegram.sent.length;
        for (const sseRes of activeSseResponses) {
            sseRes.write(
                `id: ep-1:901\nevent: session/replied\ndata: ${JSON.stringify({
                    id: 901,
                    event: "session/replied",
                    timestamp: Date.now(),
                    workspaceId: 1,
                    sessionId: 11,
                    data: {
                        sessionId: 11,
                        workspaceName: "telegram-100888",
                        sessionName: "chat",
                        loopId: 77,
                        loopSeq: 1,
                        op: "done",
                        uri: "log:///1/2/2/done",
                        originMessageId: "50",
                        repliedToMessageIds: ["50"],
                        reply: {
                            id: 503,
                            coordinate: "1/2/2",
                            completion: 200,
                            at: Date.now(),
                            excerpt: "Final answer for Alice...",
                            continued: true,
                        },
                    },
                })}\n\n`,
            );
        }
        await new Promise((r) => setTimeout(r, 60));
        assert.equal(
            telegram.sent.length,
            sentCountBeforeWatchDup,
            "Watch session/replied matching ACP entry id must not double-deliver",
        );
        assert.equal(logReadCount, 0, "ACP session/update delivery avoids log.read round-trips");

        // 2. Owner DM sets interactive=true and handles form choice, free-text (+ /status passthrough & /cancel), and url elicitations!
        await bridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "70",
            dateSec: 1_700_000_010,
            text: "Deploy now",
        });
        assert.equal(recordedPromptMeta.at(-1)?.interactive, true);

        // 2a. Choice form (oneOf) -> inline buttons in owner DM
        const choicePromise = conn.client.request(methods.client.elicitation.create, {
            scope: "session",
            sessionId: "2#dm",
            mode: "form",
            message: "Which environment should I deploy?",
            requestedSchema: {
                type: "object",
                required: ["answer"],
                properties: {
                    answer: {
                        type: "string",
                        oneOf: [
                            { const: "staging", title: "Staging", description: "Safe preview" },
                            { const: "prod", title: "Production" },
                        ],
                    },
                },
            },
        });
        let choiceError: unknown = null;
        void choicePromise.catch((err: unknown) => {
            choiceError = err;
        });
        await waitFor(
            () => {
                if (choiceError !== null) {
                    throw choiceError;
                }
                return telegram.sent.some(
                    (m) => m.chatId === "1001" && m.text.includes("Which environment"),
                );
            },
            "choice elicitation card in owner DM",
        );
        const choiceCard = telegram.sent.find(
            (m) => m.chatId === "1001" && m.text.includes("Which environment"),
        )!;
        assert.match(choiceCard.text, /Safe preview/u);
        const prodBtn = choiceCard.options!.inlineKeyboard![0][1];
        assert.ok("callbackData" in prodBtn && prodBtn.callbackData.startsWith("elic:c:"));

        // Stranger callback rejected
        await bridge.processEvent({
            kind: "interaction",
            engine: TELEGRAM_ENGINE,
            interactionId: "cb-elic-stranger",
            actor: bob,
            roomId: "1001",
            isDirectMessage: true,
            messageId: choiceCard.messageId,
            threadId: null,
            data: prodBtn.callbackData,
        });
        assert.equal(telegram.answers.at(-1)?.options?.showAlert, true);

        // Owner selects Production
        await bridge.processEvent({
            kind: "interaction",
            engine: TELEGRAM_ENGINE,
            interactionId: "cb-elic-owner",
            actor: alice,
            roomId: "1001",
            isDirectMessage: true,
            messageId: choiceCard.messageId,
            threadId: null,
            data: prodBtn.callbackData,
        });
        const choiceOutcome = await choicePromise;
        assert.deepEqual(choiceOutcome, { action: "accept", content: { answer: "prod" } });
        assert.ok(
            telegram.edits.some((e) => e.messageId === choiceCard.messageId && /Production/u.test(e.text)),
        );

        // 2b. Free-text form -> /status passes through, plain text answers without spawning a new prompt
        const textPromise = conn.client.request(methods.client.elicitation.create, {
            scope: "session",
            sessionId: "2#dm",
            mode: "form",
            message: "Enter release tag name:",
            requestedSchema: {
                type: "object",
                required: ["answer"],
                properties: { answer: { type: "string" } },
            },
        });
        await waitFor(
            () => telegram.sent.some((m) => m.chatId === "1001" && m.text.includes("release tag name")),
            "free-text elicitation card",
        );
        const promptCountBeforeStatus = recordedPromptMeta.length;
        await bridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "71",
            dateSec: 1_700_000_012,
            text: "/status",
        });
        assert.match(telegram.sent.at(-1)!.text, /Workspace:/u);

        await bridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "72",
            dateSec: 1_700_000_015,
            text: "v2.4.0",
        });
        const textOutcome = await textPromise;
        assert.deepEqual(textOutcome, { action: "accept", content: { answer: "v2.4.0" } });
        assert.equal(
            recordedPromptMeta.length,
            promptCountBeforeStatus,
            "answering free-text elicitation must not dispatch a competing session/prompt",
        );

        // 2c. Free-text elicitation cancelled via /cancel
        const cancelPromise = conn.client.request(methods.client.elicitation.create, {
            scope: "session",
            sessionId: "2#dm",
            mode: "form",
            message: "Optional notes?",
            requestedSchema: {
                type: "object",
                properties: { notes: { type: "string" } },
            },
        });
        await waitFor(
            () => telegram.sent.some((m) => m.chatId === "1001" && m.text.includes("Optional notes")),
            "cancelable free-text card",
        );
        await bridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "73",
            dateSec: 1_700_000_018,
            text: "/cancel",
        });
        assert.deepEqual(await cancelPromise, { action: "cancel" });

        // 2d. URL elicitation (MCP OAuth) -> HTTPS link button collapses on elicitation/complete; non-HTTPS rejected cleanly
        const urlPromise = conn.client
            .request(methods.client.elicitation.create, {
                scope: "session",
                sessionId: "2#dm",
                mode: "url",
                elicitationId: "mcp-oauth:2:github",
                url: "https://github.com/login/oauth/authorize?client_id=abc",
                message: "Authorize MCP server 'github'",
            })
            .catch(() => "completed");
        await waitFor(
            () => telegram.sent.some((m) => m.chatId === "1001" && m.text.includes("Authorize MCP server")),
            "url elicitation card",
        );
        const urlCard = telegram.sent.find(
            (m) => m.chatId === "1001" && m.text.includes("Authorize MCP server"),
        )!;
        const openBtn = urlCard.options!.inlineKeyboard![0][0];
        assert.ok("url" in openBtn && openBtn.url.startsWith("https://github.com/"));

        conn.client.notify(methods.client.elicitation.complete, {
            elicitationId: "mcp-oauth:2:github",
        });
        await urlPromise;
        await waitFor(
            () =>
                telegram.edits.some(
                    (e) => e.messageId === urlCard.messageId && /Completed or dismissed/u.test(e.text),
                ),
            "url elicitation card collapse on elicitation/complete",
        );

        // Non-HTTPS URL elicitation and multi-field forms are refused via methodNotFound
        await assert.rejects(() =>
            conn.client.request(methods.client.elicitation.create, {
                scope: "session",
                sessionId: "2#dm",
                mode: "url",
                elicitationId: "bad-url",
                url: "http://127.0.0.1:9999/oauth",
                message: "Insecure link",
            }),
        );
        await assert.rejects(() =>
            conn.client.request(methods.client.elicitation.create, {
                scope: "session",
                sessionId: "2#dm",
                mode: "form",
                message: "Multi-field form belongs to Web",
                requestedSchema: {
                    type: "object",
                    properties: {
                        first: { type: "string" },
                        second: { type: "string" },
                    },
                },
            }),
        );

        // Boolean form renders Yes / No buttons and returns boolean true
        const boolPromise = conn.client.request(methods.client.elicitation.create, {
            scope: "session",
            sessionId: "2#dm",
            mode: "form",
            message: "Proceed with database vacuum?",
            requestedSchema: {
                type: "object",
                required: ["confirm"],
                properties: { confirm: { type: "boolean" } },
            },
        });
        await waitFor(
            () => telegram.sent.some((m) => m.chatId === "1001" && m.text.includes("database vacuum")),
            "boolean elicitation card",
        );
        assert.equal(bridge.hasPendingInteraction("1001"), true);
        assert.equal(bridge.hasPendingInteraction("9999"), false);
        const boolCard = telegram.sent.find(
            (m) => m.chatId === "1001" && m.text.includes("database vacuum"),
        )!;
        const yesBtn = boolCard.options!.inlineKeyboard![0][0];
        assert.ok("callbackData" in yesBtn && yesBtn.callbackData.startsWith("elic:c:"));
        await bridge.processEvent({
            kind: "interaction",
            engine: TELEGRAM_ENGINE,
            interactionId: "cb-elic-bool",
            actor: alice,
            roomId: "1001",
            isDirectMessage: true,
            messageId: boolCard.messageId,
            threadId: null,
            data: yesBtn.callbackData,
        });
        assert.deepEqual(await boolPromise, { action: "accept", content: { confirm: true } });
        assert.equal(bridge.hasPendingInteraction("1001"), false);

        // 3. Directed non-obligating prompt forwards reply / wake flags cleanly on _meta.plurnk
        await acpBridge.promptSession({
            ownerId: "1001",
            origin: `http://127.0.0.1:${daemonPort}`,
            workspaceId: "plurnkbot",
            sessionName: "dm",
            actor: { id: "1001", handle: "alice", name: "Alice" },
            text: "FYI: deployment window opens at 18:00 UTC",
            messageId: "99",
            reply: false,
            wake: false,
        });
        assert.equal(recordedPromptMeta.at(-1)?.reply, false);
        assert.equal(recordedPromptMeta.at(-1)?.wake, false);

        // 4. Passive ACP service.storage.status + unlisted read-only DM /storage + connectOwner
        assert.equal(
            DEFAULT_PRIVATE_BOT_COMMANDS.some((c) => c.command === "storage"),
            false,
            "DEFAULT_PRIVATE_BOT_COMMANDS must omit manual /storage chores",
        );
        const target = { ownerId: "1001", origin: `http://127.0.0.1:${daemonPort}` };
        const storage = await acpBridge.getStorageStatus(target, { refresh: true });
        assert.ok(storage !== null);
        assert.equal(storage.state, "pressure");
        assert.equal(storage.usedBytes, 85_000_000);
        assert.equal(storage.reclaimableBytes, 1_048_576);
        assert.equal(storage.breakdown.filesBytes, 40_000_000);
        assert.equal(storage.breakdown.extendedBytes, 15_000_000);
        assert.equal(storage.breakdown.sessionsBytes, 25_000_000);
        assert.equal(storage.breakdown.otherBytes, 5_000_000);
        assert.deepEqual(storageActionCalls, [{ refresh: true }]);
        assert.equal(storageUrls.length, 0, "getStorageStatus must use ?passive=1 ACP service.storage.status instead of HTTP GET /storage");
        assert.ok(
            acpUrls.length > 0 && acpUrls.every((u) => u.includes("passive=1")),
            "PlurnkAcpBridge marks its ACP HTTP transport passive=1",
        );
        await acpBridge.connectOwner(target);

        await bridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "71",
            dateSec: 1_700_000_020,
            text: "/storage",
        });
        assert.ok(
            telegram.sent.some(
                (m) =>
                    m.chatId === "1001" &&
                    m.text.includes("Storage:") &&
                    m.text.includes("[pressure]") &&
                    m.text.includes("Files ") &&
                    m.text.includes("Extended ") &&
                    m.text.includes("Sessions ") &&
                    m.text.includes("Other ") &&
                    !m.text.includes("/storage reclaim"),
            ),
        );

        await bridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "72",
            dateSec: 1_700_000_021,
            text: "/storage reclaim",
        });
        assert.ok(
            telegram.sent.some((m) => m.chatId === "1001" && m.text === "Usage: /storage"),
        );

        // 5. External workspace/deleted Watch notification reconciles bound room + DM preference
        await store.setDmActiveWorkspace("1001", "telegram-100888");
        const sentBeforeDelete = telegram.sent.length;
        const deletedEnvelope = JSON.stringify({
            id: 50,
            event: "workspace/deleted",
            timestamp: Date.now(),
            workspaceId: 1,
            sessionId: null,
            data: { id: 1, name: "telegram-100888", deletedFiles: true, reclaimedBytes: 4096 },
        });
        for (const sseRes of activeSseResponses) {
            sseRes.write(`id: ep-1:50\nevent: workspace/deleted\ndata: ${deletedEnvelope}\n\n`);
        }
        await waitFor(
            () =>
                telegram.sent
                    .slice(sentBeforeDelete)
                    .some((m) => m.chatId === "-100888" && m.text.includes("was deleted")),
            "workspace/deleted room unlink notice",
        );
        assert.equal(await store.getWorkspaceByRoom(TELEGRAM_ENGINE, "-100888"), null);
        assert.equal(await store.getDmPreference("1001"), null);
        assert.equal(bridgeErrors.length, 0);
    });

    it("{§plurnkbot-chat-bridge} handles disconnected gate rebinding, elicitation replyToMessageId, closePassiveStream on topic closure, rate-limited 507 owner warnings, and audience-safe 507 errors", async (t) => {
        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());

        const telegram = new InteractiveMockTelegram("plurnkbot");
        telegram.roles.set("-100991:1001", "admin");
        const adapter = new TelegramAdapter({ telegram, botHandle: "plurnkbot" });
        const baseBackend = new SingleServiceBackend({
            plurnkUrl: "http://127.0.0.1:1066",
            ownerIds: ["1001"],
            discoverRemoteWorkspaces: true,
        });
        let storageHint: string | null = null;
        const backend: PlurnkBackend = {
            get webHomeUrl() {
                return baseBackend.webHomeUrl;
            },
            get discoverRemoteWorkspaces() {
                return baseBackend.discoverRemoteWorkspaces;
            },
            get ownerStorageExceededHint() {
                return storageHint;
            },
            authorizeOwner: (p) => baseBackend.authorizeOwner(p),
            ensureService: (id) => baseBackend.ensureService(id),
            validateWorkspaceId: (id) => baseBackend.validateWorkspaceId(id),
            buildWebSessionUrl: (ws, s) => baseBackend.buildWebSessionUrl(ws, s),
            authenticateMcpToken: (tok) => baseBackend.authenticateMcpToken(tok),
        };

        const closedStreams: Array<{ workspaceId: string; target: string }> = [];
        const unboundRefs: Array<{ namespace: string; reference: string }> = [];
        const promptRefs: Array<{ namespace: string; reference: string } | undefined> = [];
        let failStorageStatus = false;
        let failPassiveAppend507 = false;
        let failPrompt507 = false;
        let clockMs = 1_700_000_000_000;

        const stubAcp: AcpBridgePort = {
            async promptSession(req: PromptSessionRequest): Promise<PromptSessionReceipt> {
                promptRefs.push(req.reference);
                if (failPrompt507) {
                    const problem = Problems.create(
                        "storage",
                        "quota-exceeded",
                        507,
                        "Workspace 'plurnkbot' storage usage (10.1 MiB) meets or exceeds the 10.0 MiB quota.",
                        {
                            recovery: "Remove unused files or sessions.",
                            retryable: false,
                        },
                        { title: "Storage Quota Exceeded" },
                    );
                    throw new RequestError(-32000, "Storage Quota Exceeded", problem);
                }
                return {
                    messageId: req.messageId,
                    loopId: 1,
                    acpSessionId: `1#${req.sessionName}`,
                    daemonWorkspaceId: 1,
                };
            },
            async appendPassiveStream(req: PassiveStreamAppendRequest): Promise<PassiveStreamResult> {
                if (failPassiveAppend507) {
                    const problem = Problems.create(
                        "storage",
                        "quota-exceeded",
                        507,
                        "Quota exceeded.",
                    );
                    throw new RequestError(-32000, "Quota exceeded", problem);
                }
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
            async closePassiveStream(req) {
                closedStreams.push({ workspaceId: req.workspaceId, target: req.target });
                return {
                    entryId: 1,
                    target: req.target,
                    channel: "",
                    mimetype: "application/jsonl",
                    state: "closed",
                    firstLine: 1,
                    lines: 1,
                    retainedBytes: 0,
                    created: false,
                };
            },
            async unbindSessionReference(req) {
                unboundRefs.push({ namespace: req.namespace, reference: req.reference });
                return true;
            },
            async listWorkspaces() {
                return [
                    { id: 2, name: "repo_ws", projectRoot: null, projectLabel: "Repo" },
                ];
            },
            async getStorageStatus() {
                if (failStorageStatus) {
                    throw new Error("daemon offline");
                }
                return {
                    state: "normal",
                    scope: "auto",
                    quotaBytes: 10_485_760,
                    pressureThreshold: 0.8,
                    headroomBytes: 2_097_152,
                    usedBytes: 1_048_576,
                    percent: 10,
                    reclaimableBytes: 0,
                    breakdown: {
                        filesBytes: 512_000,
                        extendedBytes: 256_000,
                        sessionsBytes: 128_000,
                        otherBytes: 152_576,
                    },
                    workspaces: [],
                    largest: [],
                    measuredAt: "2026-12-05T00:00:00.000Z",
                };
            },
            async stopOwner() {},
            async stopAll() {},
        };

        const bridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend,
            adapter,
            acpBridge: stubAcp,
            storageWarningCooldownMs: 60_000,
            now: () => clockMs,
        });

        const alice: ChatParticipant = {
            engine: TELEGRAM_ENGINE,
            userId: "1001",
            username: "alice",
            displayName: "Alice",
            isBot: false,
        };

        // 1. Bind group room -> wake records session.reference -> topic close calls closePassiveStream -> /bind unbinds old reference
        await bridge.processEvent({
            kind: "bot_room_joined",
            room: { engine: TELEGRAM_ENGINE, roomId: "-100991", title: "Ops" },
            actor: alice,
            botRole: "admin",
        });
        await bridge.processEvent({
            kind: "room_message",
            room: { engine: TELEGRAM_ENGINE, roomId: "-100991", title: "Ops" },
            sender: alice,
            messageId: "10",
            threadId: "77",
            topicTitle: "Incident 77",
            replyToMessageId: null,
            dateSec: 1_700_000_001,
            rawText: "@plurnkbot status",
            isMention: true,
            isReplyToBot: false,
            isCommand: false,
            promptText: "status",
        });
        assert.deepEqual(promptRefs.at(-1), {
            namespace: "telegram",
            reference: "-100991#77",
        });

        await bridge.processEvent({
            kind: "topic_updated",
            room: { engine: TELEGRAM_ENGINE, roomId: "-100991", title: "Ops" },
            threadId: "77",
            closed: true,
        });
        assert.deepEqual(closedStreams, [
            { workspaceId: "plurnkbot_ops", target: "telegram:///topic-77.jsonl" },
        ]);

        await bridge.processEvent({
            kind: "room_message",
            room: { engine: TELEGRAM_ENGINE, roomId: "-100991", title: "Ops" },
            sender: alice,
            messageId: "11",
            threadId: null,
            topicTitle: null,
            replyToMessageId: null,
            dateSec: 1_700_000_002,
            rawText: "/bind repo_ws",
            isMention: false,
            isReplyToBot: false,
            isCommand: true,
            promptText: "/bind repo_ws",
        });
        assert.deepEqual(unboundRefs, [{ namespace: "telegram", reference: "-100991" }]);

        // 2. Disconnected proposal gate keeps DM card intact and rebinds cleanly on reconnect
        const ac1 = new AbortController();
        let resolvedFirst = false;
        await bridge.deliverProposal({
            requestId: "req_disc_1",
            ownerId: "1001",
            workspaceId: "repo_ws",
            sessionName: GROUP_SESSION_NAME,
            title: "sh: uptime",
            description: "Check host uptime",
            op: "sh",
            target: null,
            logEntryId: 501,
            signal: ac1.signal,
            resolve: () => {
                resolvedFirst = true;
                return true;
            },
        });
        const cardCountAfterFirst = telegram.sent.filter((m) => m.chatId === "1001").length;
        ac1.abort("disconnected");
        assert.equal(
            telegram.edits.some((e) => e.text.includes("Resolved elsewhere")),
            false,
            "transient disconnect must NOT mark live DM proposal card as resolved/expired",
        );

        // Tapping while disconnected prompts user to retry without destroying card
        await bridge.processEvent({
            kind: "interaction",
            engine: TELEGRAM_ENGINE,
            interactionId: "cb_disc_1",
            actor: alice,
            roomId: "1001",
            isDirectMessage: true,
            messageId: telegram.sent.findLast((m) => m.chatId === "1001")!.messageId,
            threadId: null,
            data: "prop:a:req_disc_1",
        });
        assert.equal(resolvedFirst, false);

        // Reconnect replays the same logEntryId=501 -> rebinds in place without sending a duplicate DM card!
        const ac2 = new AbortController();
        let resolvedSecond: string | null = null;
        await bridge.deliverProposal({
            requestId: "req_disc_2",
            ownerId: "1001",
            workspaceId: "repo_ws",
            sessionName: GROUP_SESSION_NAME,
            title: "sh: uptime",
            description: "Check host uptime",
            op: "sh",
            target: null,
            logEntryId: 501,
            signal: ac2.signal,
            resolve: (decision) => {
                resolvedSecond = decision;
                return true;
            },
        });
        assert.equal(
            telegram.sent.filter((m) => m.chatId === "1001").length,
            cardCountAfterFirst,
            "reconnected gate must rebind existing DM card without posting duplicate",
        );
        await bridge.processEvent({
            kind: "interaction",
            engine: TELEGRAM_ENGINE,
            interactionId: "cb_disc_2",
            actor: alice,
            roomId: "1001",
            isDirectMessage: true,
            messageId: telegram.sent.findLast((m) => m.chatId === "1001")!.messageId,
            threadId: null,
            data: "prop:a:req_disc_1",
        });
        assert.equal(resolvedSecond, "allow");

        // 3. Elicitation threads replyToMessageId in owner DM & remote_cancelled collapses card
        const acElic = new AbortController();
        await bridge.deliverElicitation({
            kind: "form",
            requestId: "elic_reply_1",
            ownerId: "1001",
            workspaceId: "plurnkbot",
            sessionName: "dm",
            message: "Choose region:",
            fieldName: "region",
            valueType: "string",
            choices: [{ value: "us", title: "US" }],
            replyToMessageId: "888",
            signal: acElic.signal,
            accept: () => true,
            decline: () => true,
            cancel: () => true,
        });
        const elicDm = telegram.sent.findLast((m) => m.chatId === "1001");
        assert.equal(elicDm?.options?.replyToMessageId, "888");
        acElic.abort("remote_cancelled");
        assert.ok(telegram.edits.some((e) => e.text.includes("Resolved elsewhere or expired.")));

        // 4. Rate-limited owner DM warning on storage/changed (exceeded) & passive 507 + audience-safe 507 replies
        const dmBeforeWarn = telegram.sent.filter((m) => m.chatId === "1001").length;
        await bridge.handleStorageChanged({
            ownerId: "1001",
            state: "exceeded",
            usedBytes: 11_000_000,
            quotaBytes: 10_485_760,
            percent: 105,
            reclaimableBytes: 0,
            workspaceId: 1,
        });
        assert.equal(
            telegram.sent.filter((m) => m.chatId === "1001").length,
            dmBeforeWarn + 1,
            "exceeded storage/changed must DM owner",
        );
        // Immediate duplicate passive 507 within cooldown is suppressed
        failPassiveAppend507 = true;
        await bridge.processEvent({
            kind: "room_message",
            room: { engine: TELEGRAM_ENGINE, roomId: "-100991", title: "Ops" },
            sender: alice,
            messageId: "12",
            threadId: null,
            topicTitle: null,
            replyToMessageId: null,
            dateSec: 1_700_000_010,
            rawText: "ambient message while over quota",
            isMention: false,
            isReplyToBot: false,
            isCommand: false,
            promptText: "ambient message while over quota",
        });
        assert.equal(
            telegram.sent.filter((m) => m.chatId === "1001").length,
            dmBeforeWarn + 1,
            "rate limiter suppresses duplicate 507 DM warning inside cooldown",
        );
        // Resetting to normal clears cooldown so next exceeded warns again (and appends optional ownerStorageExceededHint strictly to owner DMs)
        storageHint = "Manage storage in https://example.test/settings";
        await bridge.handleStorageChanged({
            ownerId: "1001",
            state: "normal",
            usedBytes: 2_000_000,
            quotaBytes: 10_485_760,
            percent: 19,
            reclaimableBytes: 0,
            workspaceId: 1,
        });
        await bridge.handleStorageChanged({
            ownerId: "1001",
            state: "exceeded",
            usedBytes: 11_000_000,
            quotaBytes: 10_485_760,
            percent: 105,
            reclaimableBytes: 0,
            workspaceId: 1,
        });
        assert.equal(telegram.sent.filter((m) => m.chatId === "1001").length, dmBeforeWarn + 2);
        const warnedWithHint = telegram.sent.findLast((m) => m.chatId === "1001");
        assert.ok(
            warnedWithHint?.text.includes("https://example.test/settings"),
            `expected ownerStorageExceededHint in owner DM warning, got: ${warnedWithHint?.text}`,
        );
        failPassiveAppend507 = false;

        // Audience-safe 507 in room (never leaks ownerStorageExceededHint) vs detailed unwrapped Problem + hint in owner DM
        failPrompt507 = true;
        await bridge.processEvent({
            kind: "room_message",
            room: { engine: TELEGRAM_ENGINE, roomId: "-100991", title: "Ops" },
            sender: alice,
            messageId: "13",
            threadId: null,
            topicTitle: null,
            replyToMessageId: null,
            dateSec: 1_700_000_011,
            rawText: "@plurnkbot write summary",
            isMention: true,
            isReplyToBot: false,
            isCommand: false,
            promptText: "write summary",
        });
        const roomErr = telegram.sent.findLast((m) => m.chatId === "-100991");
        assert.equal(
            roomErr?.text,
            "Storage quota reached for this workspace. Ask the workspace owner to free space.",
        );

        await bridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "14",
            dateSec: 1_700_000_012,
            text: "write note",
        });
        const ownerErr = telegram.sent.findLast((m) => m.chatId === "1001");
        assert.ok(
            ownerErr !== undefined &&
                ownerErr.text.includes("10.1 MiB") &&
                ownerErr.text.includes("Remove unused files or sessions.") &&
                ownerErr.text.includes("https://example.test/settings") &&
                !ownerErr.text.includes("/storage reclaim"),
            `expected unwrapped 507 Problem detail + recovery + hint in owner DM, got: ${ownerErr?.text}`,
        );
        failPrompt507 = false;

        // 5. getStorageStatus failure is caught and replies cleanly
        failStorageStatus = true;
        clockMs += 120_000;
        await bridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "15",
            dateSec: 1_700_000_015,
            text: "/storage",
        });
        assert.ok(
            telegram.sent.some(
                (m) =>
                    m.chatId === "1001" &&
                    m.text === "Could not read storage status from Plurnk right now.",
            ),
        );
    });

    it("{§plurnkbot-chat-bridge} suppresses initial typing on fast turns, coalesces double-text speaker wakes without clumping transcripts, and micro-batches stream.append with synchronous pre-wake and drain flushes", async (t) => {
        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());

        const telegram = new InteractiveMockTelegram("plurnkbot");
        telegram.roles.set("-100707:1001", "admin");
        const adapter = new TelegramAdapter({ telegram, botHandle: "plurnkbot" });
        const backend = new SingleServiceBackend({
            plurnkUrl: "http://127.0.0.1:1066",
            ownerIds: ["1001"],
        });

        const callSequence: Array<{ kind: "append" | "prompt"; detail: string }> = [];
        const acpBridge: AcpBridgePort = {
            async promptSession(req) {
                callSequence.push({ kind: "prompt", detail: req.text });
                return {
                    messageId: req.messageId,
                    loopId: 1,
                    acpSessionId: `1#${req.sessionName}`,
                    daemonWorkspaceId: 1,
                };
            },
            async appendPassiveStream(req) {
                callSequence.push({ kind: "append", detail: req.content });
                return {
                    entryId: 1,
                    target: req.target,
                    channel: "",
                    mimetype: "application/jsonl",
                    state: "passive",
                    firstLine: 1,
                    lines: req.content.trim().split("\n").length,
                    retainedBytes: req.content.length,
                    created: true,
                };
            },
            async stopOwner() {},
            async stopAll() {},
        };

        const bridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend,
            adapter,
            acpBridge,
            typingInitialDelayMs: 400,
            typingIntervalMs: 4800,
            wakeDebounceMs: 60,
            streamBatchMs: 500,
            streamBatchMaxLines: 25,
        });

        const alice: ChatParticipant = {
            engine: TELEGRAM_ENGINE,
            userId: "1001",
            username: "alice",
            displayName: "Alice",
            isBot: false,
        };
        const bob: ChatParticipant = {
            engine: TELEGRAM_ENGINE,
            userId: "2002",
            username: "bob",
            displayName: "Bob",
            isBot: false,
        };
        const room = { engine: TELEGRAM_ENGINE, roomId: "-100707", title: "Fast Room" };

        await bridge.ingestEvents(TELEGRAM_ENGINE, "ev_join", [
            { kind: "bot_room_joined", room, actor: alice, botRole: "admin" },
        ]);
        await bridge.drain();

        // 1. Bob sends 3 ambient untagged messages -> buffered in memory (0 append RPCs before 500ms window!)
        for (let i = 1; i <= 3; i += 1) {
            await bridge.ingestEvents(TELEGRAM_ENGINE, `ev_bob_${i}`, [
                {
                    kind: "room_message",
                    room,
                    sender: bob,
                    messageId: `10${i}`,
                    threadId: null,
                    topicTitle: null,
                    replyToMessageId: null,
                    dateSec: 1_700_000_100 + i,
                    rawText: `Ambient note #${i}`,
                    isMention: false,
                    isReplyToBot: false,
                    isCommand: false,
                    promptText: `Ambient note #${i}`,
                },
            ]);
        }
        await new Promise((r) => setTimeout(r, 15));
        assert.equal(
            callSequence.filter((c) => c.kind === "append").length,
            0,
            "ambient lines within 500ms micro-batch window stay buffered",
        );

        // 2. Alice double-texts: "@plurnkbot check this" followed 15ms later by untagged "why did step 2 fail?"
        await bridge.ingestEvents(TELEGRAM_ENGINE, "ev_alice_1", [
            {
                kind: "room_message",
                room,
                sender: alice,
                messageId: "201",
                threadId: null,
                topicTitle: null,
                replyToMessageId: null,
                dateSec: 1_700_000_110,
                rawText: "@plurnkbot check this",
                isMention: true,
                isReplyToBot: false,
                isCommand: false,
                promptText: "check this",
            },
        ]);
        await new Promise((r) => setTimeout(r, 15));
        await bridge.ingestEvents(TELEGRAM_ENGINE, "ev_alice_2", [
            {
                kind: "room_message",
                room,
                sender: alice,
                messageId: "202",
                threadId: null,
                topicTitle: null,
                replyToMessageId: null,
                dateSec: 1_700_000_111,
                rawText: "why did step 2 fail?",
                isMention: false,
                isReplyToBot: false,
                isCommand: false,
                promptText: "why did step 2 fail?",
            },
        ]);

        // Wait for the 60ms wake debounce to fire
        await new Promise((r) => setTimeout(r, 90));
        await bridge.drain();

        // Verify: ONE batched stream.append containing all 5 distinct JSONL lines ran BEFORE the ONE coalesced prompt!
        assert.equal(callSequence.length, 2);
        assert.equal(callSequence[0]?.kind, "append");
        const appendedLines = callSequence[0]!.detail.trim().split("\n");
        assert.equal(appendedLines.length, 5, "all 3 Bob lines + 2 Alice lines flushed in 1 batch before wake");
        assert.equal(callSequence[1]?.kind, "prompt");
        assert.equal(callSequence[1]?.detail, "check this\nwhy did step 2 fail?");

        // 3. Fast reply arriving in < 400ms cancels initial typing timer -> ZERO sendChatAction calls!
        await bridge.deliverAcpReply({
            ownerId: "1001",
            workspaceId: "plurnkbot_fast_room",
            sessionName: GROUP_SESSION_NAME,
            text: "Step 2 failed due to missing env var.",
            op: "done",
            replyToMessageId: "202",
        });
        await bridge.drain();
        assert.equal(
            telegram.actions.length,
            0,
            "fast turn (< 400ms) must emit zero sendChatAction('typing') calls",
        );

        // 4. Multiple distinct replies remain strictly independent messages (zero text clumping!)
        await bridge.deliverAcpReply({
            ownerId: "1001",
            workspaceId: "plurnkbot_fast_room",
            sessionName: GROUP_SESSION_NAME,
            text: "First independent reply.",
            op: "send",
            replyToMessageId: "202",
        });
        await bridge.deliverAcpReply({
            ownerId: "1001",
            workspaceId: "plurnkbot_fast_room",
            sessionName: GROUP_SESSION_NAME,
            text: "Second independent reply.",
            op: "done",
            replyToMessageId: "202",
        });
        const roomReplies = telegram.sent.filter((m) => m.chatId === "-100707");
        assert.equal(roomReplies.at(-2)?.text, "First independent reply.");
        assert.equal(roomReplies.at(-1)?.text, "Second independent reply.");
        await bridge.drain();
    });

    it("{§plurnkbot-chat-bridge} fences structured outputSchema data and standalone JSON replies with variable-length backtick fences and fence-balanced Telegram chunking", async (t) => {
        // 1. Pure formatting & variable-length CommonMark code fences (inner ``` inside JSON strings)
        const hazardousData = {
            patterns: ["src/*.ts", "lib/*.ts"],
            flag: "_urgent_",
            dunder: "__typename__",
            strike: "~~deprecated~~",
            docs: "[guide](https://example.com/path_with_underscores)",
            cmd: "run `npm test`",
            snippet: "```js\nconsole.log('hi');\n```",
            bounds: "a < b && c > d",
        };
        const fenced = formatAgentReplyMarkdown({
            text: JSON.stringify(hazardousData, null, 2),
            data: hazardousData,
        });
        assert.ok(
            fenced.startsWith("````json\n") && fenced.endsWith("\n````"),
            `expected 4-backtick outer fence when JSON contains inner triple backticks, got:\n${fenced}`,
        );
        const html = markdownToTelegramHtml(fenced);
        assert.ok(
            html.startsWith('<pre><code class="language-json">{') &&
                html.endsWith("}</code></pre>"),
            `expected unbroken <pre><code class="language-json"> block, got:\n${html}`,
        );
        assert.ok(!html.includes("<i>") && !html.includes("<b>") && !html.includes("<s>") && !html.includes("<a "));
        assert.ok(html.includes('"patterns": [\n    "src/*.ts",\n    "lib/*.ts"\n  ]'));
        assert.ok(html.includes('"snippet": "```js\\nconsole.log(\'hi\');\\n```"'));
        assert.ok(html.includes('"bounds": "a &lt; b &amp;&amp; c &gt; d"'));

        // Double-backtick CommonMark inline code spans preserve embedded single backticks
        assert.equal(
            markdownToTelegramHtml("Run `` echo `uname` `` now"),
            "Run <code>echo `uname`</code> now",
        );

        // Primitive structured data (data property present) fences cleanly, while ordinary prose is untouched
        assert.equal(formatAgentReplyMarkdown({ text: "42", data: 42 }), "```json\n42\n```");
        assert.equal(formatAgentReplyMarkdown({ text: "null", data: null }), "```json\nnull\n```");
        assert.equal(formatAgentReplyMarkdown({ text: "42" }), "42");
        assert.equal(
            formatAgentReplyMarkdown({ text: "[guide](https://example.com)" }),
            "[guide](https://example.com)",
        );
        assert.equal(formatAgentReplyMarkdown({ text: "[ref][1]" }), "[ref][1]");
        assert.equal(isStandaloneJsonPayload('{"compact":true,"glob":"src/*.ts"}'), true);
        assert.equal(isStandaloneJsonPayload('["a","b"]'), true);
        assert.equal(isStandaloneJsonPayload("Plain **markdown** reply"), false);
        assert.equal(
            formatAgentReplyMarkdown({ text: '{"compact":true,"glob":"src/*.ts"}' }),
            '```json\n{"compact":true,"glob":"src/*.ts"}\n```',
        );

        // fitMarkdownForTelegramHtml closes truncated 4-backtick fences even after an inner 3-backtick literal
        const bigFourTick = fenceJsonCodeBlock(
            JSON.stringify(
                {
                    snippet: "```js\nx\n```",
                    items: Array.from({ length: 60 }, (_, idx) => `entry_${idx}_value`),
                },
                null,
                2,
            ),
        );
        const fitted = fitMarkdownForTelegramHtml(bigFourTick, 420);
        assert.equal(fitted.truncated, true);
        assert.ok(fitted.html.length <= 420);
        assert.ok(
            fitted.html.startsWith('<pre><code class="language-json">{') &&
                fitted.html.includes("</code></pre>"),
            `expected truncated 4-backtick block to close cleanly, got:\n${fitted.html}`,
        );

        // 2. chunkTelegramMarkdown balances code fences and preserves leading indentation across chunks
        const largeJsonReply = fenceJsonCodeBlock(
            JSON.stringify(
                {
                    records: Array.from({ length: 140 }, (_, i) => ({
                        id: i + 1,
                        glob: `packages/pkg_${i}/*.ts`,
                        note: ` check <tag_${i}> & _italic_${i}_ `,
                    })),
                },
                null,
                2,
            ),
        );
        const mdChunks = chunkTelegramMarkdown(largeJsonReply);
        assert.ok(mdChunks.length >= 2, `expected multi-chunk JSON split, got ${mdChunks.length}`);
        for (const [idx, chunk] of mdChunks.entries()) {
            assert.ok(
                chunk.startsWith("```json\n") && chunk.endsWith("\n```"),
                `chunk ${idx} must be a balanced \`\`\`json code fence:\n${chunk.slice(0, 120)}`,
            );
            const chunkHtml = markdownToTelegramHtml(chunk);
            assert.ok(chunkHtml.length <= 4096, `chunk ${idx} HTML exceeded 4096: ${chunkHtml.length}`);
            assert.ok(
                chunkHtml.startsWith('<pre><code class="language-json">') &&
                    chunkHtml.endsWith("</code></pre>"),
                `chunk ${idx} must render as <pre><code class="language-json">`,
            );
            assert.ok(!chunkHtml.includes("<i>"), `chunk ${idx} must not italicize JSON content`);
        }
        // Reassembling inner code lines across chunks must yield the exact original JSON!
        const reassembledJson = mdChunks
            .map((c) => c.replace(/^```json\n/u, "").replace(/\n```$/u, ""))
            .join("\n");
        assert.equal(
            JSON.parse(reassembledJson).records.length,
            140,
            "reassembled multi-chunk JSON must remain lossless valid JSON with indentation intact",
        );

        // 3. End-to-end PlurnkAcpBridge + ChatBridge: outputSchema forwarding, _meta.plurnk.data, and Watch entry.read channels.json
        let agentConn: AgentConnection | null = null;
        const activeSseResponses = new Set<ServerResponse>();
        const recordedPromptMeta: Array<Record<string, unknown>> = [];

        const acpServer = new AcpServer({
            createAgent: () =>
                createAcpAgent()
                    .onConnect((conn) => {
                        agentConn = conn;
                    })
                    .onRequest(methods.agent.initialize, () => ({
                        protocolVersion: PROTOCOL_VERSION,
                        info: { name: "mock-plurnk-v13", version: "13.0.0" },
                        capabilities: {},
                    }))
                    .onRequest(methods.agent.session.new, ({ params }) => {
                        const p = (
                            params._meta as {
                                plurnk?: { workspaceName?: string; sessionName?: string };
                            }
                        )?.plurnk;
                        const wsName = p?.workspaceName ?? "plurnkbot";
                        const sessName = p?.sessionName ?? "dm";
                        return {
                            sessionId: `1#${sessName}`,
                            _meta: {
                                plurnk: {
                                    sessionId: 11,
                                    workspace: { id: 1, name: wsName },
                                    session: { id: 11, name: sessName },
                                },
                            },
                        };
                    })
                    .onRequest(methods.agent.session.prompt, ({ params }) => {
                        const plurnkMeta =
                            (params._meta as { plurnk?: Record<string, unknown> } | undefined)
                                ?.plurnk ?? {};
                        recordedPromptMeta.push(plurnkMeta);
                        return {
                            stopReason: "end_turn",
                            messageId: String(plurnkMeta.messageId ?? "m-json-1"),
                            _meta: { plurnk: { loopId: 91 } },
                        };
                    })
                    .onRequest(
                        "_plurnk/action",
                        (raw) => raw as Record<string, unknown>,
                        async ({ params }) => {
                            if (params.kind === "entry.read") {
                                const structuredWatch = {
                                    verdict: "approved",
                                    globs: ["apps/*.ts", "libs/*.ts"],
                                };
                                const pretty = JSON.stringify(structuredWatch, null, 2);
                                const len = Array.from(pretty).length;
                                return {
                                    status: 200,
                                    entry: {
                                        entryId: 902,
                                        target: "log:///2/1/1/done",
                                        channels: {
                                            "": {
                                                content: pretty,
                                                contentOffset: 0,
                                                contentLength: len,
                                                mimetype: "text/plain",
                                                weight: len,
                                                state: "static",
                                            },
                                            json: {
                                                content: pretty,
                                                contentOffset: 0,
                                                contentLength: len,
                                                mimetype: "application/json",
                                                weight: len,
                                                state: "static",
                                            },
                                        },
                                    },
                                };
                            }
                            return { results: [{ status: 200 }] };
                        },
                    ),
        });
        const acpHandler = createNodeHttpHandler(acpServer);
        const mockDaemon = createServer((req: IncomingMessage, res: ServerResponse) => {
            if (req.url?.startsWith("/acp")) {
                void acpHandler(req, res);
                return;
            }
            if (req.url?.startsWith("/notifications")) {
                res.writeHead(200, {
                    "Content-Type": "text/event-stream; charset=utf-8",
                    "Cache-Control": "no-cache",
                });
                activeSseResponses.add(res);
                req.on("close", () => activeSseResponses.delete(res));
                res.write(
                    `id: ep-1:1\nevent: notifications/snapshot\ndata: ${JSON.stringify({
                        id: 1,
                        event: "notifications/snapshot",
                        timestamp: Date.now(),
                        workspaceId: null,
                        sessionId: null,
                        data: {
                            sessions: [],
                            workspaces: [{ id: 1, name: "plurnkbot", projectRoot: null, projectLabel: null }],
                            proposals: [],
                            interactions: [],
                            omitted: 0,
                        },
                    })}\n\n`,
                );
                return;
            }
            res.writeHead(404).end();
        });
        await new Promise<void>((resolve) => mockDaemon.listen(0, "127.0.0.1", resolve));
        const daemonPort = (mockDaemon.address() as AddressInfo).port;
        t.after(async () => {
            for (const s of activeSseResponses) s.destroy();
            activeSseResponses.clear();
            await acpServer.close();
            await new Promise<void>((resolve) => {
                mockDaemon.close(() => resolve());
                mockDaemon.closeAllConnections();
            });
        });

        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());
        const telegram = new InteractiveMockTelegram("plurnkbot");
        const adapter = new TelegramAdapter({ telegram, botHandle: "plurnkbot" });
        const backend = new SingleServiceBackend({
            plurnkUrl: `http://127.0.0.1:${daemonPort}`,
            ownerIds: ["1001"],
        });

        let chatBridge!: ChatBridge;
        const observedReplies: Array<{ text: string; data?: unknown }> = [];
        const acpBridge = new PlurnkAcpBridge({
            onReply: async (reply) => {
                observedReplies.push({
                    text: reply.text,
                    ...(Object.hasOwn(reply, "data") ? { data: reply.data } : {}),
                });
                await chatBridge.deliverAcpReply(reply);
            },
        });
        t.after(() => acpBridge.stopAll());

        chatBridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend,
            adapter,
            acpBridge,
        });

        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "plurnkbot",
            daemonWorkspaceId: 1,
            label: "Direct Messages",
            kind: "personal",
            engine: TELEGRAM_ENGINE,
            roomId: null,
            active: true,
        });

        const outputSchema = {
            type: "object",
            additionalProperties: false,
            required: ["status", "patterns"],
            properties: {
                status: { type: "string" },
                patterns: { type: "array", items: { type: "string" } },
            },
        };
        await acpBridge.promptSession({
            ownerId: "1001",
            origin: `http://127.0.0.1:${daemonPort}`,
            workspaceId: "plurnkbot",
            daemonWorkspaceId: 1,
            sessionName: "dm",
            actor: { id: "1001", handle: "alice", name: "Alice" },
            text: "status json",
            outputSchema,
            messageId: "501",
        });
        assert.deepEqual(recordedPromptMeta.at(-1)?.outputSchema, outputSchema);
        const conn = agentConn as AgentConnection | null;
        assert.ok(conn !== null);

        const structuredPayload = {
            status: "ok",
            patterns: ["src/*.ts", "test/*.ts"],
        };
        conn.client.notify(methods.client.session.update, {
            sessionId: "1#dm",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/1/1",
                content: { type: "text", text: JSON.stringify(structuredPayload, null, 2) },
                _meta: {
                    plurnk: {
                        id: 901,
                        coordinate: "1/1/1",
                        op: "done",
                        originMessageId: "501",
                        data: structuredPayload,
                    },
                },
            },
        });
        const liveDeadline = Date.now() + 3000;
        while (observedReplies.length < 1 && Date.now() < liveDeadline) {
            await new Promise((r) => setTimeout(r, 20));
        }
        assert.deepEqual(observedReplies[0]?.data, structuredPayload);
        assert.equal(
            telegram.sent.at(-1)?.text,
            `\`\`\`json\n${JSON.stringify(structuredPayload, null, 2)}\n\`\`\``,
        );

        // Watch session/replied (continued: true) populates data from entry.read channels.json
        for (const sse of activeSseResponses) {
            sse.write(
                `id: ep-1:2\nevent: session/replied\ndata: ${JSON.stringify({
                    id: 2,
                    event: "session/replied",
                    timestamp: Date.now(),
                    workspaceId: 1,
                    sessionId: 11,
                    data: {
                        workspaceId: 1,
                        sessionId: 11,
                        workspaceName: "plurnkbot",
                        sessionName: "dm",
                        loopId: 92,
                        loopSeq: 2,
                        op: "done",
                        uri: "log:///2/1/1/done",
                        originMessageId: "502",
                        reply: {
                            id: 902,
                            coordinate: "2/1/1",
                            completion: 200,
                            at: Date.now(),
                            excerpt: '{\n  "verdict": "approved"',
                            continued: true,
                        },
                    },
                })}\n\n`,
            );
        }
        const deadline = Date.now() + 3000;
        while (observedReplies.length < 2 && Date.now() < deadline) {
            await new Promise((r) => setTimeout(r, 20));
        }
        assert.deepEqual(observedReplies[1]?.data, {
            verdict: "approved",
            globs: ["apps/*.ts", "libs/*.ts"],
        });
        assert.ok(telegram.sent.at(-1)?.text.startsWith("```json\n{"));
    });

    it("{§plurnkbot-chat-bridge} unwraps HTTP-transport WAG 403 insufficient-scope ProblemDetails, enforces audience-safe 401/403 notices, and rotates dynamic bearer tokens across 401", async (t) => {
        // 1. Direct extractPlurnkProblem unwrapping for HTTP-stream string body and JSON-RPC data.body carriers
        const wagProblem = Problems.create(
            "acp:http",
            "insufficient-scope",
            403,
            "The bearer token lacks the required capability scope (acp:12 session:12).",
            {
                code: "acp/http/insufficient-scope",
                stage: "authorization",
                requiredScopes: ["acp:12", "session:12"],
                recovery: "Obtain an access token carrying `acp:12` or `session:12`.",
                retryable: false,
            },
        );
        const httpStreamError = Object.assign(
            new Error(`ACP initialize failed: 403 Forbidden: ${JSON.stringify(wagProblem)}`),
            { status: 403, body: JSON.stringify(wagProblem) },
        );
        assert.deepEqual(extractPlurnkProblem(httpStreamError), wagProblem);

        const requestWrappedHttpError = Object.assign(new Error("ACP POST failed: 507"), {
            code: -32603,
            data: {
                status: 507,
                body: Problems.create("service", "storage-quota-exceeded", 507, "Quota full."),
            },
        });
        assert.equal(extractPlurnkProblem(requestWrappedHttpError)?.status, 507);

        // 2. Real HTTP daemon enforcing dynamic bearer rotation (401 -> rotated token succeeds) and WAG 403 insufficient-scope
        let requiredBearer = "token-v2";
        let rejectWithWag403 = false;
        const activeSse = new Set<ServerResponse>();

        const acpServer = new AcpServer({
            createAgent: () =>
                createAcpAgent()
                    .onRequest(methods.agent.initialize, () => ({
                        protocolVersion: PROTOCOL_VERSION,
                        info: { name: "mock-wag-daemon", version: "13.0.0" },
                        capabilities: {},
                    }))
                    .onRequest(methods.agent.session.new, ({ params }) => {
                        const p = (
                            params._meta as {
                                plurnk?: { workspaceName?: string; sessionName?: string };
                            }
                        )?.plurnk;
                        const wsName = p?.workspaceName ?? "plurnkbot";
                        const sessName = p?.sessionName ?? "dm";
                        return {
                            sessionId: `12#${sessName}`,
                            _meta: {
                                plurnk: {
                                    sessionId: 12,
                                    workspace: { id: 12, name: wsName },
                                    session: { id: 12, name: sessName },
                                },
                            },
                        };
                    })
                    .onRequest(methods.agent.session.prompt, ({ params }) => {
                        const plurnkMeta =
                            (params._meta as { plurnk?: Record<string, unknown> } | undefined)
                                ?.plurnk ?? {};
                        return {
                            stopReason: "end_turn",
                            messageId: String(plurnkMeta.messageId ?? "m-auth-1"),
                            _meta: { plurnk: { loopId: 12 } },
                        };
                    })
                    .onRequest(
                        "_plurnk/action",
                        (raw) => raw as Record<string, unknown>,
                        async ({ params }) => {
                            if (params.kind === "stream.append") {
                                return {
                                    entryId: 1,
                                    target: "telegram:///chat.jsonl",
                                    channel: "",
                                    mimetype: "application/jsonl",
                                    state: "passive",
                                    firstLine: 1,
                                    lines: 1,
                                    retainedBytes: 32,
                                    created: true,
                                };
                            }
                            return { results: [{ status: 200 }] };
                        },
                    ),
        });
        const acpHandler = createNodeHttpHandler(acpServer);
        const unauthorizedProblem = Problems.create(
            "acp:http",
            "bearer-token-invalid",
            401,
            "Expired bearer token.",
        );
        const mockDaemon = createServer((req: IncomingMessage, res: ServerResponse) => {
            const auth = req.headers.authorization ?? "";
            if (auth !== `Bearer ${requiredBearer}`) {
                res.writeHead(401, { "Content-Type": "application/problem+json; charset=utf-8" });
                res.end(JSON.stringify(unauthorizedProblem));
                return;
            }
            if (rejectWithWag403 && req.url?.startsWith("/acp")) {
                res.writeHead(403, { "Content-Type": "application/problem+json; charset=utf-8" });
                res.end(JSON.stringify(wagProblem));
                return;
            }
            if (req.url?.startsWith("/acp")) {
                void acpHandler(req, res);
                return;
            }
            if (req.url?.startsWith("/notifications")) {
                res.writeHead(200, {
                    "Content-Type": "text/event-stream; charset=utf-8",
                    "Cache-Control": "no-cache",
                });
                activeSse.add(res);
                req.on("close", () => activeSse.delete(res));
                res.write(
                    `id: ep-1:1\nevent: notifications/snapshot\ndata: ${JSON.stringify({
                        id: 1,
                        event: "notifications/snapshot",
                        timestamp: Date.now(),
                        workspaceId: null,
                        sessionId: null,
                        data: {
                            sessions: [],
                            workspaces: [],
                            proposals: [],
                            interactions: [],
                            omitted: 0,
                        },
                    })}\n\n`,
                );
                return;
            }
            res.writeHead(404).end();
        });
        await new Promise<void>((resolve) => mockDaemon.listen(0, "127.0.0.1", resolve));
        const daemonPort = (mockDaemon.address() as AddressInfo).port;
        const origin = `http://127.0.0.1:${daemonPort}`;
        t.after(async () => {
            for (const s of activeSse) s.destroy();
            activeSse.clear();
            await acpServer.close();
            await new Promise<void>((resolve) => {
                mockDaemon.close(() => resolve());
                mockDaemon.closeAllConnections();
            });
        });

        // Token starts stale ("token-v1") on the first fetch, then rotates to "token-v2" on onUnauthorized refresh!
        const tokenQueue = ["token-v1", "token-v2"];
        let activeToken = "token-v2";
        const getRotatingToken = async (): Promise<string | null> => {
            return tokenQueue.shift() ?? activeToken;
        };

        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());
        const telegram = new InteractiveMockTelegram("plurnkbot");
        telegram.roles.set("-100555:1001", "admin");
        const adapter = new TelegramAdapter({ telegram, botHandle: "plurnkbot" });
        const backend = {
            async authorizeOwner(participant: ChatParticipant) {
                return participant.userId === "1001" ? "1001" : null;
            },
            async ensureService() {
                return {
                    origin,
                    getAuthToken: getRotatingToken,
                };
            },
        };

        let chatBridge!: ChatBridge;
        const acpBridge = new PlurnkAcpBridge({
            onReply: async (reply) => {
                await chatBridge.deliverAcpReply(reply);
            },
        });
        t.after(() => acpBridge.stopAll());
        chatBridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend,
            adapter,
            acpBridge,
        });

        const alice: ChatParticipant = {
            engine: TELEGRAM_ENGINE,
            userId: "1001",
            username: "alice",
            displayName: "Alice",
            isBot: false,
        };
        const room = { engine: TELEGRAM_ENGINE, roomId: "-100555", title: "Scoped Ops" };
        await chatBridge.processEvent({
            kind: "bot_room_joined",
            room,
            actor: alice,
            botRole: "admin",
        });

        // First DM turn starts with stale "token-v1", refreshes via onUnauthorized to "token-v2", and succeeds!
        await chatBridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "701",
            dateSec: 1_700_000_200,
            text: "ping after token expiry",
        });
        assert.equal(
            telegram.sent.filter((m) => m.chatId === "1001").length,
            0,
            "rotated dynamic bearer token must succeed without posting a failure reply",
        );

        // Now flip daemon to HTTP 403 WAG insufficient-scope (and drop current connection so HTTP POST hits 403)
        await acpBridge.stopOwner("1001");
        rejectWithWag403 = true;
        activeToken = "token-v2";

        // Group room wake -> audience-safe authorization message (never leaking acp:12 or token scopes to room!)
        await chatBridge.processEvent({
            kind: "room_message",
            room,
            sender: alice,
            messageId: "702",
            threadId: null,
            topicTitle: null,
            replyToMessageId: null,
            dateSec: 1_700_000_201,
            rawText: "@plurnkbot run deploy",
            isMention: true,
            isReplyToBot: false,
            isCommand: false,
            promptText: "run deploy",
        });
        const roomWagReply = telegram.sent.findLast((m) => m.chatId === "-100555");
        assert.equal(
            roomWagReply?.text,
            "Plurnk authorization failed for this workspace. Ask the workspace owner to check credentials or permissions.",
        );
        assert.ok(!roomWagReply?.text.includes("acp:12"));

        // Inline chosen result -> audience-safe inline authorization message (never leaking acp:12 into destination chat!)
        await chatBridge.processEvent({
            kind: "inline_chosen",
            engine: TELEGRAM_ENGINE,
            resultId: "ask_wag",
            query: "check secrets",
            sender: alice,
            inlineMessageId: "inline_wag_1",
        });
        assert.ok(
            telegram.inlineEdits.at(-1)?.text.includes(
                "Plurnk authorization failed. Check your Plurnk credentials or token permissions.",
            ) && !telegram.inlineEdits.at(-1)?.text.includes("acp:12"),
            `expected audience-safe inline 403 notice, got: ${telegram.inlineEdits.at(-1)?.text}`,
        );

        // Owner private DM -> full unwrapped HTTP-transport RFC 9457 detail + Recovery!
        await chatBridge.processEvent({
            kind: "direct_message",
            engine: TELEGRAM_ENGINE,
            roomId: "1001",
            sender: alice,
            messageId: "703",
            dateSec: 1_700_000_202,
            text: "why did deploy fail?",
        });
        const ownerWagReply = telegram.sent.findLast((m) => m.chatId === "1001");
        assert.ok(
            ownerWagReply !== undefined &&
                ownerWagReply.text.includes("acp:12 session:12") &&
                ownerWagReply.text.includes("Recovery: Obtain an access token carrying `acp:12` or `session:12`."),
            `expected unwrapped HTTP 403 WAG Problem detail + recovery in owner DM, got: ${ownerWagReply?.text}`,
        );
    });

    it("{§plurnkbot-chat-bridge} {§plurnkbot-backend-seam} {§plurnkbot-mcp} delivers native ACP/Watch reply attachments, enforces owner-only acp://<id> proactive DMs, uploads multipart media, and normalizes causal plurnkActors", async (t) => {
        // 1. Pure contract helpers: classifyOutboundMediaKind, extractDirectAcpActorId, extractPlurnkActors
        assert.equal(classifyOutboundMediaKind("image/png", "chart.png", 2048), "photo");
        assert.equal(classifyOutboundMediaKind("image/svg+xml", "icon.svg", 1024), "document");
        assert.equal(classifyOutboundMediaKind("image/png", "huge.png", 12 * 1024 * 1024), "document");
        assert.equal(classifyOutboundMediaKind("audio/ogg; codecs=opus", "voice.ogg"), "audio");
        assert.equal(classifyOutboundMediaKind("video/mp4", "clip.mp4"), "video");
        assert.equal(classifyOutboundMediaKind("application/octet-stream", "photo.webp"), "photo");
        assert.equal(classifyOutboundMediaKind("application/pdf", "report.pdf"), "document");

        assert.equal(extractDirectAcpActorId("acp://1001"), "1001");
        assert.equal(extractDirectAcpActorId("acp://%40alice%3Aexample.org"), "@alice:example.org");
        assert.equal(extractDirectAcpActorId("acp://1001/sessions/1%23chat/messages/42"), undefined);
        assert.equal(extractDirectAcpActorId("message://chat/1001_00"), undefined);
        assert.equal(extractDirectAcpActorId("session://worker"), undefined);

        assert.deepEqual(
            extractPlurnkActors({
                plurnkActors: [
                    { id: "1001", handle: "alice", name: "Alice" },
                    { id: "1001", handle: "alice" },
                    { invalid: true },
                ],
            }),
            [{ id: "1001", handle: "alice", name: "Alice" }],
        );
        assert.deepEqual(extractPlurnkActors({}), []);

        // 2. TelegramClient.sendMedia multipart/form-data upload + HTML entity parse error plain-text fallback
        const multipartCalls: Array<{
            readonly url: string;
            readonly contentType: string;
            readonly parseMode: string | null;
            readonly caption: string | null;
            readonly fileName: string | null;
            readonly bytes: Uint8Array | null;
        }> = [];
        let failFirstHtmlAttempt = true;
        const tgClient = new TelegramClient({
            botToken: "111222:multipart-test-token",
            botHandle: "plurnkbot",
            apiOrigin: "http://127.0.0.1:19999",
            fetchImpl: async (input, init) => {
                const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
                const ct = new Headers(init?.headers).get("content-type") ?? "";
                const form = await new Request("http://127.0.0.1/", {
                    method: "POST",
                    headers: { "content-type": ct },
                    body: init?.body ?? null,
                }).formData();
                const parseMode = typeof form.get("parse_mode") === "string" ? String(form.get("parse_mode")) : null;
                const caption = typeof form.get("caption") === "string" ? String(form.get("caption")) : null;
                const photo = form.get("photo");
                const file = photo instanceof File ? photo : null;
                multipartCalls.push({
                    url,
                    contentType: ct,
                    parseMode,
                    caption,
                    fileName: file?.name ?? null,
                    bytes: file !== null ? new Uint8Array(await file.arrayBuffer()) : null,
                });
                if (failFirstHtmlAttempt && parseMode === "HTML") {
                    failFirstHtmlAttempt = false;
                    return new Response(
                        JSON.stringify({
                            ok: false,
                            error_code: 400,
                            description: "Bad Request: can't parse entities: Unsupported start tag",
                        }),
                        { status: 400, headers: { "content-type": "application/json" } },
                    );
                }
                return new Response(
                    JSON.stringify({ ok: true, result: { message_id: 777 } }),
                    { status: 200, headers: { "content-type": "application/json" } },
                );
            },
        });
        const sampleBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
        const uploadedMsgId = await tgClient.sendMedia("-100555", {
            kind: "photo",
            media: { bytes: sampleBytes, fileName: "dir/chart.png", mimeType: "image/png" },
            caption: "Here is **chart**",
            format: "markdown",
            replyToMessageId: "42",
        });
        assert.equal(uploadedMsgId, "777");
        assert.equal(multipartCalls.length, 2, "must retry multipart upload in plain text on HTML entity parse error");
        assert.equal(multipartCalls[0]!.parseMode, "HTML");
        assert.equal(multipartCalls[0]!.caption, "Here is <b>chart</b>");
        assert.equal(multipartCalls[1]!.parseMode, null);
        assert.equal(multipartCalls[1]!.caption, "Here is **chart**");
        assert.equal(multipartCalls[1]!.fileName, "dir_chart.png");
        assert.deepEqual(multipartCalls[1]!.bytes, sampleBytes);

        // 3. Live ACP + Cold Watch (/notifications session/replied) Seam A & Seam B end-to-end
        const entryPayloads = new Map<string, { readonly contentType: string; readonly bytes: Uint8Array }>([
            ["plurnk:///messages/chat/1/101/0/plot.png", { contentType: "image/png", bytes: sampleBytes }],
            ["plurnk:///messages/chat/1/102/0/report.pdf", { contentType: "application/pdf", bytes: new Uint8Array([0x25, 0x50, 0x44, 0x46]) }],
            ["plurnk:///messages/chat/1/103/0/big.bin", { contentType: "application/octet-stream", bytes: new Uint8Array(4096) }],
            ["plurnk:///messages/chat/2/201/0/cold.png", { contentType: "image/png", bytes: sampleBytes }],
        ]);
        const sseClients = new Set<ServerResponse>();
        let agentConn: AgentConnection | null = null;
        const capturedElicitations: AgentElicitationRequest[] = [];

        const waitFor = async (predicate: () => boolean, label: string): Promise<void> => {
            const deadline = Date.now() + 5000;
            while (!predicate()) {
                if (Date.now() > deadline) {
                    throw new Error(`Timed out waiting for: ${label}`);
                }
                await new Promise((r) => setTimeout(r, 15));
            }
        };

        const acpServer = new AcpServer({
            createAgent: () =>
                createAcpAgent()
                    .onConnect((conn) => {
                        agentConn = conn;
                    })
                    .onRequest(methods.agent.initialize, () => ({
                        protocolVersion: PROTOCOL_VERSION,
                        info: { name: "plurnk-aoe-mock", version: "14.1.0" },
                        capabilities: {},
                    }))
                    .onRequest(methods.agent.session.list, () => ({
                        sessions: [],
                        _meta: {
                            plurnk: {
                                workspaces: [{ id: 1, name: "plurnkbot_ops" }],
                            },
                        },
                    }))
                    .onRequest(methods.agent.session.new, ({ params }) => {
                        const meta = (
                            params._meta as
                                | { plurnk?: { workspaceName?: string; sessionName?: string } }
                                | undefined
                        )?.plurnk;
                        const sessName = meta?.sessionName ?? "chat";
                        return {
                            sessionId: `1#${sessName}`,
                            _meta: {
                                plurnk: {
                                    sessionId: 1,
                                    workspace: { id: 1, name: meta?.workspaceName ?? "plurnkbot_ops" },
                                    session: { id: 1, name: sessName },
                                },
                            },
                        };
                    })
                    .onRequest(methods.agent.session.prompt, ({ params }) => ({
                        stopReason: "end_turn",
                        messageId: String(
                            (params._meta as { plurnk?: { messageId?: string } } | undefined)?.plurnk
                                ?.messageId ?? "m-1",
                        ),
                        _meta: { plurnk: { loopId: 1 } },
                    }))
                    .onRequest(
                        "_plurnk/action",
                        (raw) => raw as Record<string, unknown>,
                        async ({ params }) => {
                            if (params.kind === "stream.append") {
                                return {
                                    entryId: 1,
                                    target: "telegram:///chat.jsonl",
                                    channel: "",
                                    mimetype: "application/jsonl",
                                    state: "passive",
                                    firstLine: 1,
                                    lines: 1,
                                    retainedBytes: 32,
                                    created: true,
                                };
                            }
                            if (params.kind === "entry.read") {
                                const jsonStr = JSON.stringify({ coldStructured: true, count: 7 }, null, 2);
                                const len = Array.from(jsonStr).length;
                                return {
                                    status: 200,
                                    entry: {
                                        entryId: 202,
                                        target: "log:///2/1/2/done",
                                        channels: {
                                            json: {
                                                content: jsonStr,
                                                contentOffset: 0,
                                                contentLength: len,
                                                mimetype: "application/json",
                                                weight: len,
                                                state: "static",
                                            },
                                        },
                                    },
                                };
                            }
                            return { workspaces: [{ id: 1, name: "plurnkbot_ops" }] };
                        },
                    ),
        });
        const acpHttpHandler = createNodeHttpHandler(acpServer);

        const httpSrv = createServer((req, res) => {
            const parsed = new URL(req.url ?? "/", "http://127.0.0.1");
            if (parsed.pathname === "/notifications") {
                res.writeHead(200, {
                    "Content-Type": "text/event-stream; charset=utf-8",
                    "Cache-Control": "no-store",
                });
                const snap = JSON.stringify({
                    id: 0,
                    event: "notifications/snapshot",
                    timestamp: Date.now(),
                    workspaceId: null,
                    sessionId: null,
                    data: {
                        reason: "initial",
                        epoch: "ep-aoe",
                        latestId: 1,
                        workspaces: [{ id: 1, name: "plurnkbot_ops", projectRoot: null, projectLabel: null }],
                        sessions: [],
                        proposals: [],
                        interactions: [],
                        omitted: 0,
                    },
                });
                res.write(`id: ep-aoe:1\nevent: notifications/snapshot\ndata: ${snap}\n\n`);
                sseClients.add(res);
                req.once("close", () => sseClients.delete(res));
                return;
            }
            if (parsed.pathname.startsWith("/acp/") && parsed.pathname.endsWith("/entries")) {
                const target = parsed.searchParams.get("target") ?? "";
                const found = entryPayloads.get(target);
                if (!found) {
                    res.writeHead(404, { "Content-Type": "application/problem+json" });
                    res.end(JSON.stringify(Problems.create("entry-not-found", "Not Found", 404, `Missing ${target}`)));
                    return;
                }
                res.writeHead(200, {
                    "Content-Type": found.contentType,
                    "Content-Length": String(found.bytes.byteLength),
                });
                res.end(found.bytes);
                return;
            }
            void acpHttpHandler(req, res);
        });
        await new Promise<void>((resolveListen) => httpSrv.listen(0, "127.0.0.1", resolveListen));
        t.after(async () => {
            for (const c of sseClients) c.destroy();
            sseClients.clear();
            await acpServer.close();
            await new Promise<void>((resolveClose) => {
                httpSrv.close(() => resolveClose());
                httpSrv.closeAllConnections();
            });
        });
        const origin = `http://127.0.0.1:${(httpSrv.address() as AddressInfo).port}`;

        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());
        await store.upsertWorkspace({
            ownerId: "1001",
            workspaceId: "plurnkbot_ops",
            daemonWorkspaceId: 1,
            label: "Ops Room",
            kind: "group",
            engine: TELEGRAM_ENGINE,
            roomId: "-100555",
            active: true,
        });

        const sentMessages: Array<{ readonly chatId: string; readonly text: string; readonly replyTo?: string }> = [];
        const sentMediaCalls: Array<{ readonly chatId: string; readonly options: ChatSendMediaOptions }> = [];
        const bridgeErrors: Array<{ readonly stage: string; readonly message: string }> = [];

        let chatBridgeRef: ChatBridge | null = null;
        const acpBridge = new PlurnkAcpBridge({
            maxMediaBytes: 2048,
            onReply: async (reply) => {
                await chatBridgeRef?.deliverAcpReply(reply);
            },
            onElicitation: async (elic) => {
                capturedElicitations.push(elic);
                await chatBridgeRef?.deliverElicitation(elic);
            },
        });
        t.after(() => acpBridge.stopAll());

        const mockAdapter = new TelegramAdapter({
            botHandle: "plurnkbot",
            telegram: {
                verifyWebhookSecret: () => undefined,
                registerWebhook: async () => undefined,
                parseUpdate: () => [],
                getChatMember: async (_chatId, tgid) => (tgid === "1001" ? "admin" : "member"),
                listChatAdministrators: async () => [
                    { tgid: "1001", username: "alice", displayName: "Alice", isBot: false },
                ],
                sendMessage: async (chatId, text, opts) => {
                    sentMessages.push({ chatId, text, replyTo: opts?.replyToMessageId });
                    return String(500 + sentMessages.length);
                },
                sendMedia: async (chatId, options) => {
                    sentMediaCalls.push({ chatId, options });
                    return String(800 + sentMediaCalls.length);
                },
                sendChatAction: async () => undefined,
                setMessageReaction: async () => undefined,
            },
        });

        const chatBridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend: {
                authorizeOwner: async (p) => (p.userId === "1001" ? "1001" : null),
                ensureService: async () => ({ origin }),
            },
            adapter: mockAdapter,
            acpBridge,
            onError: (stage, err) => {
                bridgeErrors.push({
                    stage,
                    message: err instanceof Error ? err.message : String(err),
                });
            },
        });
        chatBridgeRef = chatBridge;

        const alice: ChatParticipant = {
            engine: TELEGRAM_ENGINE,
            userId: "1001",
            username: "alice",
            displayName: "Alice",
            isBot: false,
        };
        await chatBridge.processEvent({
            kind: "room_message",
            room: { engine: TELEGRAM_ENGINE, roomId: "-100555", title: "Ops Room", roomType: "supergroup" },
            sender: alice,
            messageId: "50",
            threadId: null,
            topicTitle: null,
            replyToMessageId: null,
            dateSec: 1_700_000_300,
            rawText: "@plurnkbot generate chart and DM me",
            isMention: true,
            isReplyToBot: false,
            isCommand: false,
            promptText: "generate chart and DM me",
        });
        await waitFor(() => agentConn !== null, "ACP session established");
        const conn = agentConn!;

        // 3a. Live ACP text + single PNG attachment -> single combined sendMedia("photo") with caption & deduplicated trailing image chunk
        await conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/1/2",
                content: { type: "text", text: "Here is the plot:" },
                _meta: {
                    plurnk: {
                        id: 101,
                        coordinate: "1/1/2",
                        op: "send",
                        originMessageId: "50",
                        attachments: [
                            {
                                uri: "plurnk:///messages/chat/1/101/0/plot.png",
                                url: `${origin}/acp/1/entries?target=plurnk%3A%2F%2F%2Fmessages%2Fchat%2F1%2F101%2F0%2Fplot.png`,
                                name: "plot.png",
                                mimeType: "image/png",
                            },
                        ],
                    },
                },
            },
        });
        // Second chunk for the same coordinate (content: resource_link) MUST be deduplicated!
        await conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/1/2",
                content: {
                    type: "resource_link",
                    name: "plot.png",
                    uri: `${origin}/acp/1/entries?target=plurnk%3A%2F%2F%2Fmessages%2Fchat%2F1%2F101%2F0%2Fplot.png`,
                    mimeType: "image/png",
                },
                _meta: { plurnk: { id: 101, coordinate: "1/1/2", op: "send" } },
            },
        });
        await waitFor(() => sentMediaCalls.length === 1, "combined text+photo reply delivered");
        assert.equal(sentMediaCalls[0]!.chatId, "-100555");
        assert.equal(sentMediaCalls[0]!.options.kind, "photo");
        assert.equal(sentMediaCalls[0]!.options.caption, "Here is the plot:");
        assert.equal(sentMediaCalls[0]!.options.replyToMessageId, "50");

        // 3b. Live ACP attachment-only chunk (emittedTextChunk === false, content.type === "resource_link"!)
        await conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/1/3",
                content: {
                    type: "resource_link",
                    name: "report.pdf",
                    uri: `${origin}/acp/1/entries?target=plurnk%3A%2F%2F%2Fmessages%2Fchat%2F1%2F102%2F0%2Freport.pdf`,
                    mimeType: "application/pdf",
                },
                _meta: {
                    plurnk: {
                        id: 102,
                        coordinate: "1/1/3",
                        op: "done",
                        originMessageId: "50",
                        attachments: [
                            {
                                uri: "plurnk:///messages/chat/1/102/0/report.pdf",
                                url: `${origin}/acp/1/entries?target=plurnk%3A%2F%2F%2Fmessages%2Fchat%2F1%2F102%2F0%2Freport.pdf`,
                                name: "report.pdf",
                                mimeType: "application/pdf",
                            },
                        ],
                    },
                },
            },
        });
        await waitFor(() => sentMediaCalls.length === 2, "attachment-only PDF reply delivered");
        assert.equal(sentMediaCalls[1]!.chatId, "-100555");
        assert.equal(sentMediaCalls[1]!.options.kind, "document");
        assert.equal(sentMediaCalls[1]!.options.caption, undefined);

        // 3c. Oversized attachment (> maxMediaBytes=2048) degrades cleanly to bracketed note
        await conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/1/4",
                content: {
                    type: "resource_link",
                    name: "big.bin",
                    uri: `${origin}/acp/1/entries?target=plurnk%3A%2F%2F%2Fmessages%2Fchat%2F1%2F103%2F0%2Fbig.bin`,
                },
                _meta: {
                    plurnk: {
                        id: 103,
                        coordinate: "1/1/4",
                        op: "done",
                        attachments: [
                            {
                                uri: "plurnk:///messages/chat/1/103/0/big.bin",
                                url: `${origin}/acp/1/entries?target=plurnk%3A%2F%2F%2Fmessages%2Fchat%2F1%2F103%2F0%2Fbig.bin`,
                                name: "big.bin",
                            },
                        ],
                    },
                },
            },
        });
        await waitFor(
            () => sentMessages.some((m) => m.chatId === "-100555" && m.text.includes("[Attachment omitted: big.bin")),
            "oversized attachment degradation note",
        );

        // 3d. Seam B: Proactive send({ target: "acp://1001" }) -> delivers to owner DM ("1001");
        //             Proactive send({ target: "acp://2002" }) -> REFUSED (zero cross-user DM spoofing!)
        await conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/1/5",
                content: { type: "text", text: "Private owner digest!" },
                _meta: {
                    plurnk: {
                        id: 104,
                        coordinate: "1/1/5",
                        op: "send",
                        target: "acp://1001",
                        origin: "_plurnk",
                    },
                },
            },
        });
        await conn.client.notify(methods.client.session.update, {
            sessionId: "1#chat",
            update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "1/1/6",
                content: { type: "text", text: "Unsolicited spoofed DM to Bob!" },
                _meta: {
                    plurnk: {
                        id: 105,
                        coordinate: "1/1/6",
                        op: "send",
                        target: "acp://2002",
                    },
                },
            },
        });
        await waitFor(
            () => sentMessages.some((m) => m.chatId === "1001" && m.text.includes("Private owner digest!")),
            "owner proactive acp://1001 DM delivery",
        );
        await waitFor(
            () => bridgeErrors.some((e) => e.stage === "proactive-actor-refused"),
            "non-owner acp://2002 DM refusal",
        );
        assert.equal(
            sentMessages.some((m) => m.chatId === "2002"),
            false,
            "must never send 1:1 DM to non-owner actor",
        );

        // 3e. Cold /notifications Watch session/replied parity:
        //     - attachment-only cold reply (excerpt === "")
        //     - short/bodyless hasData: true cold reply -> fetches entry.read channels.json
        //     - cold proactive target: "acp://1001" DM
        const broadcastSse = (id: number, event: string, data: unknown): void => {
            const frame = `id: ep-aoe:${id}\nevent: ${event}\ndata: ${JSON.stringify({
                id,
                event,
                timestamp: Date.now(),
                workspaceId: 1,
                sessionId: 1,
                data,
            })}\n\n`;
            for (const c of sseClients) {
                c.write(frame);
            }
        };
        broadcastSse(2, "session/replied", {
            workspaceId: 1,
            sessionId: 1,
            workspaceName: "plurnkbot_ops",
            sessionName: "chat",
            loopId: 2,
            loopSeq: 2,
            op: "done",
            uri: "log:///2/1/1/done",
            reply: {
                id: 201,
                coordinate: "2/1/1",
                completion: 200,
                at: Date.now(),
                excerpt: "",
                continued: false,
            },
            attachments: [
                {
                    uri: "plurnk:///messages/chat/2/201/0/cold.png",
                    name: "cold.png",
                    mimeType: "image/png",
                    contentHash: "sha256:abc",
                },
            ],
        });
        broadcastSse(3, "session/replied", {
            workspaceId: 1,
            sessionId: 1,
            workspaceName: "plurnkbot_ops",
            sessionName: "chat",
            loopId: 2,
            loopSeq: 2,
            op: "done",
            uri: "log:///2/1/2/done",
            reply: {
                id: 202,
                coordinate: "2/1/2",
                completion: 200,
                at: Date.now(),
                excerpt: "",
                continued: false,
            },
            hasData: true,
        });
        broadcastSse(4, "session/replied", {
            workspaceId: 1,
            sessionId: 1,
            workspaceName: "plurnkbot_ops",
            sessionName: "chat",
            loopId: 2,
            loopSeq: 2,
            op: "send",
            origin: "_plurnk",
            target: "acp://1001",
            uri: "log:///2/1/3/send",
            reply: {
                id: 203,
                coordinate: "2/1/3",
                completion: 200,
                at: Date.now(),
                excerpt: "Scheduled Watch reminder!",
                continued: false,
            },
        });

        await waitFor(() => sentMediaCalls.length === 3, "cold Watch attachment-only photo delivered");
        assert.equal(sentMediaCalls[2]!.chatId, "-100555");
        assert.equal(sentMediaCalls[2]!.options.kind, "photo");

        await waitFor(
            () => sentMessages.some((m) => m.chatId === "-100555" && m.text.includes('"coldStructured": true')),
            "cold Watch hasData structured JSON reply delivered",
        );
        await waitFor(
            () => sentMessages.some((m) => m.chatId === "1001" && m.text.includes("Scheduled Watch reminder!")),
            "cold Watch _plurnk scheduled acp://1001 DM delivered",
        );

        // 3f. Causal targetActor on elicitation/create (#695)
        const elicPromise = conn.client
            .request(methods.client.elicitation.create, {
                scope: "session",
                sessionId: "1#chat",
                mode: "form",
                message: "Pick branch:",
                requestedSchema: {
                    type: "object",
                    required: ["branch"],
                    properties: {
                        branch: { type: "string", enum: ["main", "rc"] },
                    },
                },
                _meta: {
                    plurnk: {
                        interaction: {
                            interactionId: 91,
                            sessionId: 1,
                            loopId: 1,
                            turnId: 1,
                            recipient: "acp://1001",
                            originMessageId: "50",
                            targetActor: { id: "1001", handle: "alice", name: "Alice" },
                            request: {
                                toolName: "question",
                                mode: "form",
                                message: "Pick branch:",
                                requestedSchema: {
                                    type: "object",
                                    required: ["branch"],
                                    properties: { branch: { type: "string", enum: ["main", "rc"] } },
                                },
                            },
                        },
                    },
                },
            })
            .catch(() => ({ action: "cancel" }));
        await waitFor(() => capturedElicitations.length === 1, "elicitation with targetActor captured");
        assert.deepEqual(capturedElicitations[0]!.targetActor, {
            id: "1001",
            handle: "alice",
            name: "Alice",
        });
        assert.equal(capturedElicitations[0]!.replyToMessageId, "50");
        capturedElicitations[0]!.cancel();
        await elicPromise;
    });
});
