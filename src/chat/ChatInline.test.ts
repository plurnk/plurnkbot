// {§plurnkbot-chat-bridge} {§plurnkbot-backend-seam}
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import TelegramAdapter from "../adapters/telegram/TelegramAdapter.ts";
import TelegramClient, { TELEGRAM_MAX_MESSAGE_LENGTH } from "../adapters/telegram/TelegramClient.ts";
import { fitMarkdownForTelegramHtml } from "../adapters/telegram/TelegramFormatting.ts";
import type {
    ChatAdapter,
    ChatCapabilities,
    ChatEditOptions,
    ChatInlineAnswerOptions,
    ChatInlineArticleResult,
    ChatInlineFitResult,
    ChatInteractionAnswerOptions,
    ChatMemberRole,
    ChatParticipant,
    ChatSendOptions,
    ChatSentMessage,
} from "./ChatAdapter.ts";
import ChatBridge, {
    INLINE_PENDING_CALLBACK_DATA,
    INLINE_SESSION_NAME,
    INLINE_SESSION_SYSTEM_PROMPT,
} from "./ChatBridge.ts";
import { SqliteChatStateStore } from "./ChatStateStore.ts";
import type {
    AcpBridgePort,
    PassiveStreamAppendRequest,
    PassiveStreamResult,
    PromptSessionReceipt,
    PromptSessionRequest,
} from "./PlurnkAcpBridge.ts";
import { buildWebSessionUrl, type PlurnkBackend, type ResolvedPlurnkService } from "./PlurnkBackend.ts";

class StubInlineAdapter implements ChatAdapter {
    readonly engine = "telegram";
    readonly botHandle = "plurnkbot";
    readonly capabilities: ChatCapabilities = {
        reactions: true,
        typing: true,
        inlineButtons: true,
        editMessage: true,
        threads: true,
        mediaDownload: true,
        maxMediaBytes: 1024 * 1024,
        inlineMode: true,
    };

    readonly inlineAnswers: Array<{
        readonly queryId: string;
        readonly results: readonly ChatInlineArticleResult[];
        readonly options?: ChatInlineAnswerOptions;
    }> = [];
    readonly inlineEdits: Array<{
        readonly inlineMessageId: string;
        readonly text: string;
        readonly options?: ChatEditOptions;
    }> = [];
    readonly interactionAnswers: Array<{
        readonly interactionId: string;
        readonly options?: ChatInteractionAnswerOptions;
    }> = [];
    readonly sentMessages: Array<{ readonly roomId: string; readonly text: string }> = [];

    async getMemberRole(_roomId: string, _userId: string): Promise<ChatMemberRole | null> {
        return "admin";
    }

    async listRoomAdmins(_roomId: string): Promise<readonly ChatParticipant[]> {
        return [];
    }

    async sendMessage(
        roomId: string,
        text: string,
        _options?: ChatSendOptions,
    ): Promise<string | null> {
        this.sentMessages.push({ roomId, text });
        return String(this.sentMessages.length);
    }

    async sendDirectMessage(
        userId: string,
        text: string,
        options?: ChatSendOptions,
    ): Promise<ChatSentMessage> {
        const messageId = await this.sendMessage(userId, text, options);
        return { roomId: userId, messageId };
    }

    async answerInteraction(
        interactionId: string,
        options?: ChatInteractionAnswerOptions,
    ): Promise<void> {
        this.interactionAnswers.push({ interactionId, options });
    }

    async answerInlineQuery(
        queryId: string,
        results: readonly ChatInlineArticleResult[],
        options?: ChatInlineAnswerOptions,
    ): Promise<void> {
        this.inlineAnswers.push({ queryId, results, options });
    }

    async editInlineMessage(
        inlineMessageId: string,
        text: string,
        options?: ChatEditOptions,
    ): Promise<void> {
        this.inlineEdits.push({ inlineMessageId, text, options });
    }

    fitInlineMessage(text: string, format: "plain" | "markdown" = "markdown"): ChatInlineFitResult {
        if (format === "plain") {
            if (text.length <= TELEGRAM_MAX_MESSAGE_LENGTH) {
                return { text, truncated: false };
            }
            return {
                text: `${text.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH - 3).trimEnd()}\n\n…`,
                truncated: true,
            };
        }
        const fitted = fitMarkdownForTelegramHtml(text, TELEGRAM_MAX_MESSAGE_LENGTH);
        return { text: fitted.markdown, truncated: fitted.truncated };
    }
}

class StubAcpBridge implements AcpBridgePort {
    readonly prompts: PromptSessionRequest[] = [];
    failNextPrompt: Error | null = null;

    async promptSession(request: PromptSessionRequest): Promise<PromptSessionReceipt> {
        if (this.failNextPrompt !== null) {
            const err = this.failNextPrompt;
            this.failNextPrompt = null;
            throw err;
        }
        this.prompts.push(request);
        return {
            messageId: request.messageId,
            loopId: this.prompts.length,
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

    async stopOwner(_ownerId: string): Promise<void> {}
    async stopAll(): Promise<void> {}
}

describe("Telegram inline mode formatting, transport, and ChatBridge orchestration", () => {
    it("{§plurnkbot-chat-bridge} fitMarkdownForTelegramHtml fits long fenced code and HTML-escaped text within 4,096 chars cleanly", () => {
        const longCode = `Here is the snippet:\n\`\`\`ts\n${"if (a < b && c > d) { console.log(a); }\n".repeat(140)}\`\`\``;
        const fitted = fitMarkdownForTelegramHtml(longCode, TELEGRAM_MAX_MESSAGE_LENGTH);
        assert.equal(fitted.truncated, true);
        assert.ok(fitted.html.length <= TELEGRAM_MAX_MESSAGE_LENGTH);
        assert.ok(fitted.html.endsWith("…"));
        assert.ok(
            fitted.html.includes("</pre>"),
            "truncated fenced code block must close <pre> cleanly",
        );
        const openPre = (fitted.html.match(/<pre>/gu) ?? []).length;
        const closePre = (fitted.html.match(/<\/pre>/gu) ?? []).length;
        assert.equal(openPre, closePre);

        const short = fitMarkdownForTelegramHtml("**hello** & <world>", TELEGRAM_MAX_MESSAGE_LENGTH);
        assert.equal(short.truncated, false);
        assert.equal(short.html, "<b>hello</b> &amp; &lt;world&gt;");
    });

    it("{§plurnkbot-chat-bridge} TelegramClient parses inline_query, chosen_inline_result, and inline callback_query and calls Bot API endpoints", async () => {
        const calls: Array<{ readonly method: string; readonly body: Record<string, unknown> }> = [];
        const fetchImpl: typeof globalThis.fetch = async (input, init) => {
            const url = new URL(String(input));
            const method = url.pathname.split("/").at(-1) ?? "";
            const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
            calls.push({ method, body });
            return new Response(JSON.stringify({ ok: true, result: true }), {
                status: 200,
                headers: { "Content-Type": "application/json" },
            });
        };
        const client = new TelegramClient({
            apiOrigin: "https://api.telegram.test",
            botToken: "123:secret",
            botHandle: "plurnkbot",
            publicOrigin: "https://plurnk.ai",
            fetchImpl,
        });
        const adapter = new TelegramAdapter({ telegram: client, botHandle: "plurnkbot" });

        await client.registerWebhook("https://plurnk.ai/webhooks/telegram");
        const setWebhookCall = calls.find((c) => c.method === "setWebhook");
        assert.ok(setWebhookCall !== undefined);
        assert.ok(
            Array.isArray(setWebhookCall.body.allowed_updates) &&
                setWebhookCall.body.allowed_updates.includes("inline_query") &&
                setWebhookCall.body.allowed_updates.includes("chosen_inline_result"),
        );

        const iqParsed = adapter.parseUpdate({
            update_id: 101,
            inline_query: {
                id: "iq_1",
                from: { id: 42, is_bot: false, first_name: "Ada", username: "ada" },
                query: "what is tcp?",
                offset: "",
                chat_type: "private",
            },
        });
        assert.equal(iqParsed.events.length, 1);
        assert.equal(iqParsed.events[0].kind, "inline_query");
        if (iqParsed.events[0].kind === "inline_query") {
            assert.equal(iqParsed.events[0].queryId, "iq_1");
            assert.equal(iqParsed.events[0].query, "what is tcp?");
            assert.equal(iqParsed.events[0].chatType, "private");
        }

        const chosenParsed = adapter.parseUpdate({
            update_id: 102,
            chosen_inline_result: {
                result_id: "ask_1",
                from: { id: 42, is_bot: false, first_name: "Ada", username: "ada" },
                inline_message_id: "inl_abc_123",
                query: "what is tcp?",
            },
        });
        assert.equal(chosenParsed.events.length, 1);
        assert.equal(chosenParsed.events[0].kind, "inline_chosen");
        if (chosenParsed.events[0].kind === "inline_chosen") {
            assert.equal(chosenParsed.events[0].inlineMessageId, "inl_abc_123");
            assert.equal(chosenParsed.events[0].query, "what is tcp?");
        }

        const cbParsed = adapter.parseUpdate({
            update_id: 103,
            callback_query: {
                id: "cb_inline_1",
                from: { id: 42, is_bot: false, first_name: "Ada" },
                inline_message_id: "inl_abc_123",
                data: INLINE_PENDING_CALLBACK_DATA,
            },
        });
        assert.equal(cbParsed.events[0].kind, "interaction");
        if (cbParsed.events[0].kind === "interaction") {
            assert.equal(cbParsed.events[0].inlineMessageId, "inl_abc_123");
            assert.equal(cbParsed.events[0].roomId, null);
        }

        await adapter.answerInlineQuery(
            "iq_1",
            [
                {
                    id: "ask_1",
                    title: "🐹 Ask Plurnk",
                    description: "what is tcp?",
                    messageText: "> 🐹 what is tcp?\n\n_Thinking…_",
                    format: "markdown",
                    buttons: [[{ text: "🐹 Thinking…", callbackData: INLINE_PENDING_CALLBACK_DATA }]],
                },
            ],
            { cacheTimeSec: 0, isPersonal: true },
        );
        const answerCall = calls.find((c) => c.method === "answerInlineQuery");
        assert.ok(answerCall !== undefined);
        assert.equal(answerCall.body.inline_query_id, "iq_1");
        assert.equal(answerCall.body.cache_time, 0);
        assert.equal(answerCall.body.is_personal, true);

        await adapter.editInlineMessage("inl_abc_123", "> 🐹 what is tcp?\n\n**TCP** is reliable.", {
            format: "markdown",
            buttons: [[{ text: "🐹 plurnk.ai", url: "https://plurnk.ai" }]],
        });
        const editCall = calls.find((c) => c.method === "editMessageText");
        assert.ok(editCall !== undefined);
        assert.equal(editCall.body.inline_message_id, "inl_abc_123");
        assert.equal(editCall.body.parse_mode, "HTML");
        assert.equal(
            editCall.body.text,
            "<blockquote>🐹 what is tcp?</blockquote>\n\n<b>TCP</b> is reliable.",
        );
    });

    it("{§plurnkbot-chat-bridge} ChatBridge handles inline_query without waking daemons/auth and completes chosen_inline_result with #inline policy and buttons", async (t) => {
        const store = await SqliteChatStateStore.open(":memory:");
        t.after(() => store.close());

        const adapter = new StubInlineAdapter();
        const acpBridge = new StubAcpBridge();
        let authCalls = 0;
        let serviceCalls = 0;
        let nowMs = 1_000_000;

        const backend: PlurnkBackend = {
            webHomeUrl: "https://plurnk.ai",
            async authorizeOwner(participant): Promise<string | null> {
                authCalls += 1;
                return participant.userId === "42" ? "owner_42" : null;
            },
            async ensureService(_ownerId: string): Promise<ResolvedPlurnkService> {
                serviceCalls += 1;
                return { origin: "http://127.0.0.1:1066" };
            },
            buildWebSessionUrl(workspaceId, sessionName) {
                return buildWebSessionUrl("https://plurnk.ai", workspaceId, sessionName);
            },
        };

        const bridge = new ChatBridge({
            botHandle: "plurnkbot",
            store,
            backend,
            adapter,
            acpBridge,
            now: () => nowMs,
        });

        const ada: ChatParticipant = {
            engine: "telegram",
            userId: "42",
            username: "ada",
            displayName: "Ada",
            isBot: false,
        };

        // 1. sender chat_type (inside bot's own DM) returns no inline cards
        await bridge.processEvent({
            kind: "inline_query",
            engine: "telegram",
            queryId: "iq_sender",
            sender: ada,
            query: "hello",
            offset: "",
            chatType: "sender",
        });
        assert.equal(adapter.inlineAnswers.at(-1)?.results.length, 0);

        // 2. empty query returns Open @plurnkbot button
        await bridge.processEvent({
            kind: "inline_query",
            engine: "telegram",
            queryId: "iq_empty",
            sender: ada,
            query: "   ",
            offset: "",
            chatType: "private",
        });
        assert.equal(adapter.inlineAnswers.at(-1)?.results.length, 0);
        assert.deepEqual(adapter.inlineAnswers.at(-1)?.options?.button, {
            text: "🐹 Open @plurnkbot",
            startParameter: "inline",
        });

        // 3. group chat_type clearly warns no group memory; private chat_type uses crisp title
        await bridge.processEvent({
            kind: "inline_query",
            engine: "telegram",
            queryId: "iq_group",
            sender: ada,
            query: "summarize rust lifetimes",
            offset: "",
            chatType: "supergroup",
        });
        assert.equal(
            adapter.inlineAnswers.at(-1)?.results[0]?.title,
            "🐹 Quick inline answer (no group memory)",
        );

        await bridge.processEvent({
            kind: "inline_query",
            engine: "telegram",
            queryId: "iq_private",
            sender: ada,
            query: "summarize rust lifetimes",
            offset: "",
            chatType: "private",
        });
        assert.equal(adapter.inlineAnswers.at(-1)?.results[0]?.title, "🐹 Ask Plurnk");

        // Zero auth / daemon wakes on all 4 inline_query events
        assert.equal(authCalls, 0);
        assert.equal(serviceCalls, 0);
        assert.equal(acpBridge.prompts.length, 0);

        // 4. Tapping the "Thinking…" placeholder button yields a clean toast
        await bridge.processEvent({
            kind: "interaction",
            engine: "telegram",
            interactionId: "cb_pending",
            actor: ada,
            roomId: null,
            messageId: null,
            inlineMessageId: "inl_1",
            threadId: null,
            data: INLINE_PENDING_CALLBACK_DATA,
        });
        assert.equal(adapter.interactionAnswers.at(-1)?.options?.text, "🐹 Plurnk is still thinking…");

        // 5. Unauthorized user in standalone mode gets a clean refusal edited into placeholder
        await bridge.processEvent({
            kind: "inline_chosen",
            engine: "telegram",
            resultId: "ask_unauth",
            sender: { ...ada, userId: "999", username: "stranger" },
            query: "secret?",
            inlineMessageId: "inl_unauth",
        });
        assert.ok(adapter.inlineEdits.at(-1)?.text.includes("private to its owner"));
        assert.deepEqual(adapter.inlineEdits.at(-1)?.options?.buttons, []);
        assert.equal(serviceCalls, 0);

        // 6. Authorized chosen_inline_result prompts personal #inline workspace (never a bound group!)
        await store.upsertWorkspace({
            ownerId: "owner_42",
            workspaceId: "plurnkbot_secret_group",
            label: "Secret Group",
            kind: "group",
            engine: "telegram",
            roomId: "-100123",
            active: true,
        });
        await store.setDmActiveWorkspace("owner_42", "plurnkbot_secret_group");

        await bridge.processEvent({
            kind: "inline_chosen",
            engine: "telegram",
            resultId: "ask_1",
            sender: ada,
            query: "summarize rust lifetimes",
            inlineMessageId: "inl_1",
        });
        assert.equal(acpBridge.prompts.length, 1);
        const prompt = acpBridge.prompts[0];
        assert.equal(prompt.workspaceId, "plurnkbot");
        assert.equal(prompt.sessionName, INLINE_SESSION_NAME);
        assert.equal(prompt.proposalPolicy, "reject");
        assert.equal(prompt.interactive, false);
        assert.equal(prompt.messageId, "inline:inl_1");
        assert.equal(prompt.systemPrompt, INLINE_SESSION_SYSTEM_PROMPT);

        // Intermediate send updates progress while keeping Thinking button (throttled)
        nowMs += 2000;
        await bridge.deliverAcpReply({
            ownerId: "owner_42",
            workspaceId: "plurnkbot",
            sessionName: INLINE_SESSION_NAME,
            text: "Drafting summary…",
            op: "send",
            replyToMessageId: "inline:inl_1",
        });
        assert.equal(adapter.inlineEdits.at(-1)?.inlineMessageId, "inl_1");
        assert.deepEqual(adapter.inlineEdits.at(-1)?.options?.buttons, [
            [{ text: "🐹 Thinking…", callbackData: INLINE_PENDING_CALLBACK_DATA }],
        ]);

        // Terminal done replaces button with website CTA
        await bridge.deliverAcpReply({
            ownerId: "owner_42",
            workspaceId: "plurnkbot",
            sessionName: INLINE_SESSION_NAME,
            text: "Lifetimes prove references never outlive their owners at compile time.",
            op: "done",
            replyToMessageId: "inline:inl_1",
        });
        const finalEdit = adapter.inlineEdits.at(-1);
        assert.equal(finalEdit?.inlineMessageId, "inl_1");
        assert.equal(
            finalEdit?.text,
            "> 🐹 summarize rust lifetimes\n\nLifetimes prove references never outlive their owners at compile time.",
        );
        assert.deepEqual(finalEdit?.options?.buttons, [
            [{ text: "🐹 plurnk.ai", url: "https://plurnk.ai" }],
        ]);

        // 7. Prompt dispatch failure edits placeholder cleanly instead of hanging
        acpBridge.failNextPrompt = new Error("upstream unavailable");
        await bridge.processEvent({
            kind: "inline_chosen",
            engine: "telegram",
            resultId: "ask_err",
            sender: ada,
            query: "will this fail?",
            inlineMessageId: "inl_err",
        });
        assert.ok(adapter.inlineEdits.at(-1)?.inlineMessageId === "inl_err");
        assert.ok(adapter.inlineEdits.at(-1)?.text.includes("Could not reach Plurnk"));
    });
});
