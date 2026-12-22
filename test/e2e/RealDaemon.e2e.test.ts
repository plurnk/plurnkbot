// {§plurnkbot-chat-bridge} {§plurnkbot-mcp} {§plurnkbot-runner}
// Tier A real-daemon contract E2E: real plurnk-service child process + real Plurnkbot
// (TelegramPoller, TelegramClient, TelegramAdapter, ChatBridge, PlurnkAcpBridge, NotificationsClient,
// PlurnkbotMcpServer) + loopback Fake Telegram Bot API + deterministic OpenAI SSE server.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { describe, it } from "node:test";
import { PlurnkAcpClient } from "@plurnk/plurnk-acp/client";
import {
    PlurnkAcpBridge,
    Plurnkbot,
    readConfig,
    type DiagnosticEvent,
    type McpToolInvocationContext,
} from "../../src/index.ts";
import {
    bootRealPlurnkService,
    flattenChatMessages,
    getFreePort,
    resolvePlurnkServiceCommand,
    startFakeTelegramServer,
    startScriptedOpenAiServer,
    waitFor,
    type ScriptedTurnOutput,
} from "./harness.ts";

// Valid minimal 1x1 PNG bytes for real media download / MCP resource verification
const TINY_PNG = Buffer.from(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO7+X8sAAAAASUVORK5CYII=",
    "base64",
);

describe("{§plurnkbot-chat-bridge} {§plurnkbot-mcp} Real-daemon E2E contract suite", () => {
    it("{§plurnkbot-chat-bridge} {§plurnkbot-mcp} {§plurnkbot-runner} verifies transcript tail reads, 1:1 reply threading, MCP readOnlyHint vs proposal gates, DM elicitations, and lazy/native media end-to-end", async (t) => {
        const fakeTg = await startFakeTelegramServer({
            botToken: "987654:e2e-real-daemon-token",
            botHandle: "plurnkbot",
            botId: 999000,
            canReadAllGroupMessages: true,
        });
        t.after(() => fakeTg.close());

        const scriptedTurns: Array<
            (req: { index: number; text: string }) => ScriptedTurnOutput
        > = [];
        const llm = await startScriptedOpenAiServer((req) => {
            const next = scriptedTurns.shift();
            if (!next) {
                return {
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "done",
                            arguments: { text: "Unexpected extra LLM turn." },
                        },
                    ],
                };
            }
            return next({ index: req.index, text: flattenChatMessages(req.messages) });
        });
        t.after(() => llm.close());

        const svcPort = await getFreePort();
        const diagnostics: DiagnosticEvent[] = [];
        const mcpInvocations: McpToolInvocationContext[] = [];
        const config = readConfig({
            ...process.env,
            PLURNK_URL: `http://127.0.0.1:${svcPort}`,
            PLURNK_PUBLIC_URL: "https://web.example.test",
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
            PLURNKBOT_TYPING_INITIAL_DELAY_MS: "0",
            PLURNKBOT_DELETE_BATCH_MS: "0",
            PLURNKBOT_WAKE_DEBOUNCE_MS: "40",
            PLURNKBOT_STREAM_BATCH_MS: "100",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_STOP_TIMEOUT_MS: "5000",
            TELEGRAM_BOT_TOKEN: fakeTg.botToken,
            PLURNKBOT_MCP_TOKEN: "e2e-real-mcp-secret",
        });

        const bot = new Plurnkbot({
            config,
            onDiagnostic: (ev) => {
                diagnostics.push(ev);
            },
            onMcpToolInvoked: (ctx) => {
                mcpInvocations.push(ctx);
            },
        });
        const started = await bot.start();
        t.after(() => bot.stop());
        assert.equal(started.botHandle, "plurnkbot");
        assert.ok(started.mcpUrl !== null);
        assert.equal(fakeTg.menuButtons.length, 1, "HTTPS PLURNK_PUBLIC_URL must register DM Mini App menu button once");
        assert.equal(fakeTg.menuButtons[0].chatId, null, "default menu button must be bot-wide DM scope");
        assert.deepEqual(fakeTg.menuButtons[0].menuButton, {
            type: "web_app",
            text: "Open Plurnk",
            web_app: { url: "https://web.example.test" },
        });

        const svc = await bootRealPlurnkService({
            port: svcPort,
            env: {
                OPENAI_BASE_URL: llm.baseUrl,
                OPENAI_API_KEY: "scripted-e2e-key",
                PLURNK_MODEL_e2e: `openai/${llm.modelId}`,
                PLURNK_PROVIDERS_EFFORT_E2E: "off",
                PLURNK_MODEL: "e2e",
                PLURNK_SERVICE_PROPOSALS: "accept",
                PLURNK_MCP_WORKSPACE_TRANSPORTS: "streamable-http",
                PLURNK_MCP_PUBLIC_ONLY: "1",
                PLURNK_MCP_plurnkbot: JSON.stringify({
                    type: "streamable-http",
                    url: started.mcpUrl,
                    headers: {
                        "X-Plurnk-Workspace": "${PLURNK_WORKSPACE}",
                        Authorization: "Bearer e2e-real-mcp-secret",
                    },
                }),
            },
        });
        t.after(() => svc.stop());

        try {
        const groupChatId = -100777888;
        const alice = { id: 1001, is_bot: false, first_name: "Alice", username: "alice" };
        const bob = { id: 2002, is_bot: false, first_name: "Bob", username: "bob" };
        const groupChat = { id: groupChatId, type: "supergroup", title: "Release Ops" };
        fakeTg.roles.set(`${groupChatId}:1001`, "creator");
        fakeTg.roles.set(`${groupChatId}:2002`, "member");

        // ------------------------------------------------------------------
        // Scenario 1: Group join + silent chatter hoovering + wake transcript tail read
        //             + plurnk.send progress + plurnk.done 1:1 reply threading + zero duplicates
        // ------------------------------------------------------------------
        fakeTg.pushUpdate({
            my_chat_member: {
                chat: groupChat,
                from: alice,
                date: 1_764_547_200,
                old_chat_member: { status: "left", user: { id: fakeTg.botId, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" } },
                new_chat_member: { status: "member", user: { id: fakeTg.botId, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" } },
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

        // Register a photo file for Bob's untagged message to verify zero eager download on chatter
        fakeTg.files.set("photo-bob-1", { filePath: "photos/bob-board.png", bytes: TINY_PNG });

        // Bob sends 2 untagged messages (one with a photo) -> MUST NOT wake LLM or download bytes!
        const msgDateSec = Math.floor(Date.now() / 1000);
        fakeTg.pushUpdate({
            message: {
                message_id: 10,
                from: bob,
                chat: groupChat,
                date: msgDateSec,
                text: "The staging deploy hash is 9f3c2a1 and redis cert rotates tonight.",
            },
        });
        fakeTg.pushUpdate({
            message: {
                message_id: 11,
                from: bob,
                chat: groupChat,
                date: msgDateSec + 1,
                caption: "Whiteboard snapshot",
                photo: [{ file_id: "photo-bob-1", file_unique_id: "u1", width: 1, height: 1, file_size: TINY_PNG.byteLength }],
            },
        });
        await new Promise((r) => setTimeout(r, 250));
        assert.equal(llm.requests.length, 0, "untagged group chatter must never invoke LLM");
        assert.equal(fakeTg.downloadedFiles.length, 0, "untagged group media must never download eagerly");

        // Script Scenario 1 LLM turns:
        // Turn 0: discover Passive Stream URI (telegram:///chat.jsonl) surfaced natively by plurnk-service
        //         (Turn-0 FIND + coalesced env-delta) and call plurnk.read with tail range "-5,-1"
        //         AND assert Bob's chatter text was NOT stuffed into Alice's waking prompt!
        // Turn 1: verify Bob's JSONL transcript lines + lazy MCP URI arrived in tool receipt,
        //         then call plurnk.send (progress) + plurnk.done (final answer).
        let discoveredTranscriptUri: string | null = null;
        let discoveredLazyMediaUri: string | null = null;
        scriptedTurns.push(
            ({ text }) => {
                const passiveReadIdx = text.indexOf("/read (telegram:///chat.jsonl)");
                assert.ok(
                    passiveReadIdx > 0,
                    `expected native _plurnk READ observation of telegram:///chat.jsonl on Turn 0, got:\n${text}`,
                );
                assert.ok(
                    !text.slice(0, passiveReadIdx).includes("9f3c2a1"),
                    "third-party untrusted group chatter must NOT be stuffed into Alice's waking send prompt",
                );
                assert.ok(
                    text.slice(passiveReadIdx).includes("9f3c2a1"),
                    "plurnk-service@12.3.0 must surface Bob's passive chatter natively in the trailing passive-stream READ window",
                );
                assert.ok(
                    !text.includes("Transcript: session://"),
                    "waking prompt must not emit synthetic session:// transcript headers",
                );
                const match = /(telegram:\/\/\/chat\.jsonl)/u.exec(text);
                assert.ok(
                    match !== null,
                    `expected native Passive Stream URI telegram:///chat.jsonl in context, got:\n${text}`,
                );
                discoveredTranscriptUri = match[1];
                return {
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "read",
                            arguments: { path: discoveredTranscriptUri, range: "-5,-1" },
                        },
                    ],
                };
            },
            ({ text }) => {
                assert.ok(
                    text.includes("9f3c2a1"),
                    `expected Bob's deploy hash in plurnk.read transcript receipt, got:\n${text}`,
                );
                const mediaMatch = /(plurnkbot:\/\/\/resources\/chat%3A%2F%2Fmedia%2F11[^\s"\\]*)/u.exec(text);
                assert.ok(mediaMatch !== null, `expected lazy MCP media URI in transcript receipt, got:\n${text}`);
                discoveredLazyMediaUri = mediaMatch[1];
                return {
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "send",
                            arguments: { text: "Checked the room transcript..." },
                        },
                        {
                            server: "plurnk",
                            tool: "done",
                            arguments: { text: "Bob reported staging deploy hash `9f3c2a1`." },
                        },
                    ],
                };
            },
        );

        // Alice wakes @plurnkbot
        fakeTg.pushUpdate({
            message: {
                message_id: 12,
                from: alice,
                chat: groupChat,
                date: msgDateSec + 2,
                text: "@plurnkbot what deploy hash did Bob mention?",
                entities: [{ type: "mention", offset: 0, length: 10 }],
            },
        });

        await waitFor(
            () => fakeTg.sentMessages.some((m) => m.chatId === String(groupChatId) && m.text.includes("9f3c2a1")),
            "Scenario 1 final reply in group",
        );
        // Wait briefly to confirm Watch session/replied does NOT double-deliver
        await new Promise((r) => setTimeout(r, 300));

        assert.ok(
            fakeTg.reactions.some((r) => r.chatId === String(groupChatId) && r.messageId === 12 && r.emoji === "👀"),
            "must react with 👀 on group wake",
        );
        assert.ok(
            fakeTg.chatActions.some((a) => a.chatId === String(groupChatId) && a.action === "typing"),
            "must send typing heartbeat",
        );
        const progressReplies = fakeTg.sentMessages.filter(
            (m) => m.chatId === String(groupChatId) && m.text.includes("Checked the room transcript"),
        );
        const finalReplies = fakeTg.sentMessages.filter(
            (m) => m.chatId === String(groupChatId) && m.text.includes("9f3c2a1"),
        );
        assert.equal(progressReplies.length, 1, "intermediate plurnk.send must deliver exactly once");
        assert.equal(finalReplies.length, 1, "terminal plurnk.done must deliver exactly once (zero Watch dup)");
        assert.equal(progressReplies[0].replyToMessageId, 12, "progress reply must thread 1:1 to waking message");
        assert.equal(finalReplies[0].replyToMessageId, 12, "final reply must thread 1:1 to waking message");
        assert.ok(finalReplies[0].text.includes("<code>9f3c2a1</code>"), "Markdown code span must render to Telegram HTML");

        // ------------------------------------------------------------------
        // Scenario 2: Real MCP round-trip (room_info readOnlyHint=true zero friction,
        //             lazy media resource read, AND gated send_message -> owner DM Approve)
        // ------------------------------------------------------------------
        assert.ok(discoveredLazyMediaUri !== null);
        const lazyUri = discoveredLazyMediaUri;
        const sentBeforeScenario2 = fakeTg.sentMessages.length;

        scriptedTurns.push(
            // Turn 0: read-only MCP room_info + lazy MCP media resource read (BOTH zero proposal friction!)
            () => ({
                toolCalls: [
                    { server: "plurnkbot", tool: "room_info", arguments: {} },
                    { server: "plurnk", tool: "read", arguments: { path: lazyUri } },
                ],
            }),
            // Turn 1: verify real room_info JSON + downloaded media, then invoke gated plurnkbot.send_message
            ({ text }) => {
                assert.ok(text.includes("Release Ops"), `expected room_info title in receipt, got:\n${text}`);
                assert.ok(text.includes(String(groupChatId)), `expected chatId in room_info receipt`);
                return {
                    toolCalls: [
                        {
                            server: "plurnkbot",
                            tool: "send_message",
                            arguments: { text: "Approved MCP broadcast!" },
                        },
                    ],
                };
            },
            // Turn 2: finish after owner approves MCP send_message
            ({ text }) => {
                assert.ok(text.includes("sent") || text.includes("messageId"), `expected send_message receipt, got:\n${text}`);
                return {
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "done",
                            arguments: { text: "MCP broadcast completed after approval." },
                        },
                    ],
                };
            },
        );

        fakeTg.pushUpdate({
            message: {
                message_id: 20,
                from: alice,
                chat: groupChat,
                date: msgDateSec + 10,
                text: "@plurnkbot inspect the room, read Bob's whiteboard photo, and post an announcement",
                entities: [{ type: "mention", offset: 0, length: 10 }],
            },
        });

        // Wait for the real session/requestPermission card to arrive in Alice's private DM!
        await waitFor(
            () =>
                fakeTg.sentMessages
                    .slice(sentBeforeScenario2)
                    .some((m) => m.chatId === "1001" && m.inlineKeyboard !== null) &&
                bot.chatBridge.hasPendingInteraction("1001"),
            "owner DM proposal card for gated plurnkbot.send_message",
        );
        // Verify lazy media was actually downloaded via HTTP getFile + /file/bot...
        assert.ok(
            fakeTg.downloadedFiles.includes("photos/bob-board.png"),
            "lazy MCP resource read must download Bob's photo on demand over HTTP",
        );

        // Verify group received ONLY a neutral button-free placeholder (no Approve buttons in group!)
        await waitFor(
            () =>
                fakeTg.sentMessages
                    .slice(sentBeforeScenario2)
                    .some((m) => m.chatId === String(groupChatId) && m.text.includes("Waiting for owner approval")),
            "neutral group approval placeholder",
        );
        const groupPlaceholder = fakeTg.sentMessages
            .slice(sentBeforeScenario2)
            .find((m) => m.chatId === String(groupChatId) && m.text.includes("Waiting for owner approval"))!;
        assert.equal(groupPlaceholder.inlineKeyboard, null, "group placeholder must have zero buttons");

        const dmProposalCard = fakeTg.sentMessages
            .slice(sentBeforeScenario2)
            .find((m) => m.chatId === "1001" && m.inlineKeyboard !== null)!;
        const buttons = dmProposalCard.inlineKeyboard!.flat();
        const approveBtn = buttons.find((b) => b.text.includes("Approve"));
        assert.ok(approveBtn?.callback_data, "DM proposal card must include Approve button");
        assert.ok(
            buttons.some((b) => typeof b.url === "string" && b.url.startsWith("https://web.example.test/")),
            "HTTPS PLURNK_PUBLIC_URL must render Review in Web button",
        );

        // Non-owner Bob attempts to forge the callback_data -> rejected!
        fakeTg.pushUpdate({
            callback_query: {
                id: "cb-bob-forged",
                from: bob,
                message: {
                    message_id: dmProposalCard.messageId,
                    chat: { id: 1001, type: "private" },
                },
                data: approveBtn.callback_data,
            },
        });
        await waitFor(
            () => fakeTg.callbackAnswers.some((a) => a.callbackQueryId === "cb-bob-forged"),
            "Bob forged callback rejection",
        );
        assert.equal(
            fakeTg.callbackAnswers.find((a) => a.callbackQueryId === "cb-bob-forged")?.showAlert,
            true,
        );

        // Owner Alice taps Approve -> executes real MCP send_message + collapses cards + finishes turn
        fakeTg.pushUpdate({
            callback_query: {
                id: "cb-alice-approve",
                from: alice,
                message: {
                    message_id: dmProposalCard.messageId,
                    chat: { id: 1001, type: "private" },
                },
                data: approveBtn.callback_data,
            },
        });

        await waitFor(
            () => fakeTg.sentMessages.some((m) => m.chatId === String(groupChatId) && m.text.includes("Approved MCP broadcast!")),
            "approved MCP send_message delivery",
        );
        await waitFor(
            () => fakeTg.sentMessages.some((m) => m.chatId === String(groupChatId) && m.text.includes("MCP broadcast completed after approval.")),
            "Scenario 2 terminal done reply",
        );
        await waitFor(
            () => fakeTg.editedMessages.some((e) => e.messageId === dmProposalCard.messageId),
            "DM proposal card collapse edit",
        );
        assert.equal(bot.chatBridge.hasPendingInteraction("1001"), false);
        const roomInfoCall = mcpInvocations.find((c) => c.toolName === "room_info");
        assert.ok(roomInfoCall !== undefined, "expected room_info MCP invocation telemetry");
        assert.deepEqual(
            roomInfoCall.plurnkActors,
            [{ id: "1001", handle: "alice", name: "Alice" }],
            "real plurnk-service v14.1 must stamp unforgeable params._meta.plurnkActors on outbound MCP tools/call",
        );

        // ------------------------------------------------------------------
        // Scenario 3: Real owner-DM plurnk.question -> real ACP elicitation/create
        //             -> inline button selection -> completes cleanly
        // ------------------------------------------------------------------
        const sentBeforeScenario3 = fakeTg.sentMessages.length;
        scriptedTurns.push(
            () => ({
                toolCalls: [
                    {
                        server: "plurnk",
                        tool: "question",
                        arguments: {
                            text: "Which environment should I deploy?",
                            options: ["staging", "production"],
                        },
                    },
                    {
                        server: "plurnk",
                        tool: "wait",
                        arguments: { text: "Waiting for environment choice." },
                    },
                ],
            }),
            ({ text }) => {
                assert.ok(text.includes("staging"), `expected Alice's 'staging' elicitation answer, got:\n${text}`);
                return {
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "done",
                            arguments: { text: "Deployed cleanly to staging." },
                        },
                    ],
                };
            },
        );

        fakeTg.pushUpdate({
            message: {
                message_id: 30,
                from: alice,
                chat: { id: 1001, type: "private" },
                date: msgDateSec + 20,
                text: "Please deploy now",
            },
        });

        await waitFor(
            () =>
                fakeTg.sentMessages
                    .slice(sentBeforeScenario3)
                    .some(
                        (m) =>
                            m.chatId === "1001" &&
                            m.text.includes("Which environment") &&
                            m.inlineKeyboard !== null,
                    ) && bot.chatBridge.hasPendingInteraction("1001"),
            "real DM elicitation card from plurnk.question",
        );

        const elicCard = fakeTg.sentMessages
            .slice(sentBeforeScenario3)
            .find((m) => m.chatId === "1001" && m.text.includes("Which environment"))!;
        const stagingBtn = elicCard.inlineKeyboard!.flat().find((b) => b.text.includes("staging"));
        assert.ok(stagingBtn?.callback_data, "elicitation card must expose 'staging' button");

        fakeTg.pushUpdate({
            callback_query: {
                id: "cb-elic-staging",
                from: alice,
                message: {
                    message_id: elicCard.messageId,
                    chat: { id: 1001, type: "private" },
                },
                data: stagingBtn.callback_data,
            },
        });

        await waitFor(
            () =>
                fakeTg.sentMessages
                    .slice(sentBeforeScenario3)
                    .some((m) => m.chatId === "1001" && m.text.includes("Deployed cleanly to staging.")),
            "Scenario 3 terminal done reply after elicitation",
        );
        assert.equal(bot.chatBridge.hasPendingInteraction("1001"), false);

        // ------------------------------------------------------------------
        // Scenario 4: Real DM photo attachment -> native ACP v2 staging
        // ------------------------------------------------------------------
        fakeTg.files.set("photo-alice-dm", { filePath: "photos/alice-receipt.png", bytes: TINY_PNG });
        const sentBeforeScenario4 = fakeTg.sentMessages.length;
        scriptedTurns.push(({ text }) => {
            assert.ok(
                text.includes("attachments/") || text.includes("<image_url>") || text.includes("image"),
                `expected staged attachment reference or image block in LLM request, got:\n${text}`,
            );
            return {
                toolCalls: [
                    {
                        server: "plurnk",
                        tool: "done",
                        arguments: { text: "Received your screenshot." },
                    },
                ],
            };
        });

        fakeTg.pushUpdate({
            message: {
                message_id: 40,
                from: alice,
                chat: { id: 1001, type: "private" },
                date: msgDateSec + 30,
                caption: "Look at this screenshot",
                photo: [
                    {
                        file_id: "photo-alice-dm",
                        file_unique_id: "u-dm-1",
                        width: 1,
                        height: 1,
                        file_size: TINY_PNG.byteLength,
                    },
                ],
            },
        });

        await waitFor(
            () =>
                fakeTg.sentMessages
                    .slice(sentBeforeScenario4)
                    .some((m) => m.chatId === "1001" && m.text.includes("Received your screenshot.")),
            "Scenario 4 DM media reply",
        );
        assert.ok(
            fakeTg.downloadedFiles.includes("photos/alice-receipt.png"),
            "DM photo must download over HTTP and forward via ACP v2",
        );

        // ------------------------------------------------------------------
        // Scenario 5: Real DM /storage domain storage buckets + quiescent session.reference.read
        // ------------------------------------------------------------------
        const sentBeforeScenario5 = fakeTg.sentMessages.length;
        fakeTg.pushUpdate({
            message: {
                message_id: 41,
                from: alice,
                chat: { id: 1001, type: "private" },
                date: msgDateSec + 35,
                text: "/storage",
            },
        });
        await waitFor(
            () =>
                fakeTg.sentMessages
                    .slice(sentBeforeScenario5)
                    .some(
                        (m) =>
                            m.chatId === "1001" &&
                            m.text.includes("Storage:") &&
                            m.text.includes("Files ") &&
                            m.text.includes("Extended ") &&
                            m.text.includes("Sessions ") &&
                            m.text.includes("Other ") &&
                            !m.text.includes("/storage reclaim"),
                    ),
            "Scenario 5 real /storage domain breakdown",
        );

        // Verify real plurnk-service recorded the room's external session.reference on ensureSession
        const acpCheckBridge = new PlurnkAcpBridge({ onReply: () => undefined });
        t.after(() => acpCheckBridge.stopAll());
        const boundRoomRef = await acpCheckBridge.readSessionReference({
            ownerId: "1001",
            origin: svc.origin,
            namespace: "telegram",
            reference: String(groupChatId),
        });
        assert.ok(
            boundRoomRef !== null && boundRoomRef.workspaceId > 0 && boundRoomRef.sessionId > 0,
            `expected external session.reference for telegram:${groupChatId}, got ${JSON.stringify(boundRoomRef)}`,
        );
        await acpCheckBridge.stopAll();

        // ------------------------------------------------------------------
        // Scenario 6: Inline Mode (@plurnkbot <query>) — zero-wake inline_query,
        //             standard ACP v2 systemPrompt -> session://inline/AGENTS.md in system-policy,
        //             editMessageText(inline_message_id), website button, and safe 4,096-char truncation
        // ------------------------------------------------------------------
        const llmCountBeforeInlineQuery = llm.requests.length;
        fakeTg.pushUpdate({
            inline_query: {
                id: "iq-e2e-group",
                from: alice,
                query: "Explain quicksort in one line",
                offset: "",
                chat_type: "supergroup",
            },
        });
        await waitFor(
            () => fakeTg.inlineAnswers.some((a) => a.inlineQueryId === "iq-e2e-group"),
            "Scenario 6 inline_query answer",
        );
        const groupInlineAnswer = fakeTg.inlineAnswers.find(
            (a) => a.inlineQueryId === "iq-e2e-group",
        );
        assert.ok(groupInlineAnswer !== undefined);
        assert.equal(groupInlineAnswer.cacheTime, 0);
        assert.equal(groupInlineAnswer.isPersonal, true);
        assert.equal(groupInlineAnswer.results.length, 1);
        assert.equal(
            groupInlineAnswer.results[0]?.title,
            "🐹 Quick inline answer (no group memory)",
        );
        assert.equal(
            llm.requests.length,
            llmCountBeforeInlineQuery,
            "inline_query must NEVER wake the LLM",
        );

        let inlinePacketSystemText = "";
        scriptedTurns.push((req) => {
            inlinePacketSystemText = req.text;
            return {
                toolCalls: [
                    {
                        server: "plurnk",
                        tool: "done",
                        arguments: {
                            text: "Quicksort partitions around a pivot and recursively sorts both sides in O(n log n) average time.",
                        },
                    },
                ],
                finishReason: "tool_calls",
            };
        });

        const editsBeforeInline = fakeTg.editedMessages.length;
        fakeTg.pushUpdate({
            chosen_inline_result: {
                result_id: String(groupInlineAnswer.results[0]?.id ?? "ask_1"),
                from: alice,
                inline_message_id: "inl_msg_e2e_1",
                query: "Explain quicksort in one line",
            },
        });

        await waitFor(
            () =>
                fakeTg.editedMessages
                    .slice(editsBeforeInline)
                    .some(
                        (e) =>
                            e.inlineMessageId === "inl_msg_e2e_1" &&
                            e.text.includes("Quicksort partitions around a pivot"),
                    ),
            "Scenario 6 inline editMessageText completion",
        );
        const inlineFinalEdit = fakeTg.editedMessages
            .slice(editsBeforeInline)
            .find((e) => e.inlineMessageId === "inl_msg_e2e_1");
        assert.ok(inlineFinalEdit !== undefined);
        assert.equal(inlineFinalEdit.parseMode, "HTML");
        assert.ok(
            inlineFinalEdit.text.includes("<blockquote>🐹 Explain quicksort in one line</blockquote>"),
            `inline reply must preserve echoed prompt blockquote: ${inlineFinalEdit.text}`,
        );
        assert.deepEqual(inlineFinalEdit.inlineKeyboard, [
            [{ text: "🐹 web.example.test", url: "https://web.example.test" }],
        ]);
        assert.ok(
            inlinePacketSystemText.includes("4,096-character hard limit"),
            `real plurnk-service packet must include session://inline/AGENTS.md system-policy hint: ${inlinePacketSystemText.slice(0, 800)}`,
        );

        // Long inline reply (> 4,096 chars) must truncate safely without severing HTML tags and link to #inline
        const longInlineBody = `${"Alpha beta gamma delta epsilon. ".repeat(160)}\`\`\`ts\nconst x = 1 < 2 && 3 > 2;\n\`\`\``;
        scriptedTurns.push(() => ({
            toolCalls: [
                {
                    server: "plurnk",
                    tool: "done",
                    arguments: { text: longInlineBody },
                },
            ],
            finishReason: "tool_calls",
        }));
        const editsBeforeTruncated = fakeTg.editedMessages.length;
        fakeTg.pushUpdate({
            chosen_inline_result: {
                result_id: "ask_long",
                from: alice,
                inline_message_id: "inl_msg_e2e_long",
                query: "Write a long answer",
            },
        });
        await waitFor(
            () =>
                fakeTg.editedMessages
                    .slice(editsBeforeTruncated)
                    .some((e) => e.inlineMessageId === "inl_msg_e2e_long"),
            "Scenario 6 truncated inline reply",
        );
        const truncatedEdit = fakeTg.editedMessages
            .slice(editsBeforeTruncated)
            .find((e) => e.inlineMessageId === "inl_msg_e2e_long");
        assert.ok(truncatedEdit !== undefined);
        assert.ok(
            truncatedEdit.text.length <= 4096,
            `truncated inline HTML length must be <= 4096, got ${truncatedEdit.text.length}`,
        );
        assert.ok(truncatedEdit.text.endsWith("…"), "truncated inline reply must end with ellipsis");
        assert.deepEqual(truncatedEdit.inlineKeyboard, [
            [
                {
                    text: "🐹 Full reply · web.example.test",
                    url: "https://web.example.test/~/plurnkbot#inline",
                },
            ],
        ]);

        // ------------------------------------------------------------------
        // Scenario 7: Dynamic tools/list + live my_chat_member MCP catalog refresh
        //             + 🔓 Always (allow_always) standing approval + broadcast channel DM notice
        // ------------------------------------------------------------------
        // First read mcp:///plurnkbot.md BEFORE promotion (bot is a regular non-admin member):
        // must advertise send_message/react/room_info and MUST NOT advertise delete_message or promote_member!
        let catalogBeforePromote = "";
        scriptedTurns.push(
            () => ({
                toolCalls: [
                    {
                        server: "plurnk",
                        tool: "read",
                        arguments: { path: "mcp:///plurnkbot.md" },
                    },
                ],
            }),
            ({ text }) => {
                catalogBeforePromote = text;
                return {
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "done",
                            arguments: { text: "Checked non-admin catalog." },
                        },
                    ],
                };
            },
        );
        fakeTg.pushUpdate({
            message: {
                message_id: 89,
                from: alice,
                chat: groupChat,
                date: Math.floor(Date.now() / 1000),
                text: "@plurnkbot check non-admin tools",
                entities: [{ type: "mention", offset: 0, length: 10 }],
            },
        });
        await waitFor(
            () =>
                fakeTg.sentMessages.some(
                    (m) =>
                        m.chatId === String(groupChatId) &&
                        m.text.includes("Checked non-admin catalog."),
                ),
            "Scenario 7 pre-promotion catalog read",
        );
        assert.ok(
            catalogBeforePromote.includes("send_message") &&
                !catalogBeforePromote.includes("delete_message") &&
                !catalogBeforePromote.includes("promote_member"),
            `non-admin room mcp:///plurnkbot.md must omit delete_message & promote_member, got:\n${catalogBeforePromote.slice(-1200)}`,
        );

        // Promote @plurnkbot in groupChat with ONLY can_delete_messages: true -> triggers workspace.mcp.{disable,enable}
        fakeTg.botAdminRights.set(String(groupChatId), { can_delete_messages: true });
        fakeTg.pushUpdate({
            my_chat_member: {
                chat: groupChat,
                from: alice,
                date: Math.floor(Date.now() / 1000),
                old_chat_member: {
                    status: "member",
                    user: { id: fakeTg.botId, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" },
                },
                new_chat_member: {
                    status: "administrator",
                    user: { id: fakeTg.botId, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" },
                    can_delete_messages: true,
                },
            },
        });
        await new Promise((r) => setTimeout(r, 400));

        // First delete_message call: read refreshed mcp:///plurnkbot.md AND invoke gated delete_message!
        const dmCountBeforeAllowAlways = fakeTg.sentMessages.filter((m) => m.chatId === "1001").length;
        let catalogAfterPromote = "";
        let deleteReceiptText = "";
        scriptedTurns.push(
            () => ({
                toolCalls: [
                    {
                        server: "plurnk",
                        tool: "read",
                        arguments: { path: "mcp:///plurnkbot.md" },
                    },
                ],
            }),
            ({ text }) => {
                catalogAfterPromote = text;
                return {
                    toolCalls: [
                        {
                            server: "plurnkbot",
                            tool: "delete_message",
                            arguments: { messageId: "10" },
                        },
                    ],
                };
            },
            ({ text }) => {
                deleteReceiptText = text;
                return {
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "done",
                            arguments: { text: "Deleted message #10." },
                        },
                    ],
                };
            },
        );
        fakeTg.pushUpdate({
            message: {
                message_id: 90,
                from: alice,
                chat: groupChat,
                date: Math.floor(Date.now() / 1000),
                text: "@plurnkbot delete message 10",
                entities: [{ type: "mention", offset: 0, length: 10 }],
            },
        });
        await waitFor(
            () =>
                fakeTg.sentMessages
                    .slice(dmCountBeforeAllowAlways)
                    .some(
                        (m) =>
                            m.chatId === "1001" &&
                            m.inlineKeyboard !== null &&
                            m.inlineKeyboard[0].some((b) => b.callback_data?.startsWith("prop:aa:")),
                    ),
            "DM proposal card with 🔓 Always button",
        );
        const allowAlwaysCard = fakeTg.sentMessages
            .slice(dmCountBeforeAllowAlways)
            .find(
                (m) =>
                    m.chatId === "1001" &&
                    m.inlineKeyboard !== null &&
                    m.inlineKeyboard[0].some((b) => b.callback_data?.startsWith("prop:aa:")),
            )!;
        const allowAlwaysBtn = allowAlwaysCard.inlineKeyboard![0].find((b) =>
            b.callback_data?.startsWith("prop:aa:"),
        )!;
        fakeTg.pushUpdate({
            callback_query: {
                id: "cb_allow_always_1",
                from: alice,
                message: {
                    message_id: allowAlwaysCard.messageId,
                    chat: { id: 1001, type: "private" },
                },
                data: allowAlwaysBtn.callback_data!,
            },
        });
        await waitFor(
            () =>
                fakeTg.sentMessages.some(
                    (m) => m.chatId === String(groupChatId) && m.text.includes("Deleted message #10."),
                ),
            "Scenario 7 first delete_message completion",
        );
        assert.ok(
            catalogAfterPromote.includes("delete_message") &&
                !catalogAfterPromote.includes("promote_member"),
            `promoted room mcp:///plurnkbot.md must include delete_message and omit promote_member, got:\n${catalogAfterPromote.slice(-1200)}`,
        );
        assert.match(
            deleteReceiptText,
            /"messageId":\s*"10"/u,
            `expected approved delete_message receipt, got:\n${deleteReceiptText.slice(-800)}`,
        );
        assert.ok(
            fakeTg.deletedMessages.some(
                (d) => d.chatId === String(groupChatId) && d.messageIds.includes(10),
            ),
        );

        // Second delete_message call: standing allow_always rule on real plurnk-service auto-accepts under review!
        const dmCountBeforeAutoDelete = fakeTg.sentMessages.filter((m) => m.chatId === "1001").length;
        scriptedTurns.push(
            () => ({
                toolCalls: [
                    {
                        server: "plurnkbot",
                        tool: "delete_message",
                        arguments: { messageId: "11" },
                    },
                ],
            }),
            () => ({
                toolCalls: [
                    {
                        server: "plurnk",
                        tool: "done",
                        arguments: { text: "Deleted message #11 autonomously." },
                    },
                ],
            }),
        );
        fakeTg.pushUpdate({
            message: {
                message_id: 91,
                from: alice,
                chat: groupChat,
                date: Math.floor(Date.now() / 1000),
                text: "@plurnkbot delete message 11 too",
                entities: [{ type: "mention", offset: 0, length: 10 }],
            },
        });
        await waitFor(
            () =>
                fakeTg.sentMessages.some(
                    (m) =>
                        m.chatId === String(groupChatId) &&
                        m.text.includes("Deleted message #11 autonomously."),
                ),
            "Scenario 7 autonomous second delete_message completion",
        );
        assert.equal(
            fakeTg.sentMessages.filter((m) => m.chatId === "1001").length,
            dmCountBeforeAutoDelete,
            "standing allow_always rule must execute under PLURNKBOT_GROUP_PROPOSALS=review without sending another DM proposal card",
        );
        assert.ok(
            fakeTg.deletedMessages.some(
                (d) => d.chatId === String(groupChatId) && d.messageIds.includes(11),
            ),
        );

        // Private broadcast channel: linking sends confirmation to Alice's DM (never to channel subscribers)
        const channelId = -100888999;
        fakeTg.chatTypes.set(String(channelId), "channel");
        fakeTg.roles.set(`${channelId}:1001`, "creator");
        fakeTg.botAdminRights.set(String(channelId), {
            can_post_messages: true,
            can_edit_messages: true,
        });
        fakeTg.pushUpdate({
            my_chat_member: {
                chat: { id: channelId, type: "channel", title: "Release Feed" },
                from: alice,
                date: Math.floor(Date.now() / 1000),
                old_chat_member: {
                    status: "left",
                    user: { id: fakeTg.botId, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" },
                },
                new_chat_member: {
                    status: "administrator",
                    user: { id: fakeTg.botId, is_bot: true, first_name: "Plurnkbot", username: "plurnkbot" },
                    can_post_messages: true,
                    can_edit_messages: true,
                },
            },
        });
        await waitFor(
            () =>
                fakeTg.sentMessages.some(
                    (m) => m.chatId === "1001" && m.text.includes('Broadcast channel "Release Feed"'),
                ),
            "broadcast channel DM link confirmation",
        );
        assert.equal(
            fakeTg.sentMessages.filter((m) => m.chatId === String(channelId)).length,
            0,
            "broadcast channel linking must never spam channel subscribers",
        );

        // ------------------------------------------------------------------
        // Scenario 8: Structured done({ data }) / JSON terminal reply renders as
        //             fenced <pre><code class="language-json"> HTML without Markdown corruption
        // ------------------------------------------------------------------
        const resolvedCmd = resolvePlurnkServiceCommand();
        const supportsStructuredDoneData = (() => {
            try {
                if (resolvedCmd.source.endsWith("plurnk-core/src/service.ts")) {
                    return readFileSync(
                        resolve(
                            dirname(resolvedCmd.source),
                            "../../plurnk-contracts/schema/SendBody.json",
                        ),
                        "utf8",
                    ).includes('"structured"');
                }
                if (resolvedCmd.source.endsWith("dist/service.js")) {
                    const pkg = JSON.parse(
                        readFileSync(
                            resolve(dirname(resolvedCmd.source), "../package.json"),
                            "utf8",
                        ),
                    ) as { version?: string };
                    return Number((pkg.version ?? "0").split(".")[0]) >= 13;
                }
            } catch {
                return false;
            }
            return false;
        })();

        const structuredE2ePayload = {
            status: "green",
            patterns: ["src/*.ts", "lib/*.ts"],
            flag: "_urgent_",
            snippet: "```js\nconsole.log(1);\n```",
        };
        scriptedTurns.push(() => ({
            toolCalls: [
                {
                    server: "plurnk",
                    tool: "done",
                    arguments: supportsStructuredDoneData
                        ? { data: structuredE2ePayload }
                        : { text: JSON.stringify(structuredE2ePayload, null, 2) },
                },
            ],
        }));
        fakeTg.pushUpdate({
            message: {
                message_id: 95,
                from: alice,
                chat: groupChat,
                date: Math.floor(Date.now() / 1000),
                text: "@plurnkbot export json status",
                entities: [{ type: "mention", offset: 0, length: 10 }],
            },
        });
        await waitFor(
            () =>
                fakeTg.sentMessages.some(
                    (m) =>
                        m.chatId === String(groupChatId) &&
                        m.replyToMessageId === 95 &&
                        m.text.includes('"status": "green"'),
                ),
            "Scenario 8 structured JSON reply",
        );
        const jsonReplyMsg = fakeTg.sentMessages.findLast(
            (m) => m.chatId === String(groupChatId) && m.replyToMessageId === 95,
        );
        assert.ok(jsonReplyMsg !== undefined);
        assert.equal(jsonReplyMsg.parseMode, "HTML");
        assert.ok(
            jsonReplyMsg.text.startsWith('<pre><code class="language-json">{') &&
                jsonReplyMsg.text.endsWith("}</code></pre>"),
            `expected <pre><code class="language-json"> block, got:\n${jsonReplyMsg.text}`,
        );
        assert.ok(!jsonReplyMsg.text.includes("<i>"), "JSON globs/underscores must never italicize");
        assert.ok(jsonReplyMsg.text.includes('"snippet": "```js\\nconsole.log(1);\\n```"'));

        // Verify passive ACP + passive /notifications + passive ACP service.storage.status leave daemon quiescent
        const quiescenceDeadline = Date.now() + 5_000;
        let lastQuiescence: { idle?: boolean; blockers?: unknown[] } | null = null;
        while (Date.now() < quiescenceDeadline) {
            const qRes = await fetch(`${svc.origin}/quiescence`);
            if (qRes.ok) {
                lastQuiescence = (await qRes.json()) as { idle?: boolean; blockers?: unknown[] };
                if (
                    lastQuiescence.idle === true &&
                    Array.isArray(lastQuiescence.blockers) &&
                    lastQuiescence.blockers.length === 0
                ) {
                    break;
                }
            }
            await new Promise((r) => setTimeout(r, 25));
        }
        assert.deepEqual(
            { idle: lastQuiescence?.idle, blockers: lastQuiescence?.blockers },
            { idle: true, blockers: [] },
            "passive bridge + passive ACP service.storage.status leaves real plurnk-service quiescent",
        );

        const fatalDiagnostics = diagnostics.filter((d) => d.event.includes("error"));
        assert.deepEqual(fatalDiagnostics, [], `unexpected error diagnostics: ${JSON.stringify(fatalDiagnostics)}`);
        } catch (err) {
            const detail = [
                `--- E2E FAILURE DIAGNOSTICS ---`,
                `llm.requests.length = ${llm.requests.length}`,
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

    it("{§plurnkbot-chat-bridge} {§plurnkbot-runner} delivers native reply attachments, SCIM acp://<id> owner DMs, and refuses cross-user DMs with PLURNKBOT_MCP_ENABLED=0", async (t) => {
        const fakeTg = await startFakeTelegramServer({
            botToken: "555666:e2e-zero-mcp-aoe-token",
            botHandle: "plurnkbot",
            botId: 999001,
            canReadAllGroupMessages: true,
        });
        t.after(() => fakeTg.close());

        const scriptedTurns: Array<(req: { index: number; text: string }) => ScriptedTurnOutput> = [];
        let unexpectedTurnContext = "";
        const llm = await startScriptedOpenAiServer((req) => {
            const next = scriptedTurns.shift();
            if (!next) {
                unexpectedTurnContext = flattenChatMessages(req.messages);
                return {
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "done",
                            arguments: { text: "Unexpected extra LLM turn." },
                        },
                    ],
                };
            }
            return next({ index: req.index, text: flattenChatMessages(req.messages) });
        });
        t.after(() => llm.close());

        const svcPort = await getFreePort();
        const diagnostics: DiagnosticEvent[] = [];
        const config = readConfig({
            ...process.env,
            PLURNK_URL: `http://127.0.0.1:${svcPort}`,
            PLURNK_PUBLIC_URL: "",
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_BOT_HANDLE: "",
            PLURNKBOT_TELEGRAM_API_ORIGIN: fakeTg.origin,
            PLURNKBOT_TRANSPORT: "polling",
            PLURNKBOT_POLL_TIMEOUT_SEC: "1",
            PLURNKBOT_MCP_ENABLED: "0",
            PLURNKBOT_GROUP_PROPOSALS: "review",
            PLURNKBOT_TYPING_INITIAL_DELAY_MS: "0",
            PLURNKBOT_WAKE_DEBOUNCE_MS: "20",
            PLURNKBOT_STREAM_BATCH_MS: "0",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_STOP_TIMEOUT_MS: "5000",
            TELEGRAM_BOT_TOKEN: fakeTg.botToken,
        });

        const bot = new Plurnkbot({
            config,
            onDiagnostic: (ev) => {
                diagnostics.push(ev);
            },
        });
        const started = await bot.start();
        t.after(() => bot.stop());
        assert.equal(started.httpUrl, null, "PLURNKBOT_MCP_ENABLED=0 polling must open zero TCP ports");
        assert.equal(started.mcpUrl, null);

        const svc = await bootRealPlurnkService({
            port: svcPort,
            env: {
                OPENAI_BASE_URL: llm.baseUrl,
                OPENAI_API_KEY: "scripted-e2e-key",
                PLURNK_MODEL_e2e: `openai/${llm.modelId}`,
                PLURNK_PROVIDERS_EFFORT_E2E: "off",
                PLURNK_MODEL: "e2e",
                PLURNK_SERVICE_PROPOSALS: "accept",
            },
        });
        t.after(() => svc.stop());

        try {
            const groupChatId = -100444555;
            const alice = { id: 1001, is_bot: false, first_name: "Alice", username: "alice" };
            const bob = { id: 2002, is_bot: false, first_name: "Bob", username: "bob" };
            const groupChat = { id: groupChatId, type: "supergroup", title: "AOE Zero MCP" };
            fakeTg.roles.set(`${groupChatId}:1001`, "creator");
            fakeTg.roles.set(`${groupChatId}:2002`, "member");
            fakeTg.files.set("photo-aoe-1", { filePath: "photos/aoe-chart.png", bytes: TINY_PNG });

            // Link group room
            fakeTg.pushUpdate({
                my_chat_member: {
                    chat: groupChat,
                    from: alice,
                    date: 1_764_550_000,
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
                () => fakeTg.sentMessages.some((m) => m.chatId === String(groupChatId)),
                "AOE group join disclosure",
            );

            // 1. Bob wakes in group first so SCIM acp://2002 is registered in workspace actor directory
            scriptedTurns.push(() => ({
                toolCalls: [
                    {
                        server: "plurnk",
                        tool: "done",
                        arguments: { text: "Hi Bob!" },
                    },
                ],
            }));
            fakeTg.pushUpdate({
                message: {
                    message_id: 201,
                    from: bob,
                    chat: groupChat,
                    date: 1_764_550_010,
                    text: "@plurnkbot checking in",
                    entities: [{ type: "mention", offset: 0, length: 10 }],
                },
            });
            await waitFor(
                () =>
                    fakeTg.sentMessages.some(
                        (m) =>
                            m.chatId === String(groupChatId) &&
                            m.replyToMessageId === 201 &&
                            m.text.includes("Hi Bob!"),
                    ),
                "Bob group reply threaded to 201",
            );

            // 2. Alice wakes with a photo -> model inspects acp://*, creates session://chat/report.txt,
            //    sends proactive acp://1001 owner DM with attachment, attempts acp://2002 cross-user DM (refused!),
            //    and finishes with native reply photo attachment in group room — all with PLURNKBOT_MCP_ENABLED=0!
            let stagedPhotoUri = "";
            let actorsCatalogText = "";
            const reportContent = "AOE v14.1 release checklist: all green.\n";

            scriptedTurns.push(
                ({ text }) => {
                    const uriMatch = /<(session:\/\/chat\/attachments\/[^>\s]+)>/u.exec(text);
                    assert.ok(uriMatch !== null, `expected staged photo URI in Turn 0 context, got:\n${text}`);
                    stagedPhotoUri = uriMatch[1]!;
                    return {
                        toolCalls: [
                            {
                                server: "plurnk",
                                tool: "find",
                                arguments: { path: "acp://*" },
                            },
                            {
                                server: "plurnk",
                                tool: "edit",
                                arguments: {
                                    path: "session://chat/report.txt",
                                    range: "0,0",
                                    text: reportContent,
                                },
                            },
                        ],
                    };
                },
                ({ text }) => {
                    actorsCatalogText = text;
                    return {
                        toolCalls: [
                            {
                                server: "plurnk",
                                tool: "send",
                                arguments: {
                                    target: "acp://1001",
                                    text: "Private **owner** packet",
                                    attachments: ["session://chat/report.txt"],
                                },
                            },
                            {
                                server: "plurnk",
                                tool: "send",
                                arguments: {
                                    target: "acp://2002",
                                    text: "Spoofed cross-user DM to Bob",
                                },
                            },
                            {
                                server: "plurnk",
                                tool: "done",
                                arguments: {
                                    text: "Published **chart** to room",
                                    attachments: [stagedPhotoUri],
                                },
                            },
                        ],
                    };
                },
            );

            fakeTg.pushUpdate({
                message: {
                    message_id: 202,
                    from: alice,
                    chat: groupChat,
                    date: 1_764_550_020,
                    caption: "@plurnkbot share chart and send me the packet",
                    caption_entities: [{ type: "mention", offset: 0, length: 10 }],
                    photo: [
                        {
                            file_id: "photo-aoe-1",
                            file_unique_id: "u-aoe-1",
                            width: 1,
                            height: 1,
                            file_size: TINY_PNG.byteLength,
                        },
                    ],
                },
            });

            // Wait for owner DM document upload (sendDocument) + group photo upload (sendPhoto)
            await waitFor(
                () => {
                    if (unexpectedTurnContext.length > 0) {
                        throw new Error(`Unexpected extra LLM turn:\n${unexpectedTurnContext.slice(-2500)}`);
                    }
                    return (
                        fakeTg.sentMedia.some((m) => m.chatId === "1001" && m.method === "sendDocument") &&
                        fakeTg.sentMedia.some((m) => m.chatId === String(groupChatId) && m.method === "sendPhoto")
                    );
                },
                "owner acp://1001 DM attachment and group native reply photo",
            );
            await waitFor(
                () => diagnostics.some((d) => d.event === "telegram.proactive-actor-refused"),
                "non-owner acp://2002 proactive DM refusal diagnostic",
            );

            assert.ok(
                actorsCatalogText.includes("acp://1001") && actorsCatalogText.includes("acp://2002"),
                `expected durable SCIM acp://1001 and acp://2002 in find(acp://*) catalog, got:\n${actorsCatalogText}`,
            );

            const ownerDmDoc = fakeTg.sentMedia.find(
                (m) => m.chatId === "1001" && m.method === "sendDocument",
            )!;
            assert.equal(ownerDmDoc.isMultipart, true);
            assert.equal(ownerDmDoc.parseMode, "HTML");
            assert.equal(ownerDmDoc.caption, "Private <b>owner</b> packet");
            assert.equal(ownerDmDoc.fileName, "report.txt");
            assert.equal(ownerDmDoc.bytes?.toString("utf8"), reportContent);

            const groupPhoto = fakeTg.sentMedia.find(
                (m) => m.chatId === String(groupChatId) && m.method === "sendPhoto",
            )!;
            assert.equal(groupPhoto.isMultipart, true);
            assert.equal(groupPhoto.parseMode, "HTML");
            assert.equal(groupPhoto.caption, "Published <b>chart</b> to room");
            assert.equal(groupPhoto.replyToMessageId, 202);
            assert.deepEqual(groupPhoto.bytes, TINY_PNG);

            // Confirm zero messages or media ever leaked to non-owner Bob's 1:1 DM ("2002")
            assert.equal(
                fakeTg.sentMessages.some((m) => m.chatId === "2002") ||
                    fakeTg.sentMedia.some((m) => m.chatId === "2002"),
                false,
                "cross-user proactive acp://2002 DM must never be delivered",
            );

            // 3. Attachment-only reply (text omitted -> emittedTextChunk === false on live ACP!)
            const mediaCountBeforeAttachmentOnly = fakeTg.sentMedia.length;
            scriptedTurns.push(() => ({
                toolCalls: [
                    {
                        server: "plurnk",
                        tool: "done",
                        arguments: {
                            attachments: ["session://chat/report.txt"],
                        },
                    },
                ],
            }));
            fakeTg.pushUpdate({
                message: {
                    message_id: 203,
                    from: alice,
                    chat: groupChat,
                    date: 1_764_550_030,
                    text: "@plurnkbot send just the file",
                    entities: [{ type: "mention", offset: 0, length: 10 }],
                },
            });
            await waitFor(
                () =>
                    fakeTg.sentMedia
                        .slice(mediaCountBeforeAttachmentOnly)
                        .some(
                            (m) =>
                                m.chatId === String(groupChatId) &&
                                m.method === "sendDocument" &&
                                m.replyToMessageId === 203,
                        ),
                "attachment-only done({ attachments }) delivery",
            );
            const attachmentOnlyMedia = fakeTg.sentMedia
                .slice(mediaCountBeforeAttachmentOnly)
                .find((m) => m.chatId === String(groupChatId) && m.replyToMessageId === 203)!;
            assert.equal(attachmentOnlyMedia.caption, null);
            assert.equal(attachmentOnlyMedia.bytes?.toString("utf8"), reportContent);

            // 4. Cold /notifications Watch zero-token _plurnk schedule.run on an unresumed session (#cron)
            //    sending send({ target: "acp://1001" }) -> delivers to owner DM with zero LLM turns & zero MCP ports!
            const llmCountBeforeSchedule = llm.requests.length;
            const schedClient = new PlurnkAcpClient({
                url: svc.origin,
                transport: "http",
                passive: true,
                replayOnReconnect: "none",
            });
            t.after(() => schedClient.close());
            await schedClient.connect();
            await schedClient.schedule.add({
                workspace: "plurnkbot_aoe_zero_mcp",
                alias: "owner-digest",
                target: "session://cron",
                run: [
                    {
                        server: "plurnk",
                        tool: "send",
                        arguments: {
                            target: "acp://1001",
                            text: "Cold zero-token scheduled ping!",
                        },
                    },
                ],
            });
            await schedClient.schedule.run({
                workspace: "plurnkbot_aoe_zero_mcp",
                alias: "owner-digest",
            });
            await waitFor(
                () =>
                    fakeTg.sentMessages.some(
                        (m) =>
                            m.chatId === "1001" &&
                            m.text.includes("Cold zero-token scheduled ping!"),
                    ),
                "cold Watch _plurnk scheduled acp://1001 DM delivery",
            );
            assert.equal(
                llm.requests.length,
                llmCountBeforeSchedule,
                "scheduled _plurnk run step must deliver over Watch with zero LLM turns",
            );
        } catch (err) {
            const detail = [
                `--- ZERO-MCP AOE E2E FAILURE DIAGNOSTICS ---`,
                `llm.requests.length = ${llm.requests.length}`,
                `diagnostics = ${JSON.stringify(diagnostics, null, 2)}`,
                `sentMessages = ${JSON.stringify(fakeTg.sentMessages, null, 2)}`,
                `sentMedia = ${JSON.stringify(
                    fakeTg.sentMedia.map((m) => ({ ...m, bytesLen: m.bytes?.byteLength ?? null, bytes: undefined })),
                    null,
                    2,
                )}`,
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
