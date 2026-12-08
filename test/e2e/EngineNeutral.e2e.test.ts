// {§plurnkbot-chat-bridge} {§plurnkbot-mcp} {§plurnkbot-runner}
// Engine-neutrality real-daemon E2E: proves the entire Plurnkbot runtime (ChatBridge,
// PlurnkAcpBridge, NotificationsClient, SqliteChatStateStore, PlurnkbotMcpServer, and a real
// plurnk-service child process) operates end-to-end with a non-Telegram ChatAdapter
// ("matrix") featuring opaque non-numeric IDs, a distinct DM room ID separate from userId,
// opaque thread IDs, and raw Markdown delivery — with zero Telegram code paths invoked.
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
    Plurnkbot,
    readConfig,
    SingleServiceBackend,
    type ChatAdapter,
    type ChatCapabilities,
    type ChatDownloadedMedia,
    type ChatEditOptions,
    type ChatInteractionAnswerOptions,
    type ChatMemberRole,
    type ChatParticipant,
    type ChatSendOptions,
    type ChatSentMessage,
    type DiagnosticEvent,
} from "../../src/index.ts";
import {
    bootRealPlurnkService,
    flattenChatMessages,
    getFreePort,
    startScriptedOpenAiServer,
    waitFor,
    type ScriptedTurnOutput,
} from "./harness.ts";

const TINY_PNG = Buffer.from(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO7+X8sAAAAASUVORK5CYII=",
    "base64",
);

class MatrixLikeAdapter implements ChatAdapter {
    readonly engine = "matrix";
    readonly botHandle = "plurnkbot";
    readonly capabilities: ChatCapabilities = Object.freeze({
        reactions: true,
        typing: true,
        inlineButtons: true,
        editMessage: true,
        threads: true,
        mediaDownload: true,
        maxMediaBytes: 10 * 1024 * 1024,
    });

    readonly dmRoomByUser = new Map<string, string>();
    readonly roles = new Map<string, ChatMemberRole | null>();
    readonly adminsByRoom = new Map<string, readonly ChatParticipant[]>();
    readonly mediaStore = new Map<string, Uint8Array>();
    readonly downloadedRefs: string[] = [];
    readonly sent: Array<{
        readonly roomId: string;
        readonly messageId: string;
        readonly text: string;
        readonly options?: ChatSendOptions;
    }> = [];
    readonly edits: Array<{
        readonly roomId: string;
        readonly messageId: string;
        readonly text: string;
        readonly options?: ChatEditOptions;
    }> = [];
    readonly answers: Array<{
        readonly interactionId: string;
        readonly options?: ChatInteractionAnswerOptions;
    }> = [];
    readonly reactions: Array<{
        readonly roomId: string;
        readonly messageId: string;
        readonly emoji: string;
    }> = [];
    readonly typings: Array<{ readonly roomId: string; readonly threadId?: string }> = [];
    #eventSeq = 1000;

    isValidMessageId(messageId: string): boolean {
        return messageId.startsWith("$");
    }

    async getMemberRole(roomId: string, userId: string): Promise<ChatMemberRole | null> {
        return this.roles.get(`${roomId}:${userId}`) ?? null;
    }

    async listRoomAdmins(roomId: string): Promise<readonly ChatParticipant[]> {
        return this.adminsByRoom.get(roomId) ?? [];
    }

    async sendMessage(
        roomId: string,
        text: string,
        options?: ChatSendOptions,
    ): Promise<string | null> {
        this.#eventSeq += 1;
        const messageId = `$bot_ev_${this.#eventSeq}`;
        this.sent.push({
            roomId,
            messageId,
            text,
            ...(options === undefined ? {} : { options }),
        });
        return messageId;
    }

    async sendDirectMessage(
        userId: string,
        text: string,
        options?: ChatSendOptions,
    ): Promise<ChatSentMessage> {
        const roomId = this.dmRoomByUser.get(userId);
        if (roomId === undefined) {
            throw new Error(`No DM room established for ${userId}`);
        }
        const messageId = await this.sendMessage(roomId, text, options);
        return { roomId, messageId };
    }

    async editMessage(
        roomId: string,
        messageId: string,
        text: string,
        options?: ChatEditOptions,
    ): Promise<void> {
        this.edits.push({
            roomId,
            messageId,
            text,
            ...(options === undefined ? {} : { options }),
        });
    }

    async answerInteraction(
        interactionId: string,
        options?: ChatInteractionAnswerOptions,
    ): Promise<void> {
        this.answers.push({ interactionId, ...(options === undefined ? {} : { options }) });
    }

    async sendTyping(roomId: string, options?: { readonly threadId?: string }): Promise<void> {
        this.typings.push({
            roomId,
            ...(options?.threadId !== undefined ? { threadId: options.threadId } : {}),
        });
    }

    async react(roomId: string, messageId: string, emoji: string): Promise<void> {
        this.reactions.push({ roomId, messageId, emoji });
    }

    async downloadMedia(mediaRef: string): Promise<ChatDownloadedMedia> {
        this.downloadedRefs.push(mediaRef);
        const bytes = this.mediaStore.get(mediaRef);
        if (bytes === undefined) {
            throw new Error(`Missing media ${mediaRef}`);
        }
        return { bytes, pathHint: mediaRef, sizeBytes: bytes.byteLength };
    }
}

describe("{§plurnkbot-chat-bridge} {§plurnkbot-mcp} {§plurnkbot-runner} Engine-neutral non-Telegram real-daemon E2E", () => {
    it("{§plurnkbot-chat-bridge} {§plurnkbot-mcp} {§plurnkbot-runner} runs a Matrix-shaped ChatAdapter with opaque IDs and distinct DM room against a real plurnk-service daemon", async (t) => {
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
        const matrix = new MatrixLikeAdapter();
        const alice: ChatParticipant = {
            engine: "matrix",
            userId: "@alice:example.org",
            username: "alice",
            displayName: "Alice",
            isBot: false,
        };
        const bob: ChatParticipant = {
            engine: "matrix",
            userId: "@bob:example.org",
            username: "bob",
            displayName: "Bob",
            isBot: false,
        };
        const opsRoom = {
            engine: "matrix",
            roomId: "!ops:example.org",
            title: "Matrix Ops",
        };
        const aliceDmRoomId = "!dm-alice:example.org";
        matrix.dmRoomByUser.set(alice.userId, aliceDmRoomId);
        matrix.roles.set(`${opsRoom.roomId}:${alice.userId}`, "admin");
        matrix.roles.set(`${opsRoom.roomId}:${bob.userId}`, "member");
        matrix.adminsByRoom.set(opsRoom.roomId, [alice]);
        matrix.mediaStore.set("mxc://example.org/diagram-1", TINY_PNG);

        const config = readConfig({
            ...process.env,
            PLURNK_URL: `http://127.0.0.1:${svcPort}`,
            PLURNK_PUBLIC_URL: "https://web.example.test",
            PLURNKBOT_BOT_HANDLE: "plurnkbot",
            PLURNKBOT_HOST: "127.0.0.1",
            PLURNKBOT_PORT: "0",
            PLURNKBOT_MCP_ENABLED: "1",
            PLURNKBOT_MCP_ALIAS: "plurnkbot",
            PLURNKBOT_GROUP_PROPOSALS: "review",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_STOP_TIMEOUT_MS: "5000",
            PLURNKBOT_MCP_TOKEN: "matrix-e2e-mcp-secret",
        });

        const backend = new SingleServiceBackend({
            plurnkUrl: `http://127.0.0.1:${svcPort}`,
            ownerIds: [alice.userId],
            publicUrl: "https://web.example.test",
            mcpToken: "matrix-e2e-mcp-secret",
        });

        const bot = new Plurnkbot({
            config,
            adapter: matrix,
            backend,
            onDiagnostic: (ev) => diagnostics.push(ev),
        });
        const started = await bot.start();
        t.after(() => bot.stop());
        assert.equal(bot.telegramAdapter, null, "custom ChatAdapter must not construct TelegramAdapter");
        assert.ok(started.mcpUrl !== null);

        const svc = await bootRealPlurnkService({
            port: svcPort,
            env: {
                OPENAI_BASE_URL: llm.baseUrl,
                OPENAI_API_KEY: "scripted-matrix-e2e-key",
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
                        Authorization: "Bearer matrix-e2e-mcp-secret",
                    },
                }),
            },
        });
        t.after(() => svc.stop());

        try {
            // 1. Join Matrix room -> engine-neutral join disclosure
            await bot.chatBridge.ingestEvents("matrix", "ev-join-1", [
                {
                    kind: "bot_room_joined",
                    room: opsRoom,
                    actor: alice,
                    botRole: "member",
                    previousBotRole: null,
                },
            ]);
            await bot.chatBridge.drain();
            assert.ok(
                matrix.sent.some(
                    (m) =>
                        m.roomId === opsRoom.roomId &&
                        m.text ===
                            "Hello, I'm @plurnkbot, from https://web.example.test\n\nI will remember everything in here and respond to tagged questions unless removed.",
                ),
                "expected two-paragraph human room join greeting",
            );

            // 2. Untagged chatter + media in an opaque non-numeric thread ("$thread_root_9") -> zero LLM wake, zero download
            const nowSec = Math.floor(Date.now() / 1000);
            const opaqueThreadId = "$thread_root_9";
            await bot.chatBridge.ingestEvents("matrix", "ev-bob-1", [
                {
                    kind: "room_message",
                    room: opsRoom,
                    sender: bob,
                    messageId: "$ev_100",
                    threadId: opaqueThreadId,
                    topicTitle: "Incident 404",
                    replyToMessageId: null,
                    dateSec: nowSec,
                    rawText: "Failover cluster is west-2b.",
                    isMention: false,
                    isReplyToBot: false,
                    isCommand: false,
                    promptText: "Failover cluster is west-2b.",
                },
                {
                    kind: "room_message",
                    room: opsRoom,
                    sender: bob,
                    messageId: "$ev_101",
                    threadId: opaqueThreadId,
                    topicTitle: "Incident 404",
                    replyToMessageId: null,
                    dateSec: nowSec + 1,
                    rawText: "Topology diagram attached",
                    isMention: false,
                    isReplyToBot: false,
                    isCommand: false,
                    promptText: "Topology diagram attached",
                    media: [
                        {
                            kind: "image",
                            mediaRef: "mxc://example.org/diagram-1",
                            mimeType: "image/png",
                            fileName: "diagram.png",
                            sizeBytes: TINY_PNG.byteLength,
                        },
                    ],
                },
            ]);
            await bot.chatBridge.drain();
            assert.equal(llm.requests.length, 0);
            assert.equal(matrix.downloadedRefs.length, 0);

            // 3. Alice wakes bot inside opaque thread -> reads transcript tail, calls read-only room_info
            //    + lazy chat://media/%24ev_101/diagram.png + gated send_message -> proposal goes to
            //    SEPARATE DM room "!dm-alice:example.org" (NOT "@alice:example.org")!
            let discoveredLazyMediaUri: string | null = null;
            scriptedTurns.push(
                ({ text }) => {
                    const passiveReadIdx = text.search(/\/read \(matrix:\/\/\/topic-u_[A-Za-z0-9_-]+\.jsonl\)/u);
                    assert.ok(
                        passiveReadIdx > 0,
                        `expected native _plurnk READ observation of matrix:///topic-u_*.jsonl on Turn 0, got:\n${text}`,
                    );
                    assert.ok(
                        !text.slice(0, passiveReadIdx).includes("west-2b"),
                        "Bob's chatter must not be stuffed into Alice's waking send prompt",
                    );
                    assert.ok(
                        text.slice(passiveReadIdx).includes("west-2b"),
                        "plurnk-service@12.3.0 must surface Bob's passive chatter natively in the trailing passive-stream READ window",
                    );
                    assert.ok(
                        !text.includes("Transcript: session://"),
                        "waking prompt must not emit synthetic session:// transcript headers",
                    );
                    const match = /(matrix:\/\/\/topic-u_[A-Za-z0-9_-]+\.jsonl)/u.exec(text);
                    assert.ok(
                        match !== null,
                        `expected opaque thread Passive Stream URI matrix:///topic-u_*.jsonl, got:\n${text}`,
                    );
                    return {
                        toolCalls: [
                            {
                                server: "plurnk",
                                tool: "read",
                                arguments: { path: match[1], range: "-5,-1" },
                            },
                            { server: "plurnkbot", tool: "room_info", arguments: {} },
                        ],
                    };
                },
                ({ text }) => {
                    assert.ok(text.includes("west-2b"), `expected Bob's text in transcript:\n${text}`);
                    assert.ok(text.includes("!ops:example.org"), `expected roomId in room_info:\n${text}`);
                    assert.ok(text.includes("matrix"), `expected engine in room_info:\n${text}`);
                    const mediaMatch =
                        /(plurnkbot:\/\/\/resources\/chat%3A%2F%2Fmedia%2F%2524ev_101[^\s"\\]*)/u.exec(
                            text,
                        );
                    assert.ok(
                        mediaMatch !== null,
                        `expected encoded $ev_101 chat://media URI in transcript:\n${text}`,
                    );
                    discoveredLazyMediaUri = mediaMatch[1];
                    return {
                        toolCalls: [
                            { server: "plurnk", tool: "read", arguments: { path: discoveredLazyMediaUri } },
                            {
                                server: "plurnkbot",
                                tool: "send_message",
                                arguments: {
                                    text: "Confirmed failover to **west-2b**.",
                                },
                            },
                        ],
                    };
                },
                ({ text }) => {
                    assert.ok(
                        text.includes("messageId") || text.includes("sent"),
                        `expected send_message receipt:\n${text}`,
                    );
                    return {
                        toolCalls: [
                            {
                                server: "plurnk",
                                tool: "done",
                                arguments: { text: "All verified on `west-2b`." },
                            },
                        ],
                    };
                },
            );

            await bot.chatBridge.ingestEvents("matrix", "ev-alice-wake", [
                {
                    kind: "room_message",
                    room: opsRoom,
                    sender: alice,
                    messageId: "$ev_102",
                    threadId: opaqueThreadId,
                    topicTitle: "Incident 404",
                    replyToMessageId: null,
                    dateSec: nowSec + 2,
                    rawText: "@plurnkbot check failover, inspect diagram, and announce",
                    isMention: true,
                    isReplyToBot: false,
                    isCommand: false,
                    promptText: "check failover, inspect diagram, and announce",
                },
            ]);

            // Proposal card must arrive in Alice's SEPARATE DM room "!dm-alice:example.org" (never "@alice:example.org")!
            await waitFor(
                () =>
                    matrix.sent.some(
                        (m) => m.roomId === aliceDmRoomId && m.text.includes("Approval requested"),
                    ),
                "proposal card in separate Matrix DM room",
            );
            assert.ok(
                !matrix.sent.some((m) => m.roomId === alice.userId),
                "must never send directly to userId as roomId when DM room is distinct",
            );
            assert.deepEqual(matrix.downloadedRefs, ["mxc://example.org/diagram-1"]);

            const dmProposal = matrix.sent.find(
                (m) => m.roomId === aliceDmRoomId && m.text.includes("Approval requested"),
            )!;
            assert.equal(dmProposal.options?.format, "markdown");
            const approveBtn = dmProposal.options?.buttons
                ?.flat()
                .find((b) => "callbackData" in b && b.text.includes("Approve"));
            assert.ok(approveBtn && "callbackData" in approveBtn);

            // Forged callback claiming the group roomId is rejected!
            await bot.chatBridge.processEvent({
                kind: "interaction",
                engine: "matrix",
                interactionId: "int-wrong-room",
                actor: alice,
                roomId: opsRoom.roomId,
                isDirectMessage: false,
                messageId: dmProposal.messageId,
                threadId: null,
                data: approveBtn.callbackData,
            });
            assert.equal(matrix.answers.at(-1)?.options?.showAlert, true);

            // Real approval from "!dm-alice:example.org" executes MCP send_message + finishes reply!
            await bot.chatBridge.processEvent({
                kind: "interaction",
                engine: "matrix",
                interactionId: "int-alice-approve",
                actor: alice,
                roomId: aliceDmRoomId,
                isDirectMessage: true,
                messageId: dmProposal.messageId,
                threadId: null,
                data: approveBtn.callbackData,
            });

            await waitFor(
                () =>
                    matrix.sent.some(
                        (m) => m.roomId === opsRoom.roomId && m.text.includes("All verified on `west-2b`."),
                    ),
                "Matrix thread final reply",
            );

            const mcpBroadcast = matrix.sent.find(
                (m) => m.roomId === opsRoom.roomId && m.text.includes("Confirmed failover"),
            );
            assert.ok(mcpBroadcast !== undefined);
            assert.equal(mcpBroadcast.options?.threadId, opaqueThreadId);

            const finalReply = matrix.sent.find(
                (m) => m.roomId === opsRoom.roomId && m.text.includes("All verified on `west-2b`."),
            )!;
            assert.equal(finalReply.options?.threadId, opaqueThreadId);
            assert.equal(
                finalReply.options?.replyToMessageId,
                "$ev_102",
                "1:1 reply threading must preserve opaque non-numeric message IDs across ACP",
            );
            assert.equal(finalReply.options?.format, "markdown");

            // 4. Owner DM plurnk.question -> elicitation delivered to "!dm-alice:example.org" -> completes!
            const sentBeforeDm = matrix.sent.length;
            scriptedTurns.push(
                () => ({
                    toolCalls: [
                        {
                            server: "plurnk",
                            tool: "question",
                            arguments: {
                                text: "Pick target cluster:",
                                options: ["west-2b", "east-1a"],
                            },
                        },
                        {
                            server: "plurnk",
                            tool: "wait",
                            arguments: { text: "Awaiting cluster choice." },
                        },
                    ],
                }),
                ({ text }) => {
                    assert.ok(text.includes("east-1a"));
                    return {
                        toolCalls: [
                            {
                                server: "plurnk",
                                tool: "done",
                                arguments: { text: "Switched to east-1a." },
                            },
                        ],
                    };
                },
            );

            await bot.chatBridge.ingestEvents("matrix", "ev-dm-1", [
                {
                    kind: "direct_message",
                    engine: "matrix",
                    roomId: aliceDmRoomId,
                    sender: alice,
                    messageId: "$dm_ev_1",
                    dateSec: nowSec + 10,
                    text: "Switch clusters",
                },
            ]);

            await waitFor(
                () =>
                    matrix.sent
                        .slice(sentBeforeDm)
                        .some((m) => m.roomId === aliceDmRoomId && m.text.includes("Pick target cluster")),
                "Matrix DM elicitation card",
            );
            const elicCard = matrix.sent
                .slice(sentBeforeDm)
                .find((m) => m.roomId === aliceDmRoomId && m.text.includes("Pick target cluster"))!;
            const eastBtn = elicCard.options?.buttons
                ?.flat()
                .find((b) => "callbackData" in b && b.text.includes("east-1a"));
            assert.ok(eastBtn && "callbackData" in eastBtn);

            await bot.chatBridge.processEvent({
                kind: "interaction",
                engine: "matrix",
                interactionId: "int-elic-east",
                actor: alice,
                roomId: aliceDmRoomId,
                isDirectMessage: true,
                messageId: elicCard.messageId,
                threadId: null,
                data: eastBtn.callbackData,
            });

            await waitFor(
                () =>
                    matrix.sent
                        .slice(sentBeforeDm)
                        .some((m) => m.roomId === aliceDmRoomId && m.text.includes("Switched to east-1a.")),
                "Matrix DM final reply after elicitation",
            );

            const fatalDiagnostics = diagnostics.filter((d) => d.event.includes("error"));
            assert.deepEqual(fatalDiagnostics, []);
        } catch (err) {
            const detail = [
                "--- ENGINE-NEUTRAL E2E FAILURE DIAGNOSTICS ---",
                `diagnostics = ${JSON.stringify(diagnostics, null, 2)}`,
                `sent = ${JSON.stringify(matrix.sent, null, 2)}`,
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
