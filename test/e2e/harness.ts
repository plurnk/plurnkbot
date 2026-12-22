// Shared real-process E2E harness for @plurnk/plurnkbot:
// - Spawns a real isolated plurnk-service child process on loopback.
// - Serves a deterministic loopback OpenAI-compatible SSE LLM endpoint (for contract E2E).
// - Serves a loopback Fake Telegram Bot API HTTP server so TelegramClient, TelegramPoller,
//   ChatBridge, TelegramAdapter, PlurnkAcpBridge, NotificationsClient, and PlurnkbotMcpServer run unmocked.
import { spawn, type ChildProcess } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(HERE, "../..");

export interface ResolvedServiceCommand {
    readonly command: string;
    readonly args: readonly string[];
    readonly source: string;
}

export function resolvePlurnkServiceCommand(): ResolvedServiceCommand {
    const configuredRoot = process.env.PLURNKBOT_PLURNK_SERVICE_ROOT?.trim();
    const candidates: Array<{ path: string; dev: boolean }> = [
        ...(configuredRoot
            ? [
                  { path: resolve(configuredRoot, "plurnk-core/src/service.ts"), dev: true },
                  {
                      path: resolve(configuredRoot, "node_modules/@plurnk/plurnk-service/dist/service.js"),
                      dev: false,
                  },
                  { path: resolve(configuredRoot, "dist/service.js"), dev: false },
              ]
            : []),
        {
            path: resolve(REPO_ROOT, "node_modules/@plurnk/plurnk-service/dist/service.js"),
            dev: false,
        },
        { path: resolve(REPO_ROOT, "../plurnk-service/plurnk-core/src/service.ts"), dev: true },
    ];
    for (const candidate of candidates) {
        if (existsSync(candidate.path)) {
            return {
                command: process.execPath,
                args: candidate.dev ? ["--conditions=plurnk-dev", candidate.path] : [candidate.path],
                source: candidate.path,
            };
        }
    }
    return {
        command: "plurnk-service",
        args: [],
        source: "PATH:plurnk-service",
    };
}

export interface BootRealPlurnkServiceOptions {
    readonly env?: Readonly<Record<string, string>>;
    readonly port?: number;
    readonly startupTimeoutMs?: number;
}

export interface RealPlurnkService {
    readonly child: ChildProcess;
    readonly origin: string;
    readonly port: number;
    readonly dir: string;
    readonly dbPath: string;
    readonly workspacesRoot: string;
    readonly getStdout: () => string;
    readonly getStderr: () => string;
    stop(): Promise<void>;
}

export async function bootRealPlurnkService(
    options: BootRealPlurnkServiceOptions = {},
): Promise<RealPlurnkService> {
    const resolved = resolvePlurnkServiceCommand();
    const dir = await mkdtemp(join(tmpdir(), "plurnkbot-e2e-svc-"));
    const dbPath = join(dir, "plurnk.db");
    const workspacesRoot = join(dir, "workspaces");
    await mkdir(workspacesRoot, { recursive: true });

    const cleanHostEnv: Record<string, string> = {};
    for (const [key, value] of Object.entries(process.env)) {
        if (value === undefined) continue;
        if (
            key.startsWith("PLURNK_") ||
            key.startsWith("OPENAI_") ||
            key.startsWith("OPENROUTER_") ||
            key.startsWith("ANTHROPIC_")
        ) {
            continue;
        }
        cleanHostEnv[key] = value;
    }

    const env: NodeJS.ProcessEnv = {
        ...cleanHostEnv,
        HOME: dir,
        XDG_CONFIG_HOME: join(dir, ".config"),
        XDG_DATA_HOME: join(dir, ".local", "share"),
        PLURNK_HOST: "127.0.0.1",
        PLURNK_PORT: String(options.port ?? 0),
        PLURNK_SERVICE_DB_PATH: dbPath,
        PLURNK_SERVICE_PROJECT_ROOT_BASE: workspacesRoot,
        PLURNK_SERVICE_GIT_ALLOWED: "0",
        PLURNK_SERVICE_FILE_CREATE_SCOPE: "root",
        PLURNK_MEMBERS_ENABLED: "0",
        PLURNK_MEMBERS_AUTO_ADD: "0",
        PLURNK_SERVICE_ROOTS: "",
        PLURNK_SERVICE_POLICY: "",
        PLURNK_EXECS_ONLY: "",
        PLURNK_SERVICE_OPTIMISTIC_WAIT_MS: "0",
        ...options.env,
    };

    const child = spawn(resolved.command, [...resolved.args], {
        env,
        cwd: dir,
        stdio: ["ignore", "pipe", "pipe"],
    });

    let stdoutBuf = "";
    let stderrBuf = "";
    const timeoutMs = options.startupTimeoutMs ?? 30_000;

    const origin = await new Promise<string>((resolveReady, rejectReady) => {
        let settled = false;
        const finish = (err: Error | null, value?: string): void => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            if (err !== null) {
                child.kill("SIGKILL");
                rejectReady(err);
            } else {
                resolveReady(value!);
            }
        };

        const timer = setTimeout(() => {
            finish(
                new Error(
                    `Timed out booting real plurnk-service (${resolved.source}) after ${timeoutMs}ms.\nstdout:\n${stdoutBuf}\nstderr:\n${stderrBuf}`,
                ),
            );
        }, timeoutMs);

        child.stdout?.on("data", (chunk: Buffer) => {
            stdoutBuf += chunk.toString("utf8");
            const match = /plurnk-service acp=(http:\/\/\S+)/u.exec(stdoutBuf);
            if (match !== null) {
                const parsed = new URL(match[1]);
                if (Number(parsed.port) === 0) {
                    finish(new Error(`plurnk-service reported unbound port 0: ${stdoutBuf}`));
                    return;
                }
                finish(null, parsed.origin);
            }
        });
        child.stderr?.on("data", (chunk: Buffer) => {
            stderrBuf += chunk.toString("utf8");
        });
        child.once("exit", (code, signal) => {
            finish(
                new Error(
                    `plurnk-service exited before startup (code=${String(code)}, signal=${String(signal)}).\nstdout:\n${stdoutBuf}\nstderr:\n${stderrBuf}`,
                ),
            );
        });
        child.once("error", (err) => {
            finish(err);
        });
    });

    const port = Number(new URL(origin).port);

    return {
        child,
        origin,
        port,
        dir,
        dbPath,
        workspacesRoot,
        getStdout: () => stdoutBuf,
        getStderr: () => stderrBuf,
        async stop(): Promise<void> {
            if (child.exitCode === null && child.signalCode === null) {
                const exited = new Promise<void>((resolveExit) => {
                    child.once("exit", () => resolveExit());
                });
                child.kill("SIGTERM");
                const forced = setTimeout(() => {
                    if (child.exitCode === null && child.signalCode === null) {
                        child.kill("SIGKILL");
                    }
                }, 5000);
                try {
                    await exited;
                } finally {
                    clearTimeout(forced);
                }
            }
            await rm(dir, { recursive: true, force: true }).catch(() => undefined);
        },
    };
}

export interface ScriptedMcpCall {
    readonly server: string;
    readonly tool: string;
    readonly arguments: Readonly<Record<string, unknown>>;
    readonly aside?: string;
}

export interface ScriptedTurnOutput {
    readonly content?: string;
    readonly toolCalls?: readonly ScriptedMcpCall[];
    readonly finishReason?: "stop" | "tool_calls";
}

export interface RecordedChatMessage {
    readonly role: string;
    readonly content: unknown;
    readonly tool_calls?: readonly Record<string, unknown>[];
    readonly tool_call_id?: string;
}

export interface RecordedChatRequest {
    readonly index: number;
    readonly model: string;
    readonly messages: readonly RecordedChatMessage[];
    readonly rawBody: Record<string, unknown>;
    readonly authorization: string | null;
}

export type ScriptedLlmHandler = (
    request: RecordedChatRequest,
) => Promise<ScriptedTurnOutput> | ScriptedTurnOutput;

export interface ScriptedOpenAiServer {
    readonly baseUrl: string;
    readonly origin: string;
    readonly modelId: string;
    readonly requests: RecordedChatRequest[];
    setHandler(handler: ScriptedLlmHandler): void;
    close(): Promise<void>;
}

export function flattenChatMessages(messages: readonly RecordedChatMessage[]): string {
    const parts: string[] = [];
    for (const msg of messages) {
        if (typeof msg.content === "string") {
            parts.push(`[${msg.role}] ${msg.content}`);
        } else if (Array.isArray(msg.content)) {
            const sub = msg.content
                .map((item) => {
                    if (typeof item === "object" && item !== null && "text" in item) {
                        return String((item as { text: unknown }).text);
                    }
                    if (typeof item === "object" && item !== null && "type" in item) {
                        return `<${String((item as { type: unknown }).type)}>`;
                    }
                    return "";
                })
                .filter(Boolean)
                .join("\n");
            if (sub.length > 0) parts.push(`[${msg.role}] ${sub}`);
        }
    }
    return parts.join("\n");
}

function readRequestBodyBuffer(req: IncomingMessage): Promise<Buffer> {
    return new Promise((resolveBody, rejectBody) => {
        const chunks: Buffer[] = [];
        req.on("data", (chunk: Buffer) => chunks.push(chunk));
        req.on("end", () => resolveBody(Buffer.concat(chunks)));
        req.on("error", rejectBody);
    });
}

async function readRequestBody(req: IncomingMessage): Promise<string> {
    return (await readRequestBodyBuffer(req)).toString("utf8");
}

export async function startScriptedOpenAiServer(
    initialHandler: ScriptedLlmHandler,
    options: { readonly modelId?: string; readonly contextWindow?: number } = {},
): Promise<ScriptedOpenAiServer> {
    const modelId = options.modelId ?? "scripted-e2e";
    const contextWindow = options.contextWindow ?? 65536;
    const requests: RecordedChatRequest[] = [];
    let handler = initialHandler;

    const server = createServer((req: IncomingMessage, res: ServerResponse) => {
        void (async () => {
            const url = new URL(req.url ?? "/", "http://127.0.0.1");
            if (req.method === "GET" && (url.pathname === "/v1/models" || url.pathname === "/models")) {
                const payload = JSON.stringify({
                    object: "list",
                    data: [
                        {
                            id: modelId,
                            object: "model",
                            n_ctx: contextWindow,
                            meta: { n_ctx: contextWindow },
                        },
                    ],
                });
                res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
                res.end(payload);
                return;
            }
            if (
                req.method === "POST" &&
                (url.pathname === "/v1/chat/completions" || url.pathname === "/chat/completions")
            ) {
                const rawText = await readRequestBody(req);
                const rawBody = JSON.parse(rawText) as Record<string, unknown>;
                const recorded: RecordedChatRequest = {
                    index: requests.length,
                    model: typeof rawBody.model === "string" ? rawBody.model : modelId,
                    messages: Array.isArray(rawBody.messages)
                        ? (rawBody.messages as RecordedChatMessage[])
                        : [],
                    rawBody,
                    authorization:
                        typeof req.headers.authorization === "string"
                            ? req.headers.authorization
                            : null,
                };
                requests.push(recorded);

                const output = await handler(recorded);
                const toolCalls = output.toolCalls ?? [];
                const finishReason =
                    output.finishReason ?? (toolCalls.length > 0 ? "tool_calls" : "stop");
                const delta: Record<string, unknown> = {};
                if (output.content !== undefined && output.content.length > 0) {
                    delta.content = output.content;
                }
                if (toolCalls.length > 0) {
                    delta.tool_calls = toolCalls.map((call, idx) => ({
                        index: idx,
                        id: `call_${recorded.index}_${idx}`,
                        type: "function",
                        function: {
                            name: "mcp",
                            arguments: JSON.stringify({
                                server: call.server,
                                tool: call.tool,
                                ...(call.aside !== undefined ? { aside: call.aside } : {}),
                                arguments: call.arguments,
                            }),
                        },
                    }));
                }

                const chunks = [
                    `data: ${JSON.stringify({
                        id: `chatcmpl-e2e-${recorded.index}`,
                        object: "chat.completion.chunk",
                        created: Math.floor(Date.now() / 1000),
                        model: recorded.model,
                        choices: [{ index: 0, delta, finish_reason: finishReason }],
                    })}`,
                    `data: ${JSON.stringify({
                        id: `chatcmpl-e2e-${recorded.index}`,
                        object: "chat.completion.chunk",
                        created: Math.floor(Date.now() / 1000),
                        model: recorded.model,
                        choices: [],
                        usage: { prompt_tokens: 120, completion_tokens: 40, total_tokens: 160 },
                    })}`,
                    "data: [DONE]",
                ];
                res.writeHead(200, {
                    "Content-Type": "text/event-stream; charset=utf-8",
                    "Cache-Control": "no-store",
                });
                res.end(`${chunks.join("\n\n")}\n\n`);
                return;
            }
            res.writeHead(404, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ error: `Not found: ${req.method} ${url.pathname}` }));
        })().catch((err: unknown) => {
            if (!res.headersSent) {
                res.writeHead(500, { "Content-Type": "application/json" });
            }
            res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
        });
    });

    await new Promise<void>((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
    const port = (server.address() as AddressInfo).port;
    const origin = `http://127.0.0.1:${port}`;

    return {
        origin,
        baseUrl: `${origin}/v1`,
        modelId,
        requests,
        setHandler(nextHandler: ScriptedLlmHandler): void {
            handler = nextHandler;
        },
        close(): Promise<void> {
            return new Promise<void>((resolveClose) => {
                server.close(() => resolveClose());
                server.closeAllConnections();
            });
        },
    };
}

export interface FakeTelegramInlineButton {
    readonly text: string;
    readonly callback_data?: string;
    readonly url?: string;
}

export interface FakeTelegramMessage {
    readonly messageId: number;
    readonly chatId: string;
    readonly threadId: number | null;
    readonly replyToMessageId: number | null;
    readonly text: string;
    readonly parseMode: string | null;
    readonly inlineKeyboard: readonly (readonly FakeTelegramInlineButton[])[] | null;
}

export interface FakeTelegramEdit {
    readonly chatId: string;
    readonly messageId: number;
    readonly inlineMessageId: string | null;
    readonly text: string;
    readonly parseMode: string | null;
    readonly inlineKeyboard: readonly (readonly FakeTelegramInlineButton[])[] | null;
}

export interface FakeTelegramInlineAnswer {
    readonly inlineQueryId: string;
    readonly results: readonly Record<string, unknown>[];
    readonly cacheTime: number | null;
    readonly isPersonal: boolean | null;
    readonly button: { readonly text?: string; readonly start_parameter?: string } | null;
}

export interface FakeTelegramReaction {
    readonly chatId: string;
    readonly messageId: number;
    readonly emoji: string;
}

export interface FakeTelegramCallbackAnswer {
    readonly callbackQueryId: string;
    readonly text: string | null;
    readonly showAlert: boolean;
}

export interface FakeTelegramMedia {
    readonly messageId: number;
    readonly method: "sendPhoto" | "sendDocument" | "sendAudio" | "sendVideo";
    readonly chatId: string;
    readonly threadId: number | null;
    readonly replyToMessageId: number | null;
    readonly caption: string | null;
    readonly parseMode: string | null;
    readonly isMultipart: boolean;
    readonly mediaRef: string | null;
    readonly fileName: string | null;
    readonly mimeType: string | null;
    readonly bytes: Buffer | null;
}

export interface FakeTelegramServer {
    readonly origin: string;
    readonly botToken: string;
    readonly botHandle: string;
    readonly botId: number;
    readonly sentMessages: FakeTelegramMessage[];
    readonly sentMedia: FakeTelegramMedia[];
    readonly editedMessages: FakeTelegramEdit[];
    readonly inlineAnswers: FakeTelegramInlineAnswer[];
    readonly reactions: FakeTelegramReaction[];
    readonly chatActions: Array<{ chatId: string; action: string; threadId: number | null }>;
    readonly callbackAnswers: FakeTelegramCallbackAnswer[];
    readonly downloadedFiles: string[];
    readonly deletedMessages: Array<{ readonly chatId: string; readonly messageIds: readonly number[] }>;
    readonly menuButtons: Array<{
        readonly chatId: string | null;
        readonly menuButton: Record<string, unknown>;
    }>;
    readonly roles: Map<string, string>;
    readonly botAdminRights: Map<string, Record<string, boolean>>;
    readonly chatTypes: Map<string, string>;
    readonly files: Map<string, { readonly filePath: string; readonly bytes: Buffer }>;
    pushUpdate(update: Record<string, unknown>): void;
    close(): Promise<void>;
}

export async function startFakeTelegramServer(
    options: {
        readonly botToken?: string;
        readonly botHandle?: string;
        readonly botId?: number;
        readonly canReadAllGroupMessages?: boolean;
    } = {},
): Promise<FakeTelegramServer> {
    const botToken = options.botToken ?? "123456:fake-telegram-e2e-token";
    const botHandle = options.botHandle ?? "plurnkbot";
    const botId = options.botId ?? 999000;
    const canReadAllGroupMessages = options.canReadAllGroupMessages ?? true;

    let nextMessageId = 1000;
    let nextUpdateId = 1;
    const sentMessages: FakeTelegramMessage[] = [];
    const sentMedia: FakeTelegramMedia[] = [];
    const editedMessages: FakeTelegramEdit[] = [];
    const inlineAnswers: FakeTelegramInlineAnswer[] = [];
    const reactions: FakeTelegramReaction[] = [];
    const chatActions: Array<{ chatId: string; action: string; threadId: number | null }> = [];
    const callbackAnswers: FakeTelegramCallbackAnswer[] = [];
    const downloadedFiles: string[] = [];
    const deletedMessages: Array<{ readonly chatId: string; readonly messageIds: readonly number[] }> = [];
    const menuButtons: Array<{
        readonly chatId: string | null;
        readonly menuButton: Record<string, unknown>;
    }> = [];
    const roles = new Map<string, string>();
    const botAdminRights = new Map<string, Record<string, boolean>>();
    const chatTypes = new Map<string, string>();
    const files = new Map<string, { readonly filePath: string; readonly bytes: Buffer }>();
    const pendingUpdates: Array<Record<string, unknown>> = [];
    const updateWaiters = new Set<() => void>();

    const wakeWaiters = (): void => {
        for (const wake of updateWaiters) {
            wake();
        }
        updateWaiters.clear();
    };

    const sendOk = (res: ServerResponse, result: unknown): void => {
        res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ ok: true, result }));
    };

    const server = createServer((req: IncomingMessage, res: ServerResponse) => {
        void (async () => {
            const url = new URL(req.url ?? "/", "http://127.0.0.1");
            const filePrefix = `/file/bot${botToken}/`;
            if (req.method === "GET" && url.pathname.startsWith(filePrefix)) {
                const filePath = decodeURIComponent(url.pathname.slice(filePrefix.length));
                downloadedFiles.push(filePath);
                const found = [...files.values()].find((entry) => entry.filePath === filePath);
                if (!found) {
                    res.writeHead(404).end("file not found");
                    return;
                }
                res.writeHead(200, {
                    "Content-Type": "application/octet-stream",
                    "Content-Length": String(found.bytes.byteLength),
                });
                res.end(found.bytes);
                return;
            }

            const apiPrefix = `/bot${botToken}/`;
            if (!url.pathname.startsWith(apiPrefix)) {
                res.writeHead(401, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ ok: false, error_code: 401, description: "Unauthorized" }));
                return;
            }
            const method = url.pathname.slice(apiPrefix.length);
            const contentType = String(req.headers["content-type"] ?? "");
            const rawBuffer = req.method === "POST" ? await readRequestBodyBuffer(req) : Buffer.alloc(0);

            if (
                method === "sendPhoto" ||
                method === "sendDocument" ||
                method === "sendAudio" ||
                method === "sendVideo"
            ) {
                const fieldMap = {
                    sendPhoto: "photo",
                    sendDocument: "document",
                    sendAudio: "audio",
                    sendVideo: "video",
                } as const;
                const mediaField = fieldMap[method];
                const messageId = nextMessageId++;

                if (contentType.toLowerCase().includes("multipart/form-data")) {
                    const formReq = new Request("http://127.0.0.1/", {
                        method: "POST",
                        headers: { "content-type": contentType },
                        body: new Uint8Array(rawBuffer),
                    });
                    const form = await formReq.formData();
                    const chatId = String(form.get("chat_id") ?? "");
                    const rawThread = form.get("message_thread_id");
                    const threadId =
                        typeof rawThread === "string" && /^\d+$/u.test(rawThread)
                            ? Number(rawThread)
                            : null;
                    const rawReplyParams = form.get("reply_parameters");
                    let replyTo: number | null = null;
                    if (typeof rawReplyParams === "string" && rawReplyParams.trim().length > 0) {
                        const parsedReply = JSON.parse(rawReplyParams) as { message_id?: unknown };
                        if (typeof parsedReply.message_id === "number") {
                            replyTo = parsedReply.message_id;
                        }
                    }
                    const rawCaption = form.get("caption");
                    const rawParseMode = form.get("parse_mode");
                    const uploaded = form.get(mediaField);
                    let fileName: string | null = null;
                    let mimeType: string | null = null;
                    let bytes: Buffer | null = null;
                    let mediaRef: string | null = null;
                    if (uploaded instanceof File) {
                        fileName = uploaded.name;
                        mimeType = uploaded.type || null;
                        bytes = Buffer.from(await uploaded.arrayBuffer());
                    } else if (typeof uploaded === "string") {
                        mediaRef = uploaded;
                    }
                    sentMedia.push({
                        messageId,
                        method,
                        chatId,
                        threadId,
                        replyToMessageId: replyTo,
                        caption: typeof rawCaption === "string" ? rawCaption : null,
                        parseMode: typeof rawParseMode === "string" ? rawParseMode : null,
                        isMultipart: true,
                        mediaRef,
                        fileName,
                        mimeType,
                        bytes,
                    });
                    sendOk(res, {
                        message_id: messageId,
                        date: Math.floor(Date.now() / 1000),
                        chat: {
                            id: Number(chatId),
                            type: Number(chatId) < 0 ? "supergroup" : "private",
                        },
                        ...(typeof rawCaption === "string" ? { caption: rawCaption } : {}),
                    });
                    return;
                }

                const jsonBody =
                    rawBuffer.byteLength > 0
                        ? (JSON.parse(rawBuffer.toString("utf8")) as Record<string, unknown>)
                        : {};
                const replyParams = jsonBody.reply_parameters as { message_id?: number } | undefined;
                sentMedia.push({
                    messageId,
                    method,
                    chatId: String(jsonBody.chat_id ?? ""),
                    threadId:
                        typeof jsonBody.message_thread_id === "number"
                            ? jsonBody.message_thread_id
                            : null,
                    replyToMessageId:
                        typeof replyParams?.message_id === "number" ? replyParams.message_id : null,
                    caption: typeof jsonBody.caption === "string" ? jsonBody.caption : null,
                    parseMode: typeof jsonBody.parse_mode === "string" ? jsonBody.parse_mode : null,
                    isMultipart: false,
                    mediaRef:
                        typeof jsonBody[mediaField] === "string"
                            ? (jsonBody[mediaField] as string)
                            : null,
                    fileName: null,
                    mimeType: null,
                    bytes: null,
                });
                sendOk(res, {
                    message_id: messageId,
                    date: Math.floor(Date.now() / 1000),
                    chat: {
                        id: Number(jsonBody.chat_id),
                        type: Number(jsonBody.chat_id) < 0 ? "supergroup" : "private",
                    },
                });
                return;
            }

            const rawBody = rawBuffer.toString("utf8");
            const body =
                rawBody.trim().length > 0 ? (JSON.parse(rawBody) as Record<string, unknown>) : {};

            if (method === "getMe") {
                sendOk(res, {
                    id: botId,
                    is_bot: true,
                    first_name: "Plurnkbot",
                    username: botHandle,
                    can_join_groups: true,
                    can_read_all_group_messages: canReadAllGroupMessages,
                });
                return;
            }
            if (
                method === "deleteWebhook" ||
                method === "setWebhook" ||
                method === "setMyCommands"
            ) {
                sendOk(res, true);
                return;
            }
            if (method === "setChatMenuButton") {
                const rawChatId = body.chat_id;
                menuButtons.push({
                    chatId:
                        typeof rawChatId === "string" || typeof rawChatId === "number"
                            ? String(rawChatId)
                            : null,
                    menuButton:
                        typeof body.menu_button === "object" && body.menu_button !== null
                            ? (body.menu_button as Record<string, unknown>)
                            : {},
                });
                sendOk(res, true);
                return;
            }
            if (method === "getUpdates") {
                const offset = typeof body.offset === "number" ? body.offset : 0;
                const drain = (): Array<Record<string, unknown>> => {
                    const ready = pendingUpdates.filter(
                        (u) => typeof u.update_id === "number" && u.update_id >= offset,
                    );
                    if (ready.length > 0) {
                        pendingUpdates.length = 0;
                    }
                    return ready;
                };
                let batch = drain();
                if (batch.length === 0) {
                    await new Promise<void>((resolveWait) => {
                        const timer = setTimeout(() => {
                            updateWaiters.delete(onWake);
                            resolveWait();
                        }, 150);
                        const onWake = (): void => {
                            clearTimeout(timer);
                            resolveWait();
                        };
                        updateWaiters.add(onWake);
                        req.once("close", onWake);
                    });
                    batch = drain();
                }
                if (!res.writableEnded) {
                    sendOk(res, batch);
                }
                return;
            }
            if (method === "getChat") {
                const chatId = String(body.chat_id ?? "");
                const numId = Number(chatId);
                sendOk(res, {
                    id: numId,
                    type: chatTypes.get(chatId) ?? (numId < 0 ? "supergroup" : "private"),
                    title: `Chat ${chatId}`,
                });
                return;
            }
            if (method === "getChatMemberCount") {
                sendOk(res, 12);
                return;
            }
            if (method === "getChatAdministrators") {
                const chatId = String(body.chat_id ?? "");
                const out: Array<Record<string, unknown>> = [];
                for (const [key, role] of roles.entries()) {
                    if (key.startsWith(`${chatId}:`) && (role === "creator" || role === "administrator")) {
                        const uid = Number(key.slice(chatId.length + 1));
                        out.push({
                            status: role,
                            user: { id: uid, is_bot: uid === botId, first_name: `User${uid}` },
                        });
                    }
                }
                sendOk(res, out);
                return;
            }
            if (method === "getChatMember") {
                const chatId = String(body.chat_id ?? "");
                const userId = String(body.user_id ?? "");
                if (Number(userId) === botId && botAdminRights.has(chatId)) {
                    sendOk(res, {
                        status: "administrator",
                        user: { id: botId, is_bot: true, first_name: "Plurnkbot" },
                        ...botAdminRights.get(chatId)!,
                    });
                    return;
                }
                const status = roles.get(`${chatId}:${userId}`) ?? "member";
                sendOk(res, {
                    status,
                    user: { id: Number(userId), is_bot: Number(userId) === botId, first_name: "User" },
                });
                return;
            }
            if (method === "deleteMessage") {
                deletedMessages.push({
                    chatId: String(body.chat_id ?? ""),
                    messageIds: [Number(body.message_id ?? 0)],
                });
                sendOk(res, true);
                return;
            }
            if (method === "deleteMessages") {
                deletedMessages.push({
                    chatId: String(body.chat_id ?? ""),
                    messageIds: Array.isArray(body.message_ids)
                        ? (body.message_ids as number[]).map(Number)
                        : [],
                });
                sendOk(res, true);
                return;
            }
            if (method === "sendChatAction") {
                chatActions.push({
                    chatId: String(body.chat_id ?? ""),
                    action: String(body.action ?? ""),
                    threadId: typeof body.message_thread_id === "number" ? body.message_thread_id : null,
                });
                sendOk(res, true);
                return;
            }
            if (method === "setMessageReaction") {
                const reactionArr = Array.isArray(body.reaction)
                    ? (body.reaction as Array<{ emoji?: string }>)
                    : [];
                reactions.push({
                    chatId: String(body.chat_id ?? ""),
                    messageId: Number(body.message_id ?? 0),
                    emoji: String(reactionArr[0]?.emoji ?? ""),
                });
                sendOk(res, true);
                return;
            }
            if (method === "sendMessage") {
                const messageId = nextMessageId++;
                const replyMarkup = body.reply_markup as
                    | { inline_keyboard?: FakeTelegramInlineButton[][] }
                    | undefined;
                const replyParams = body.reply_parameters as { message_id?: number } | undefined;
                const replyTo =
                    typeof replyParams?.message_id === "number"
                        ? replyParams.message_id
                        : typeof body.reply_to_message_id === "number"
                          ? body.reply_to_message_id
                          : null;
                sentMessages.push({
                    messageId,
                    chatId: String(body.chat_id ?? ""),
                    threadId: typeof body.message_thread_id === "number" ? body.message_thread_id : null,
                    replyToMessageId: replyTo,
                    text: String(body.text ?? ""),
                    parseMode: typeof body.parse_mode === "string" ? body.parse_mode : null,
                    inlineKeyboard: replyMarkup?.inline_keyboard ?? null,
                });
                sendOk(res, {
                    message_id: messageId,
                    date: Math.floor(Date.now() / 1000),
                    chat: { id: Number(body.chat_id), type: Number(body.chat_id) < 0 ? "supergroup" : "private" },
                    text: String(body.text ?? ""),
                });
                return;
            }
            if (method === "editMessageText") {
                const replyMarkup = body.reply_markup as
                    | { inline_keyboard?: FakeTelegramInlineButton[][] }
                    | undefined;
                editedMessages.push({
                    chatId: String(body.chat_id ?? ""),
                    messageId: Number(body.message_id ?? 0),
                    inlineMessageId:
                        typeof body.inline_message_id === "string" ? body.inline_message_id : null,
                    text: String(body.text ?? ""),
                    parseMode: typeof body.parse_mode === "string" ? body.parse_mode : null,
                    inlineKeyboard: replyMarkup?.inline_keyboard ?? null,
                });
                sendOk(res, true);
                return;
            }
            if (method === "answerInlineQuery") {
                inlineAnswers.push({
                    inlineQueryId: String(body.inline_query_id ?? ""),
                    results: Array.isArray(body.results)
                        ? (body.results as Record<string, unknown>[])
                        : [],
                    cacheTime: typeof body.cache_time === "number" ? body.cache_time : null,
                    isPersonal: typeof body.is_personal === "boolean" ? body.is_personal : null,
                    button:
                        typeof body.button === "object" && body.button !== null
                            ? (body.button as { text?: string; start_parameter?: string })
                            : null,
                });
                sendOk(res, true);
                return;
            }
            if (method === "answerCallbackQuery") {
                callbackAnswers.push({
                    callbackQueryId: String(body.callback_query_id ?? ""),
                    text: typeof body.text === "string" ? body.text : null,
                    showAlert: body.show_alert === true,
                });
                sendOk(res, true);
                return;
            }
            if (method === "getFile") {
                const fileId = String(body.file_id ?? "");
                const found = files.get(fileId);
                if (!found) {
                    res.writeHead(400, { "Content-Type": "application/json" });
                    res.end(JSON.stringify({ ok: false, error_code: 400, description: "Bad Request: invalid file_id" }));
                    return;
                }
                sendOk(res, {
                    file_id: fileId,
                    file_unique_id: `uniq_${fileId}`,
                    file_size: found.bytes.byteLength,
                    file_path: found.filePath,
                });
                return;
            }
            sendOk(res, true);
        })().catch((err: unknown) => {
            if (!res.headersSent) {
                res.writeHead(500, { "Content-Type": "application/json" });
            }
            res.end(JSON.stringify({ ok: false, description: err instanceof Error ? err.message : String(err) }));
        });
    });

    await new Promise<void>((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
    const port = (server.address() as AddressInfo).port;

    return {
        origin: `http://127.0.0.1:${port}`,
        botToken,
        botHandle,
        botId,
        sentMessages,
        sentMedia,
        editedMessages,
        inlineAnswers,
        reactions,
        chatActions,
        callbackAnswers,
        downloadedFiles,
        deletedMessages,
        roles,
        botAdminRights,
        chatTypes,
        files,
        menuButtons,
        pushUpdate(update: Record<string, unknown>): void {
            const withId =
                typeof update.update_id === "number"
                    ? update
                    : { ...update, update_id: nextUpdateId++ };
            pendingUpdates.push(withId);
            wakeWaiters();
        },
        close(): Promise<void> {
            wakeWaiters();
            return new Promise<void>((resolveClose) => {
                server.close(() => resolveClose());
                server.closeAllConnections();
            });
        },
    };
}

export async function getFreePort(): Promise<number> {
    return await new Promise<number>((resolvePort, rejectPort) => {
        const srv = createNetServer();
        srv.once("error", rejectPort);
        srv.listen(0, "127.0.0.1", () => {
            const port = (srv.address() as AddressInfo).port;
            srv.close(() => resolvePort(port));
        });
    });
}

export async function waitFor(
    predicate: () => boolean,
    label: string,
    timeoutMs = 20_000,
    intervalMs = 25,
): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!predicate()) {
        if (Date.now() > deadline) {
            throw new Error(`Timed out after ${timeoutMs}ms waiting for: ${label}`);
        }
        await new Promise<void>((resolveDelay) => setTimeout(resolveDelay, intervalMs));
    }
}
