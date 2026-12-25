// {§plurnkbot-runner} {§plurnkbot-chat-bridge} {§plurnkbot-mcp}
// Standalone single-user Plurnkbot runner: wires ChatBridge, PlurnkAcpBridge,
// PlurnkbotMcpServer, and either an injected ChatAdapter or the built-in TelegramAdapter
// (long-polling default or HKDF-verified webhook ingress).
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { InFlightTracker, writeHttpProblem } from "@plurnk/plurnk-contracts/port";
import { ConfigurationError } from "@plurnk/plurnk-meta";
import TelegramAdapter from "./adapters/telegram/TelegramAdapter.ts";
import TelegramClient, {
    fetchTelegramBotProfile,
    TELEGRAM_WEBHOOK_PATH,
    type TelegramTransport,
} from "./adapters/telegram/TelegramClient.ts";
import TelegramPoller from "./adapters/telegram/TelegramPoller.ts";
import type { ChatAdapter } from "./chat/ChatAdapter.ts";
import ChatBridge, {
    DEFAULT_PRIVATE_BOT_COMMANDS,
    resolveGroupBotCommands,
} from "./chat/ChatBridge.ts";
import { SqliteChatStateStore, type ChatStateStore } from "./chat/ChatStateStore.ts";
import PlurnkAcpBridge, { type AcpBridgePort } from "./chat/PlurnkAcpBridge.ts";
import { SingleServiceBackend, type PlurnkBackend } from "./chat/PlurnkBackend.ts";
import type { PlurnkbotConfig } from "./Config.ts";
import HttpError from "./HttpError.ts";
import PlurnkbotMcpServer, {
    MCP_ENDPOINT_PATH,
    type McpToolInvocationContext,
} from "./mcp/PlurnkbotMcpServer.ts";

export const DEFAULT_MINI_APP_MENU_BUTTON_TEXT = "Open Plurnk";

export interface DiagnosticEvent {
    readonly level: "info" | "warn" | "error";
    readonly event: string;
    readonly detail?: string;
}

export interface PlurnkbotStartSummary {
    readonly botHandle: string;
    readonly engine: string;
    readonly transport: "polling" | "webhook";
    readonly httpUrl: string | null;
    readonly mcpUrl: string | null;
}

export interface PlurnkbotOptions {
    readonly config: PlurnkbotConfig;
    readonly store?: ChatStateStore;
    readonly backend?: PlurnkBackend;
    readonly adapter?: ChatAdapter;
    readonly telegram?: TelegramTransport;
    readonly acpBridge?: AcpBridgePort;
    readonly fetchImpl?: typeof globalThis.fetch;
    readonly onDiagnostic?: (event: DiagnosticEvent) => void;
    readonly onMcpToolInvoked?: (context: McpToolInvocationContext) => void;
}

function writeProblem(res: ServerResponse, error: HttpError): void {
    writeHttpProblem(res, error.toProblem(), {
        "x-content-type-options": "nosniff",
        ...error.headers,
    });
}

function writeHealth(res: ServerResponse, ok: boolean): void {
    const status = ok ? 200 : 503;
    const body = `${JSON.stringify({ status: ok ? "ok" : "stopping" })}\n`;
    res.writeHead(status, {
        "Cache-Control": "no-store",
        "Content-Length": String(Buffer.byteLength(body, "utf8")),
        "Content-Type": "application/json; charset=utf-8",
        "X-Content-Type-Options": "nosniff",
    });
    res.end(body);
}

export default class Plurnkbot {
    readonly #config: PlurnkbotConfig;
    readonly #providedStore: ChatStateStore | undefined;
    readonly #providedBackend: PlurnkBackend | undefined;
    readonly #providedAdapter: ChatAdapter | undefined;
    readonly #providedTelegram: TelegramTransport | undefined;
    readonly #providedAcpBridge: AcpBridgePort | undefined;
    readonly #fetchImpl: typeof globalThis.fetch | undefined;
    readonly #onDiagnostic: ((event: DiagnosticEvent) => void) | undefined;
    readonly #onMcpToolInvoked: ((context: McpToolInvocationContext) => void) | undefined;

    #store: ChatStateStore | null = null;
    #ownsStore = false;
    #acpBridge: AcpBridgePort | null = null;
    #adapter: ChatAdapter | null = null;
    #telegramAdapter: TelegramAdapter | null = null;
    #chatBridge: ChatBridge | null = null;
    #mcpServer: PlurnkbotMcpServer | null = null;
    #poller: TelegramPoller | null = null;
    #server: Server | null = null;
    #httpUrl: string | null = null;
    #botHandle: string | null = null;
    #stopping = false;
    readonly #inFlight = new InFlightTracker();

    constructor(options: PlurnkbotOptions) {
        this.#config = options.config;
        this.#providedStore = options.store;
        this.#providedBackend = options.backend;
        this.#providedAdapter = options.adapter;
        this.#providedTelegram = options.telegram;
        this.#providedAcpBridge = options.acpBridge;
        this.#fetchImpl = options.fetchImpl;
        this.#onDiagnostic = options.onDiagnostic;
        this.#onMcpToolInvoked = options.onMcpToolInvoked;
    }

    get httpUrl(): string | null {
        return this.#httpUrl;
    }

    get botHandle(): string {
        if (this.#botHandle === null) {
            throw new Error("Plurnkbot has not been started.");
        }
        return this.#botHandle;
    }

    get chatBridge(): ChatBridge {
        if (this.#chatBridge === null) {
            throw new Error("Plurnkbot has not been started.");
        }
        return this.#chatBridge;
    }

    get adapter(): ChatAdapter {
        if (this.#adapter === null) {
            throw new Error("Plurnkbot has not been started.");
        }
        return this.#adapter;
    }

    get telegramAdapter(): TelegramAdapter | null {
        return this.#telegramAdapter;
    }

    get mcpServer(): PlurnkbotMcpServer | null {
        return this.#mcpServer;
    }

    async start(): Promise<PlurnkbotStartSummary> {
        if (this.#chatBridge !== null && this.#botHandle !== null && this.#adapter !== null) {
            return {
                botHandle: this.#botHandle,
                engine: this.#adapter.engine,
                transport: this.#config.transport,
                httpUrl: this.#httpUrl,
                mcpUrl:
                    this.#config.mcpEnabled && this.#httpUrl !== null
                        ? `${this.#httpUrl}${MCP_ENDPOINT_PATH}`
                        : null,
            };
        }

        if (this.#providedBackend === undefined && this.#config.ownerTgids.length === 0) {
            throw new ConfigurationError(
                "PLURNKBOT_OWNER_TGIDS",
                "PLURNKBOT_OWNER_TGIDS must contain at least one authorized owner ID.",
            );
        }
        if (
            this.#config.mcpEnabled &&
            this.#providedBackend === undefined &&
            this.#config.secrets.mcpToken === null
        ) {
            throw new ConfigurationError(
                "PLURNKBOT_MCP_TOKEN",
                "PLURNKBOT_MCP_TOKEN is required when PLURNKBOT_MCP_ENABLED=1.",
            );
        }

        const resolved = await this.#resolveAdapter();
        const adapter = resolved.adapter;
        const botHandle = adapter.botHandle;
        this.#adapter = adapter;
        this.#telegramAdapter = resolved.telegramAdapter;
        this.#botHandle = botHandle;

        let openedStore: ChatStateStore | null = null;
        try {
            if (this.#providedStore !== undefined) {
                this.#store = this.#providedStore;
                this.#ownsStore = false;
            } else {
                openedStore = await SqliteChatStateStore.open(this.#config.dbPath);
                this.#store = openedStore;
                this.#ownsStore = true;
            }

            const backend: PlurnkBackend =
                this.#providedBackend ??
                new SingleServiceBackend({
                    plurnkUrl: this.#config.plurnkUrl,
                    ownerIds: this.#config.ownerTgids,
                    authToken: this.#config.secrets.plurnkAuthToken,
                    publicUrl: this.#config.plurnkPublicUrl,
                    mcpToken: this.#config.secrets.mcpToken,
                    discoverRemoteWorkspaces: true,
                });

            const acpBridge =
                this.#providedAcpBridge ??
                new PlurnkAcpBridge({
                    ...(this.#fetchImpl !== undefined ? { fetchImpl: this.#fetchImpl } : {}),
                    maxMediaBytes: this.#config.maxMediaBytes,
                    onReply: async (reply) => {
                        await this.#chatBridge?.deliverAcpReply(reply);
                    },
                    onProposal: async (proposal) => {
                        await this.#chatBridge?.deliverProposal(proposal);
                    },
                    onElicitation: async (elicitation) => {
                        await this.#chatBridge?.deliverElicitation(elicitation);
                    },
                    onLoopState: (event) => {
                        this.#chatBridge?.handleLoopState(event);
                    },
                    onWorkspaceDeleted: async (event) => {
                        await this.#chatBridge?.handleWorkspaceDeleted(event);
                    },
                    onWorkspaceRenamed: async (event) => {
                        await this.#chatBridge?.handleWorkspaceRenamed(event);
                    },
                    onStorageChanged: async (event) => {
                        await this.#chatBridge?.handleStorageChanged(event);
                    },
                    onError: (ownerId, stage, error) => {
                        this.#onDiagnostic?.({
                            level: "warn",
                            event: `acp.${stage}`,
                            detail: `owner=${ownerId} ${error instanceof Error ? error.message : String(error)}`,
                        });
                    },
                });
            this.#acpBridge = acpBridge;

            const chatBridge = new ChatBridge({
                botHandle,
                store: this.#store,
                backend,
                adapter,
                acpBridge,
                typingInitialDelayMs: this.#config.typingInitialDelayMs,
                typingIntervalMs: this.#config.typingIntervalMs,
                wakeDebounceMs: this.#config.wakeDebounceMs,
                streamBatchMs: this.#config.streamBatchMs,
                streamBatchMaxLines: this.#config.streamBatchMaxLines,
                mcpAlias: this.#config.mcpEnabled ? this.#config.mcpAlias : null,
                maxMediaBytes: this.#config.maxMediaBytes,
                allowPublicRooms: this.#config.allowPublicRooms,
                groupWake: this.#config.groupWake,
                groupProposals: this.#config.groupProposals,
                onError: (stage, error) => {
                    this.#onDiagnostic?.({
                        level: "warn",
                        event: `${adapter.engine}.${stage}`,
                        detail: error instanceof Error ? error.message : String(error),
                    });
                },
            });
            this.#chatBridge = chatBridge;

            if (this.#config.mcpEnabled) {
                this.#mcpServer = new PlurnkbotMcpServer({
                    store: this.#store,
                    authenticateToken: async (token) =>
                        (await backend.authenticateMcpToken?.(token)) ?? null,
                    adapter,
                    ...(backend.resolveOwnerChatUserId !== undefined
                        ? {
                              resolveOwnerChatUserId: (ownerId, engine) =>
                                  backend.resolveOwnerChatUserId!(ownerId, engine),
                          }
                        : {}),
                    maxMediaBytes: this.#config.maxMediaBytes,
                    onGroupMessageSent: async (
                        workspace,
                        text,
                        messageId,
                        dateSec,
                        replyToMessageId,
                        sessionName,
                    ) => {
                        await chatBridge.recordOutboundGroupMessage(
                            workspace,
                            text,
                            messageId,
                            dateSec,
                            replyToMessageId,
                            sessionName,
                        );
                    },
                    ...(this.#onMcpToolInvoked !== undefined
                        ? { onToolInvoked: this.#onMcpToolInvoked }
                        : {}),
                });
            }

            const needsHttp =
                (this.#telegramAdapter !== null && this.#config.transport === "webhook") ||
                this.#config.mcpEnabled;
            if (needsHttp) {
                this.#httpUrl = await this.#startHttpServer();
            }

            if (this.#telegramAdapter !== null) {
                const tgAdapter = this.#telegramAdapter;
                if (this.#config.transport === "polling") {
                    const poller = new TelegramPoller({
                        telegram: tgAdapter.transport,
                        timeoutSec: this.#config.pollTimeoutSec,
                        dropPendingUpdates: this.#config.pollDropPending,
                        onUpdate: async (rawUpdate) => {
                            await tgAdapter.ingestUpdate(rawUpdate, chatBridge);
                        },
                        onError: (error) => {
                            this.#onDiagnostic?.({
                                level: "warn",
                                event: "telegram.polling",
                                detail: error instanceof Error ? error.message : String(error),
                            });
                        },
                    });
                    await poller.start();
                    this.#poller = poller;
                } else if (this.#config.telegramSetWebhook && this.#config.publicOrigin !== null) {
                    await tgAdapter.transport.registerWebhook(
                        `${this.#config.publicOrigin}${TELEGRAM_WEBHOOK_PATH}`,
                    );
                }
            }

            if (adapter.registerCommands !== undefined) {
                await adapter
                    .registerCommands(DEFAULT_PRIVATE_BOT_COMMANDS, "private")
                    .catch((error: unknown) => {
                        this.#onDiagnostic?.({
                            level: "warn",
                            event: `${adapter.engine}.commands.private`,
                            detail: error instanceof Error ? error.message : String(error),
                        });
                    });
                await adapter
                    .registerCommands(
                        resolveGroupBotCommands({
                            discoverRemoteWorkspaces: backend.discoverRemoteWorkspaces === true,
                        }),
                        "group",
                    )
                    .catch((error: unknown) => {
                        this.#onDiagnostic?.({
                            level: "warn",
                            event: `${adapter.engine}.commands.group`,
                            detail: error instanceof Error ? error.message : String(error),
                        });
                    });
            }

            if (
                adapter.capabilities.miniAppMenuButton === true &&
                adapter.setMiniAppMenuButton !== undefined &&
                this.#config.plurnkPublicUrl !== null
            ) {
                if (this.#config.plurnkPublicUrl.startsWith("https://")) {
                    await adapter
                        .setMiniAppMenuButton({
                            text: DEFAULT_MINI_APP_MENU_BUTTON_TEXT,
                            url: this.#config.plurnkPublicUrl,
                        })
                        .catch((error: unknown) => {
                            this.#onDiagnostic?.({
                                level: "warn",
                                event: `${adapter.engine}.menu_button`,
                                detail: error instanceof Error ? error.message : String(error),
                            });
                        });
                } else {
                    this.#onDiagnostic?.({
                        level: "warn",
                        event: `${adapter.engine}.menu_button.skipped`,
                        detail: `PLURNK_PUBLIC_URL (${this.#config.plurnkPublicUrl}) is not https:; skipping Mini App menu button registration.`,
                    });
                }
            }

            return {
                botHandle,
                engine: adapter.engine,
                transport: this.#config.transport,
                httpUrl: this.#httpUrl,
                mcpUrl:
                    this.#config.mcpEnabled && this.#httpUrl !== null
                        ? `${this.#httpUrl}${MCP_ENDPOINT_PATH}`
                        : null,
            };
        } catch (error) {
            if (this.#poller !== null) {
                await this.#poller.stop().catch(() => undefined);
                this.#poller = null;
            }
            if (this.#server !== null) {
                await this.#closeHttpServer().catch(() => undefined);
            }
            if (this.#mcpServer !== null) {
                await this.#mcpServer.close().catch(() => undefined);
                this.#mcpServer = null;
            }
            if (this.#acpBridge !== null) {
                await this.#acpBridge.stopAll().catch(() => undefined);
                this.#acpBridge = null;
            }
            if (openedStore !== null) {
                await openedStore.close?.().catch(() => undefined);
                this.#store = null;
                this.#ownsStore = false;
            }
            this.#chatBridge = null;
            this.#adapter = null;
            this.#telegramAdapter = null;
            this.#botHandle = null;
            throw error;
        }
    }

    async stop(): Promise<void> {
        this.#stopping = true;
        if (this.#poller !== null) {
            await this.#poller.stop();
            this.#poller = null;
        }
        if (this.#mcpServer !== null) {
            await this.#mcpServer.close();
            this.#mcpServer = null;
        }
        if (this.#server !== null) {
            await this.#closeHttpServer();
        }
        if (this.#chatBridge !== null) {
            await this.#chatBridge.drain(this.#config.stopTimeoutMs);
            this.#chatBridge = null;
        }
        if (this.#acpBridge !== null) {
            await this.#acpBridge.stopAll();
            this.#acpBridge = null;
        }
        if (this.#ownsStore && this.#store !== null) {
            await this.#store.close?.();
            this.#store = null;
            this.#ownsStore = false;
        }
        if (this.#adapter !== null) {
            await this.#adapter.close?.();
        }
        this.#adapter = null;
        this.#telegramAdapter = null;
        this.#httpUrl = null;
        this.#botHandle = null;
        this.#stopping = false;
    }

    async #resolveAdapter(): Promise<{
        readonly adapter: ChatAdapter;
        readonly telegramAdapter: TelegramAdapter | null;
    }> {
        if (this.#providedAdapter !== undefined) {
            return {
                adapter: this.#providedAdapter,
                telegramAdapter:
                    this.#providedAdapter instanceof TelegramAdapter ? this.#providedAdapter : null,
            };
        }

        const resolved = await this.#resolveTelegramTransport();
        const telegramAdapter = new TelegramAdapter({
            telegram: resolved.telegram,
            botHandle: resolved.botHandle,
            ...(resolved.canReadAllGroupMessages !== undefined
                ? { canReadAllGroupMessages: resolved.canReadAllGroupMessages }
                : {}),
        });
        return { adapter: telegramAdapter, telegramAdapter };
    }

    async #resolveTelegramTransport(): Promise<{
        readonly telegram: TelegramTransport;
        readonly botHandle: string;
        readonly canReadAllGroupMessages?: boolean;
    }> {
        if (this.#providedTelegram !== undefined) {
            let botHandle = this.#config.botHandle;
            let canReadAllGroupMessages: boolean | undefined;
            if (botHandle === null && this.#providedTelegram.getMe !== undefined) {
                const profile = await this.#providedTelegram.getMe();
                botHandle = profile.username;
                canReadAllGroupMessages = profile.canReadAllGroupMessages;
            }
            if (botHandle === null) {
                throw new ConfigurationError(
                    "PLURNKBOT_BOT_HANDLE",
                    "PLURNKBOT_BOT_HANDLE must be set when TelegramTransport does not implement getMe().",
                );
            }
            return {
                telegram: this.#providedTelegram,
                botHandle,
                ...(canReadAllGroupMessages !== undefined ? { canReadAllGroupMessages } : {}),
            };
        }

        const botToken = this.#config.secrets.telegramBotToken;
        if (botToken === null) {
            throw new ConfigurationError(
                "TELEGRAM_BOT_TOKEN",
                "TELEGRAM_BOT_TOKEN is required to run Plurnkbot.",
            );
        }

        let botHandle = this.#config.botHandle;
        let botUserId: string | undefined;
        let canReadAllGroupMessages: boolean | undefined;
        if (botHandle === null) {
            const profile = await fetchTelegramBotProfile({
                apiOrigin: this.#config.telegramApiOrigin,
                botToken,
                ...(this.#fetchImpl !== undefined ? { fetchImpl: this.#fetchImpl } : {}),
            });
            botHandle = profile.username;
            botUserId = profile.id;
            canReadAllGroupMessages = profile.canReadAllGroupMessages;
        }

        const telegram = new TelegramClient({
            apiOrigin: this.#config.telegramApiOrigin,
            botToken,
            botHandle,
            ...(botUserId !== undefined ? { botUserId } : {}),
            publicOrigin: this.#config.publicOrigin,
            http2: this.#config.telegramHttp2,
            deleteBatchMs: this.#config.deleteBatchMs,
            rateLimit: {
                p2ReserveTokens: this.#config.rateLimitP2Reserve,
            },
            ...(this.#fetchImpl !== undefined ? { fetchImpl: this.#fetchImpl } : {}),
        });
        if (
            canReadAllGroupMessages === undefined &&
            (this.#config.transport === "polling" || this.#config.telegramSetWebhook)
        ) {
            const profile = await telegram.getMe().catch(() => null);
            if (profile?.canReadAllGroupMessages !== undefined) {
                canReadAllGroupMessages = profile.canReadAllGroupMessages;
            }
        }
        return {
            telegram,
            botHandle,
            ...(canReadAllGroupMessages !== undefined ? { canReadAllGroupMessages } : {}),
        };
    }

    async #startHttpServer(): Promise<string> {
        const server = createServer((req, res) => {
            void this.#inFlight.track(this.#handleHttpRequest(req, res));
        });
        this.#server = server;

        await new Promise<void>((resolvePromise, rejectPromise) => {
            server.once("error", rejectPromise);
            server.listen(this.#config.port, this.#config.host, () => {
                server.off("error", rejectPromise);
                resolvePromise();
            });
        });

        const addr = server.address() as AddressInfo;
        const formattedHost = addr.address.includes(":") ? `[${addr.address}]` : addr.address;
        return `http://${formattedHost}:${addr.port}`;
    }

    async #closeHttpServer(): Promise<void> {
        const server = this.#server;
        this.#server = null;
        if (server === null) return;

        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
            await Promise.race([
                this.#inFlight.drain(),
                new Promise<void>((resolve) => {
                    timer = setTimeout(resolve, this.#config.stopTimeoutMs);
                    timer.unref();
                }),
            ]);
        } finally {
            if (timer !== undefined) {
                clearTimeout(timer);
            }
        }

        await new Promise<void>((resolve) => {
            server.close(() => resolve());
            server.closeIdleConnections?.();
        });
    }

    async #handleHttpRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
        try {
            if (this.#stopping) {
                throw new HttpError(
                    503,
                    "service-stopping",
                    "Service Unavailable",
                    "Plurnkbot is shutting down.",
                    { retryable: true },
                );
            }

            const url = new URL(req.url ?? "/", "http://127.0.0.1");
            const pathname = url.pathname;

            if (pathname === "/health") {
                if (req.method !== "GET" && req.method !== "HEAD") {
                    throw new HttpError(
                        405,
                        "method-not-allowed",
                        "Method Not Allowed",
                        `Method ${req.method} is not allowed on /health.`,
                        { headers: { Allow: "GET, HEAD" } },
                    );
                }
                writeHealth(res, true);
                return;
            }

            if (this.#mcpServer !== null && (await this.#mcpServer.handleRoute(req, res, pathname))) {
                return;
            }

            if (
                this.#config.transport === "webhook" &&
                pathname === TELEGRAM_WEBHOOK_PATH &&
                this.#telegramAdapter !== null &&
                this.#chatBridge !== null
            ) {
                if (req.method !== "POST") {
                    throw new HttpError(
                        405,
                        "method-not-allowed",
                        "Method Not Allowed",
                        `Method ${req.method} is not allowed on ${TELEGRAM_WEBHOOK_PATH}.`,
                        { headers: { Allow: "POST" } },
                    );
                }
                await this.#telegramAdapter.handleWebhook(req, res, this.#chatBridge);
                return;
            }

            throw new HttpError(404, "not-found", "Not Found", "The requested resource was not found.");
        } catch (error) {
            if (res.headersSent) {
                res.end();
                return;
            }
            if (error instanceof HttpError) {
                writeProblem(res, error);
                return;
            }
            this.#onDiagnostic?.({
                level: "error",
                event: "http.unhandled",
                detail: error instanceof Error ? error.message : String(error),
            });
            writeProblem(
                res,
                new HttpError(
                    500,
                    "internal-error",
                    "Internal Server Error",
                    "An unexpected internal error occurred.",
                ),
            );
        }
    }
}
