// {§plurnkbot-runner} {§plurnkbot-telegram-bridge} {§plurnkbot-mcp}
// Standalone single-user Plurnkbot runner: long-polling (default) or webhook ingress,
// auto-discovered bot handle via Telegram getMe, and optional loopback Streamable HTTP /mcp server.
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { ConfigurationError } from "@plurnk/plurnk-meta";
import type { PlurnkbotConfig } from "./Config.ts";
import HttpError from "./HttpError.ts";
import PlurnkbotMcpServer, { MCP_ENDPOINT_PATH } from "./mcp/PlurnkbotMcpServer.ts";
import PlurnkAcpBridge, { type AcpBridgePort } from "./telegram/PlurnkAcpBridge.ts";
import { SingleServiceBackend, type PlurnkBackend } from "./telegram/PlurnkBackend.ts";
import TelegramBridge, {
    DEFAULT_GROUP_BOT_COMMANDS,
    DEFAULT_PRIVATE_BOT_COMMANDS,
} from "./telegram/TelegramBridge.ts";
import TelegramClient, {
    fetchTelegramBotProfile,
    TELEGRAM_WEBHOOK_PATH,
    type TelegramTransport,
} from "./telegram/TelegramClient.ts";
import TelegramPoller from "./telegram/TelegramPoller.ts";
import {
    SqliteTelegramStateStore,
    type TelegramStateStore,
} from "./telegram/TelegramStateStore.ts";
import TranscriptStore from "./telegram/TranscriptStore.ts";

export interface DiagnosticEvent {
    readonly level: "info" | "warn" | "error";
    readonly event: string;
    readonly detail?: string;
}

export interface PlurnkbotStartSummary {
    readonly botHandle: string;
    readonly transport: "polling" | "webhook";
    readonly httpUrl: string | null;
    readonly mcpUrl: string | null;
}

export interface PlurnkbotOptions {
    readonly config: PlurnkbotConfig;
    readonly store?: TelegramStateStore;
    readonly backend?: PlurnkBackend;
    readonly telegram?: TelegramTransport;
    readonly acpBridge?: AcpBridgePort;
    readonly transcripts?: TranscriptStore;
    readonly fetchImpl?: typeof globalThis.fetch;
    readonly onDiagnostic?: (event: DiagnosticEvent) => void;
}

function writeProblem(res: ServerResponse, error: HttpError): void {
    const body = `${JSON.stringify(error.toProblem())}\n`;
    res.writeHead(error.status, {
        ...error.headers,
        "Cache-Control": "no-store",
        "Content-Length": String(Buffer.byteLength(body, "utf8")),
        "Content-Type": "application/problem+json; charset=utf-8",
        "X-Content-Type-Options": "nosniff",
    });
    res.end(body);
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
    readonly #providedStore: TelegramStateStore | undefined;
    readonly #providedBackend: PlurnkBackend | undefined;
    readonly #providedTelegram: TelegramTransport | undefined;
    readonly #providedAcpBridge: AcpBridgePort | undefined;
    readonly #providedTranscripts: TranscriptStore | undefined;
    readonly #fetchImpl: typeof globalThis.fetch | undefined;
    readonly #onDiagnostic: ((event: DiagnosticEvent) => void) | undefined;

    #store: TelegramStateStore | null = null;
    #ownsStore = false;
    #acpBridge: AcpBridgePort | null = null;
    #telegramBridge: TelegramBridge | null = null;
    #mcpServer: PlurnkbotMcpServer | null = null;
    #poller: TelegramPoller | null = null;
    #server: Server | null = null;
    #httpUrl: string | null = null;
    #botHandle: string | null = null;
    #stopping = false;
    #inFlightRequests = new Set<Promise<void>>();

    constructor(options: PlurnkbotOptions) {
        this.#config = options.config;
        this.#providedStore = options.store;
        this.#providedBackend = options.backend;
        this.#providedTelegram = options.telegram;
        this.#providedAcpBridge = options.acpBridge;
        this.#providedTranscripts = options.transcripts;
        this.#fetchImpl = options.fetchImpl;
        this.#onDiagnostic = options.onDiagnostic;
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

    get telegramBridge(): TelegramBridge {
        if (this.#telegramBridge === null) {
            throw new Error("Plurnkbot has not been started.");
        }
        return this.#telegramBridge;
    }

    get mcpServer(): PlurnkbotMcpServer | null {
        return this.#mcpServer;
    }

    async start(): Promise<PlurnkbotStartSummary> {
        if (this.#telegramBridge !== null && this.#botHandle !== null) {
            return {
                botHandle: this.#botHandle,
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
                "PLURNKBOT_OWNER_TGIDS must contain at least one authorized Telegram numeric user ID.",
            );
        }
        if (this.#config.mcpEnabled && this.#providedBackend === undefined && this.#config.secrets.mcpToken === null) {
            throw new ConfigurationError(
                "PLURNKBOT_MCP_TOKEN",
                "PLURNKBOT_MCP_TOKEN is required when PLURNKBOT_MCP_ENABLED=1.",
            );
        }

        const { telegram, botHandle, canReadAllGroupMessages } = await this.#resolveTelegram();
        this.#botHandle = botHandle;

        let openedStore: TelegramStateStore | null = null;
        try {
            if (this.#providedStore !== undefined) {
                this.#store = this.#providedStore;
                this.#ownsStore = false;
            } else {
                openedStore = await SqliteTelegramStateStore.open(this.#config.dbPath);
                this.#store = openedStore;
                this.#ownsStore = true;
            }

            const backend: PlurnkBackend =
                this.#providedBackend ??
                new SingleServiceBackend({
                    plurnkUrl: this.#config.plurnkUrl,
                    ownerTgids: this.#config.ownerTgids,
                    authToken: this.#config.secrets.plurnkAuthToken,
                    publicUrl: this.#config.plurnkPublicUrl,
                    mcpToken: this.#config.secrets.mcpToken,
                    discoverRemoteWorkspaces: true,
                });

            const acpBridge =
                this.#providedAcpBridge ??
                new PlurnkAcpBridge({
                    ...(this.#fetchImpl !== undefined ? { fetchImpl: this.#fetchImpl } : {}),
                    onReply: async (reply) => {
                        await this.#telegramBridge?.deliverAcpReply(reply);
                    },
                    onProposal: async (proposal) => {
                        await this.#telegramBridge?.deliverProposal(proposal);
                    },
                    onElicitation: async (elicitation) => {
                        await this.#telegramBridge?.deliverElicitation(elicitation);
                    },
                    onLoopState: (event) => {
                        this.#telegramBridge?.handleLoopState(event);
                    },
                    onError: (ownerTgid, stage, error) => {
                        this.#onDiagnostic?.({
                            level: "warn",
                            event: `acp.${stage}`,
                            detail: `owner=${ownerTgid} ${error instanceof Error ? error.message : String(error)}`,
                        });
                    },
                });
            this.#acpBridge = acpBridge;

            const transcripts =
                this.#providedTranscripts ?? new TranscriptStore({ store: this.#store });
            const telegramBridge = new TelegramBridge({
                botHandle,
                store: this.#store,
                backend,
                telegram,
                acpBridge,
                transcripts,
                mcpAlias: this.#config.mcpEnabled ? this.#config.mcpAlias : null,
                maxMediaBytes: this.#config.maxMediaBytes,
                allowPublicGroups: this.#config.allowPublicGroups,
                groupWake: this.#config.groupWake,
                groupProposals: this.#config.groupProposals,
                ...(canReadAllGroupMessages !== undefined ? { canReadAllGroupMessages } : {}),
                onError: (stage, error) => {
                    this.#onDiagnostic?.({
                        level: "warn",
                        event: `telegram.${stage}`,
                        detail: error instanceof Error ? error.message : String(error),
                    });
                },
            });
            this.#telegramBridge = telegramBridge;

            if (this.#config.mcpEnabled) {
                this.#mcpServer = new PlurnkbotMcpServer({
                    store: this.#store,
                    authenticateToken: async (token) =>
                        (await backend.authenticateMcpToken?.(token)) ?? null,
                    telegram,
                    maxMediaBytes: this.#config.maxMediaBytes,
                    onGroupMessageSent: async (
                        workspace,
                        text,
                        messageId,
                        dateSec,
                        replyToMessageId,
                        sessionName,
                    ) => {
                        await telegramBridge.recordOutboundGroupMessage(
                            workspace,
                            text,
                            messageId,
                            dateSec,
                            replyToMessageId,
                            sessionName,
                        );
                    },
                });
            }

            if (this.#config.transport === "webhook" || this.#config.mcpEnabled) {
                this.#httpUrl = await this.#startHttpServer();
            }

            if (this.#config.transport === "polling") {
                const poller = new TelegramPoller({
                    telegram,
                    timeoutSec: this.#config.pollTimeoutSec,
                    dropPendingUpdates: this.#config.pollDropPending,
                    onUpdate: async (rawUpdate) => {
                        await telegramBridge.ingestUpdate(rawUpdate);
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
                await telegram.registerWebhook(
                    `${this.#config.publicOrigin}${TELEGRAM_WEBHOOK_PATH}`,
                );
            }

            if (telegram.registerCommands !== undefined) {
                await telegram
                    .registerCommands(DEFAULT_PRIVATE_BOT_COMMANDS, { type: "all_private_chats" })
                    .catch((error: unknown) => {
                        this.#onDiagnostic?.({
                            level: "warn",
                            event: "telegram.commands.private",
                            detail: error instanceof Error ? error.message : String(error),
                        });
                    });
                await telegram
                    .registerCommands(DEFAULT_GROUP_BOT_COMMANDS, { type: "all_group_chats" })
                    .catch((error: unknown) => {
                        this.#onDiagnostic?.({
                            level: "warn",
                            event: "telegram.commands.group",
                            detail: error instanceof Error ? error.message : String(error),
                        });
                    });
            }

            return {
                botHandle,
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
            if (this.#acpBridge !== null) {
                await this.#acpBridge.stopAll().catch(() => undefined);
                this.#acpBridge = null;
            }
            if (openedStore !== null) {
                await openedStore.close?.().catch(() => undefined);
                this.#store = null;
                this.#ownsStore = false;
            }
            this.#telegramBridge = null;
            this.#mcpServer = null;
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
        if (this.#server !== null) {
            await this.#closeHttpServer();
        }
        if (this.#telegramBridge !== null) {
            await this.#telegramBridge.drain(this.#config.stopTimeoutMs);
            this.#telegramBridge = null;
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
        this.#mcpServer = null;
        this.#httpUrl = null;
        this.#botHandle = null;
        this.#stopping = false;
    }

    async #resolveTelegram(): Promise<{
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
        let canReadAllGroupMessages: boolean | undefined;
        if (botHandle === null) {
            const profile = await fetchTelegramBotProfile({
                apiOrigin: this.#config.telegramApiOrigin,
                botToken,
                ...(this.#fetchImpl !== undefined ? { fetchImpl: this.#fetchImpl } : {}),
            });
            botHandle = profile.username;
            canReadAllGroupMessages = profile.canReadAllGroupMessages;
        }

        const telegram = new TelegramClient({
            apiOrigin: this.#config.telegramApiOrigin,
            botToken,
            botHandle,
            publicOrigin: this.#config.publicOrigin,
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
            const task = this.#handleHttpRequest(req, res).finally(() => {
                this.#inFlightRequests.delete(task);
            });
            this.#inFlightRequests.add(task);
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
                Promise.allSettled([...this.#inFlightRequests]),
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
                this.#telegramBridge !== null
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
                await this.#telegramBridge.handleWebhook(req, res);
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
