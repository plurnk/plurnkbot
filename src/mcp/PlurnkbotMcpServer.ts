// {§plurnkbot-telegram-bridge} {§plurnkbot-mcp}
// Loopback-only, workspace-scoped Streamable HTTP MCP server (/mcp) authenticating Plurnk
// via PlurnkBackend and strictly binding every Telegram action to X-Plurnk-Workspace / X-Plurnk-Session.
import type { IncomingMessage, ServerResponse } from "node:http";
import HttpError from "../HttpError.ts";
import {
    DM_SESSION_NAME,
    GROUP_SESSION_NAME,
    isGroupSessionName,
    threadIdFromSessionName,
} from "../telegram/TelegramBridge.ts";
import type { TelegramTransport } from "../telegram/TelegramClient.ts";
import type { BoundWorkspace, TelegramStateStore } from "../telegram/TelegramStateStore.ts";

export const MCP_ENDPOINT_PATH = "/mcp";
const MCP_PROTOCOL_VERSION = "2025-03-26";
const MAX_MCP_BODY_BYTES = 128 * 1024;
const LOOPBACK_REMOTE_ADDRESSES = new Set(["127.0.0.1", "::1", "::ffff:127.0.0.1"]);

const TOOL_DEFINITIONS = Object.freeze([
    {
        name: "send_message",
        description:
            "Send a message to the Telegram group or private chat bound to this Plurnk workspace.",
        inputSchema: {
            type: "object",
            additionalProperties: false,
            required: ["text"],
            properties: {
                text: { type: "string", minLength: 1, description: "Message text to send." },
                replyToMessageId: {
                    type: "string",
                    pattern: "^[0-9]+$",
                    description: "Optional Telegram message ID to reply to.",
                },
            },
        },
    },
    {
        name: "react",
        description:
            "Set an emoji reaction on a message in the Telegram chat bound to this workspace.",
        inputSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId", "emoji"],
            properties: {
                messageId: {
                    type: "string",
                    pattern: "^[0-9]+$",
                    description: "Telegram message ID to react to.",
                },
                emoji: { type: "string", minLength: 1, description: "Emoji reaction." },
            },
        },
    },
    {
        name: "room_info",
        description:
            "Inspect metadata and active administrators for the Telegram chat bound to this workspace.",
        inputSchema: {
            type: "object",
            additionalProperties: false,
            properties: {},
        },
    },
]);

export interface PlurnkbotMcpServerOptions {
    readonly store: TelegramStateStore;
    readonly authenticateToken: (token: string) => Promise<string | null>;
    readonly telegram: TelegramTransport | null;
    readonly onGroupMessageSent?: (
        workspace: BoundWorkspace,
        text: string,
        messageId: string | null,
        dateSec: number,
        replyToMessageId: string | null,
        sessionName?: string,
    ) => Promise<void> | void;
}

interface JsonRpcRequest {
    readonly jsonrpc?: unknown;
    readonly id?: string | number | null;
    readonly method?: unknown;
    readonly params?: unknown;
}

function isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isDirectLoopback(req: Pick<IncomingMessage, "headers" | "socket">): boolean {
    if (
        req.headers["x-forwarded-for"] !== undefined ||
        req.headers["x-forwarded-host"] !== undefined ||
        req.headers["x-forwarded-proto"] !== undefined ||
        req.headers.forwarded !== undefined
    ) {
        return false;
    }
    const remote = req.socket?.remoteAddress ?? "";
    return LOOPBACK_REMOTE_ADDRESSES.has(remote);
}

function parseBearer(header: string | string[] | undefined): string | null {
    if (typeof header !== "string") return null;
    const match = /^\s*Bearer\s+([^\s,]+)\s*$/iu.exec(header);
    return match ? match[1] : null;
}

async function readJsonPayload(req: IncomingMessage): Promise<unknown> {
    const chunks: Buffer[] = [];
    let total = 0;
    for await (const chunk of req) {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array | string);
        total += buf.byteLength;
        if (total > MAX_MCP_BODY_BYTES) {
            throw new HttpError(413, "payload-too-large", "Payload Too Large", "MCP body too large.");
        }
        chunks.push(buf);
    }
    try {
        return JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
    } catch (cause) {
        throw new HttpError(400, "invalid-json", "Bad Request", "MCP body must be valid JSON.", {
            cause,
        });
    }
}

function writeJson(res: ServerResponse, status: number, payload: unknown): void {
    const body = `${JSON.stringify(payload)}\n`;
    res.writeHead(status, {
        "Cache-Control": "no-store",
        "Content-Length": String(Buffer.byteLength(body, "utf8")),
        "Content-Type": "application/json; charset=utf-8",
        "X-Content-Type-Options": "nosniff",
    });
    res.end(body);
}

function toolResult(payload: unknown, isError = false): Record<string, unknown> {
    return {
        content: [{ type: "text", text: JSON.stringify(payload) }],
        ...(isError ? { isError: true } : {}),
    };
}

export default class PlurnkbotMcpServer {
    readonly #store: TelegramStateStore;
    readonly #authenticateToken: PlurnkbotMcpServerOptions["authenticateToken"];
    readonly #telegram: TelegramTransport | null;
    readonly #onGroupMessageSent: PlurnkbotMcpServerOptions["onGroupMessageSent"];

    constructor(options: PlurnkbotMcpServerOptions) {
        this.#store = options.store;
        this.#authenticateToken = options.authenticateToken;
        this.#telegram = options.telegram;
        this.#onGroupMessageSent = options.onGroupMessageSent;
    }

    async handleRoute(
        req: IncomingMessage,
        res: ServerResponse,
        pathname: string,
    ): Promise<boolean> {
        if (pathname !== MCP_ENDPOINT_PATH) {
            return false;
        }
        if (!isDirectLoopback(req)) {
            throw new HttpError(404, "not-found", "Not Found", "The requested resource was not found.");
        }

        const method = req.method ?? "POST";
        if (method === "DELETE") {
            res.writeHead(204, { "Cache-Control": "no-store" });
            res.end();
            return true;
        }
        if (method !== "POST") {
            throw new HttpError(
                405,
                "method-not-allowed",
                "Method Not Allowed",
                `Method ${method} is not allowed on ${MCP_ENDPOINT_PATH}.`,
                { headers: { Allow: "POST, DELETE" } },
            );
        }

        const ownerTgid = await this.#authenticateRequest(req);
        const rawWorkspace = req.headers["x-plurnk-workspace"];
        const workspaceId = typeof rawWorkspace === "string" ? rawWorkspace.trim() : "";
        if (workspaceId.length === 0) {
            throw new HttpError(
                400,
                "workspace-header-required",
                "Bad Request",
                "Missing X-Plurnk-Workspace header.",
            );
        }

        const rawBody = await readJsonPayload(req);
        if (!isRecord(rawBody)) {
            throw new HttpError(400, "invalid-rpc", "Bad Request", "MCP request must be a JSON object.");
        }
        const rpc = rawBody as JsonRpcRequest;
        const rpcMethod = typeof rpc.method === "string" ? rpc.method : "";
        const hasId = rpc.id !== undefined && rpc.id !== null;

        if (!hasId) {
            res.writeHead(202, { "Cache-Control": "no-store" });
            res.end();
            return true;
        }

        const id = rpc.id;
        if (rpcMethod === "initialize") {
            writeJson(res, 200, {
                jsonrpc: "2.0",
                id,
                result: {
                    protocolVersion: MCP_PROTOCOL_VERSION,
                    capabilities: { tools: {} },
                    serverInfo: { name: "plurnkbot", version: "0.1.0" },
                },
            });
            return true;
        }

        if (rpcMethod === "ping") {
            writeJson(res, 200, { jsonrpc: "2.0", id, result: {} });
            return true;
        }

        if (rpcMethod === "tools/list") {
            writeJson(res, 200, {
                jsonrpc: "2.0",
                id,
                result: { tools: TOOL_DEFINITIONS },
            });
            return true;
        }

        if (rpcMethod === "tools/call") {
            const workspace = await this.#store.getWorkspaceByOwnerAndId(ownerTgid, workspaceId);
            if (workspace === null) {
                writeJson(res, 200, {
                    jsonrpc: "2.0",
                    id,
                    result: toolResult(
                        {
                            error: "workspace-not-bound",
                            detail: `Workspace '${workspaceId}' is not bound to this owner.`,
                        },
                        true,
                    ),
                });
                return true;
            }
            const rawSession = req.headers["x-plurnk-session"];
            const requestedSession =
                typeof rawSession === "string" && rawSession.trim().length > 0
                    ? rawSession.trim()
                    : null;
            const sessionName =
                workspace.kind === "group"
                    ? requestedSession !== null && isGroupSessionName(requestedSession)
                        ? requestedSession
                        : GROUP_SESSION_NAME
                    : (requestedSession ?? DM_SESSION_NAME);
            const result = await this.#invokeTool(ownerTgid, workspace, sessionName, rpc.params);
            writeJson(res, 200, { jsonrpc: "2.0", id, result });
            return true;
        }

        writeJson(res, 200, {
            jsonrpc: "2.0",
            id,
            error: { code: -32601, message: `Method not found: ${rpcMethod}` },
        });
        return true;
    }

    async #authenticateRequest(req: IncomingMessage): Promise<string> {
        const token = parseBearer(req.headers.authorization);
        if (token === null) {
            throw new HttpError(401, "unauthorized-mcp", "Unauthorized", "Missing bearer token.");
        }
        const ownerTgid = await this.#authenticateToken(token);
        if (ownerTgid === null) {
            throw new HttpError(401, "unauthorized-mcp", "Unauthorized", "Invalid bearer token.");
        }
        return ownerTgid;
    }

    async #invokeTool(
        ownerTgid: string,
        workspace: BoundWorkspace,
        sessionName: string,
        rawParams: unknown,
    ): Promise<Record<string, unknown>> {
        if (!isRecord(rawParams) || typeof rawParams.name !== "string") {
            return toolResult({ error: "invalid-params", detail: "Tool name is required." }, true);
        }
        const args = isRecord(rawParams.arguments) ? rawParams.arguments : {};
        const targetChatId =
            workspace.kind === "group" ? (workspace.active ? workspace.chatId : null) : ownerTgid;
        const threadId = workspace.kind === "group" ? threadIdFromSessionName(sessionName) : null;

        if (rawParams.name === "room_info") {
            const admins =
                workspace.kind === "group" &&
                workspace.active &&
                workspace.chatId !== null &&
                this.#telegram !== null
                    ? await this.#telegram.listChatAdministrators(workspace.chatId)
                    : [];
            const topicRow =
                threadId !== null ? await this.#store.getTopic(workspace.id, threadId) : null;
            return toolResult({
                workspaceId: workspace.workspaceId,
                label: workspace.label,
                kind: workspace.kind,
                active: workspace.active,
                chatId: targetChatId,
                sessionName,
                ...(threadId !== null ? { threadId } : {}),
                ...(topicRow !== null
                    ? { topicTitle: topicRow.title, topicClosed: topicRow.closed }
                    : {}),
                admins: admins.map((a) => ({
                    tgid: a.tgid,
                    username: a.username,
                    displayName: a.displayName,
                })),
            });
        }

        if (this.#telegram === null) {
            return toolResult(
                { error: "telegram-unconfigured", detail: "Telegram bot is not configured." },
                true,
            );
        }
        if (targetChatId === null) {
            return toolResult(
                {
                    error: "chat-inactive",
                    detail: `Workspace '${workspace.workspaceId}' is not linked to an active Telegram chat.`,
                },
                true,
            );
        }

        if (rawParams.name === "send_message") {
            const text = typeof args.text === "string" ? args.text.trim() : "";
            if (text.length === 0) {
                return toolResult({ error: "invalid-params", detail: "text must be non-empty." }, true);
            }
            const replyToMessageId =
                typeof args.replyToMessageId === "string" && /^\d+$/u.test(args.replyToMessageId)
                    ? args.replyToMessageId
                    : undefined;
            const sentMessageId = await this.#telegram.sendMessage(targetChatId, text, {
                format: "markdown",
                ...(replyToMessageId === undefined ? {} : { replyToMessageId }),
                ...(threadId === null ? {} : { threadId }),
            });
            if (workspace.kind === "group" && this.#onGroupMessageSent !== undefined) {
                try {
                    await this.#onGroupMessageSent(
                        workspace,
                        text,
                        sentMessageId,
                        Math.floor(Date.now() / 1000),
                        replyToMessageId ?? null,
                        sessionName,
                    );
                } catch {
                    // Best-effort transcript capture; Telegram delivery already succeeded.
                }
            }
            return toolResult({
                ok: true,
                workspaceId: workspace.workspaceId,
                sessionName,
                chatId: targetChatId,
                ...(threadId === null ? {} : { threadId }),
                ...(sentMessageId === null ? {} : { messageId: sentMessageId }),
            });
        }

        if (rawParams.name === "react") {
            const messageId = typeof args.messageId === "string" ? args.messageId.trim() : "";
            const emoji = typeof args.emoji === "string" ? args.emoji.trim() : "";
            if (!/^\d+$/u.test(messageId) || emoji.length === 0) {
                return toolResult(
                    { error: "invalid-params", detail: "Numeric messageId and emoji are required." },
                    true,
                );
            }
            await this.#telegram.setMessageReaction(targetChatId, messageId, emoji);
            return toolResult({
                ok: true,
                workspaceId: workspace.workspaceId,
                chatId: targetChatId,
                messageId,
                emoji,
            });
        }

        return toolResult({ error: "unknown-tool", detail: `Unknown tool '${rawParams.name}'.` }, true);
    }
}
