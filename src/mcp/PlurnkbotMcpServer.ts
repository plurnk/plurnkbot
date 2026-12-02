// {§plurnkbot-chat-bridge} {§plurnkbot-mcp}
// Loopback-only, workspace-scoped Streamable HTTP MCP server (/mcp) authenticating Plurnk
// via PlurnkBackend and strictly binding every chat action to X-Plurnk-Workspace / X-Plurnk-Session.
import type { IncomingMessage, ServerResponse } from "node:http";
import {
    DEFAULT_MAX_MEDIA_BYTES,
    isTextMediaMimeType,
    type ChatAdapter,
    type ChatEngine,
} from "../chat/ChatAdapter.ts";
import {
    DM_SESSION_NAME,
    GROUP_SESSION_NAME,
    isGroupSessionName,
    threadIdFromSessionName,
} from "../chat/ChatBridge.ts";
import type { BoundWorkspace, ChatMediaRecord, ChatStateStore } from "../chat/ChatStateStore.ts";
import HttpError from "../HttpError.ts";

export const MCP_ENDPOINT_PATH = "/mcp";
export const DEFAULT_MCP_ALIAS = "plurnkbot";
export const CHAT_MEDIA_URI_TEMPLATE = "chat://media/{messageId}";
const MCP_PROTOCOL_VERSION = "2025-03-26";
const MAX_MCP_BODY_BYTES = 128 * 1024;
const MAX_LISTED_MEDIA_RESOURCES = 50;
const LOOPBACK_REMOTE_ADDRESSES = new Set(["127.0.0.1", "::1", "::ffff:127.0.0.1"]);

const RESOURCE_TEMPLATES = Object.freeze([
    {
        uriTemplate: CHAT_MEDIA_URI_TEMPLATE,
        name: "chat-media",
        title: "Chat media attachment",
        description:
            "Lazily fetch a photo, voice note, audio clip, PDF, or document from the chat bound to this workspace by message ID.",
    },
]);

export function buildChatMediaResourceUri(messageId: string, fileName?: string): string {
    const encodedId = encodeURIComponent(messageId.trim());
    const cleanName = typeof fileName === "string" ? fileName.trim() : "";
    if (cleanName.length === 0) {
        return `chat://media/${encodedId}`;
    }
    return `chat://media/${encodedId}/${encodeURIComponent(cleanName)}`;
}

export function buildPlurnkMcpResourceUri(mcpAlias: string, resourceUri: string): string {
    const cleanAlias = mcpAlias.trim().toLowerCase();
    return `${cleanAlias}:///resources/${encodeURIComponent(resourceUri)}`;
}

function isSafeOpaqueSegment(segment: string): boolean {
    if (
        segment.length === 0 ||
        segment.length > 255 ||
        segment === "." ||
        segment === ".." ||
        segment.includes("/") ||
        segment.includes("\\")
    ) {
        return false;
    }
    for (let i = 0; i < segment.length; i += 1) {
        const code = segment.charCodeAt(i);
        if (code <= 0x1f || code === 0x7f) return false;
    }
    return true;
}

export function parseChatMediaResourceUri(
    uri: string,
): { readonly messageId: string; readonly fileName: string | null } | null {
    const match = /^chat:\/\/media\/([^/?#]+)(?:\/([^/?#]+))?$/u.exec(uri.trim());
    if (!match) {
        return null;
    }
    let messageId: string;
    try {
        messageId = decodeURIComponent(match[1]).trim();
    } catch {
        return null;
    }
    if (!isSafeOpaqueSegment(messageId) || messageId.length > 128) {
        return null;
    }
    let fileName: string | null = null;
    if (match[2] !== undefined) {
        try {
            const decoded = decodeURIComponent(match[2]).trim();
            if (!isSafeOpaqueSegment(decoded)) {
                return null;
            }
            fileName = decoded;
        } catch {
            return null;
        }
    }
    return { messageId, fileName };
}

const TOOL_DEFINITIONS = Object.freeze([
    {
        name: "send_message",
        description:
            "Send an unsolicited or proactive message to the group room or private chat bound to this Plurnk workspace (ordinary turn replies already deliver automatically via plurnk.done).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: false,
            openWorldHint: true,
        },
        inputSchema: {
            type: "object",
            additionalProperties: false,
            required: ["text"],
            properties: {
                text: { type: "string", minLength: 1, description: "Message text to send." },
                replyToMessageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Optional chat message ID to reply to.",
                },
            },
        },
    },
    {
        name: "react",
        description:
            "Set an emoji reaction on a message in the chat room bound to this workspace.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        inputSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId", "emoji"],
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Chat message ID to react to.",
                },
                emoji: { type: "string", minLength: 1, description: "Emoji reaction." },
            },
        },
    },
    {
        name: "room_info",
        description:
            "Inspect metadata and active administrators for the chat room bound to this workspace.",
        annotations: {
            readOnlyHint: true,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: false,
        },
        inputSchema: {
            type: "object",
            additionalProperties: false,
            properties: {},
        },
    },
]);

export interface PlurnkbotMcpServerOptions {
    readonly store: ChatStateStore;
    readonly authenticateToken: (token: string) => Promise<string | null>;
    readonly adapter?: ChatAdapter | null;
    readonly adapters?: readonly ChatAdapter[];
    readonly resolveOwnerChatUserId?: (
        ownerId: string,
        engine: ChatEngine,
    ) => Promise<string | null>;
    readonly maxMediaBytes?: number;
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
    readonly #store: ChatStateStore;
    readonly #authenticateToken: PlurnkbotMcpServerOptions["authenticateToken"];
    readonly #adapters = new Map<ChatEngine, ChatAdapter>();
    readonly #defaultAdapter: ChatAdapter | null;
    readonly #resolveOwnerChatUserId: PlurnkbotMcpServerOptions["resolveOwnerChatUserId"];
    readonly #maxMediaBytes: number;
    readonly #onGroupMessageSent: PlurnkbotMcpServerOptions["onGroupMessageSent"];

    constructor(options: PlurnkbotMcpServerOptions) {
        this.#store = options.store;
        this.#authenticateToken = options.authenticateToken;
        if (options.adapter !== undefined && options.adapter !== null) {
            this.#adapters.set(options.adapter.engine, options.adapter);
        }
        for (const candidate of options.adapters ?? []) {
            this.#adapters.set(candidate.engine, candidate);
        }
        this.#defaultAdapter =
            options.adapter ?? options.adapters?.[0] ?? null;
        this.#resolveOwnerChatUserId = options.resolveOwnerChatUserId;
        this.#maxMediaBytes = options.maxMediaBytes ?? DEFAULT_MAX_MEDIA_BYTES;
        this.#onGroupMessageSent = options.onGroupMessageSent;
    }

    #adapterFor(engine: ChatEngine): ChatAdapter | null {
        return this.#adapters.get(engine) ?? this.#defaultAdapter;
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

        const ownerId = await this.#authenticateRequest(req);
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
                    capabilities: { tools: {}, resources: {} },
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

        if (rpcMethod === "resources/templates/list") {
            writeJson(res, 200, {
                jsonrpc: "2.0",
                id,
                result: { resourceTemplates: RESOURCE_TEMPLATES },
            });
            return true;
        }

        if (rpcMethod === "resources/list") {
            const resources = await this.#listResources(ownerId, workspaceId);
            writeJson(res, 200, {
                jsonrpc: "2.0",
                id,
                result: { resources },
            });
            return true;
        }

        if (rpcMethod === "resources/read") {
            const outcome = await this.#readResource(ownerId, workspaceId, rpc.params);
            writeJson(
                res,
                200,
                "error" in outcome
                    ? { jsonrpc: "2.0", id, error: outcome.error }
                    : { jsonrpc: "2.0", id, result: outcome.result },
            );
            return true;
        }

        if (rpcMethod === "tools/call") {
            const workspace = await this.#store.getWorkspaceByOwnerAndId(ownerId, workspaceId);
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
            const rawSessionHeader = req.headers["x-plurnk-session"];
            const meta =
                isRecord(rpc.params) && isRecord(rpc.params._meta) ? rpc.params._meta : null;
            const metaSession =
                typeof meta?.plurnkSession === "string" && meta.plurnkSession.trim().length > 0
                    ? meta.plurnkSession.trim()
                    : null;
            const headerSession =
                typeof rawSessionHeader === "string" && rawSessionHeader.trim().length > 0
                    ? rawSessionHeader.trim()
                    : null;
            const requestedSession = metaSession ?? headerSession;
            const sessionName =
                workspace.kind === "group"
                    ? requestedSession !== null && isGroupSessionName(requestedSession)
                        ? requestedSession
                        : GROUP_SESSION_NAME
                    : (requestedSession ?? DM_SESSION_NAME);
            const result = await this.#invokeTool(ownerId, workspace, sessionName, rpc.params);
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
        const ownerId = await this.#authenticateToken(token);
        if (ownerId === null) {
            throw new HttpError(401, "unauthorized-mcp", "Unauthorized", "Invalid bearer token.");
        }
        return ownerId;
    }

    async #invokeTool(
        ownerId: string,
        workspace: BoundWorkspace,
        sessionName: string,
        rawParams: unknown,
    ): Promise<Record<string, unknown>> {
        if (!isRecord(rawParams) || typeof rawParams.name !== "string") {
            return toolResult({ error: "invalid-params", detail: "Tool name is required." }, true);
        }
        const args = isRecord(rawParams.arguments) ? rawParams.arguments : {};
        const adapter = this.#adapterFor(workspace.engine);
        const targetRoomId =
            workspace.kind === "group" ? (workspace.active ? workspace.roomId : null) : null;
        const threadId = workspace.kind === "group" ? threadIdFromSessionName(sessionName) : null;

        if (rawParams.name === "room_info") {
            const admins =
                workspace.kind === "group" &&
                workspace.active &&
                workspace.roomId !== null &&
                adapter !== null
                    ? await adapter.listRoomAdmins(workspace.roomId)
                    : [];
            const topicRow =
                threadId !== null ? await this.#store.getTopic(workspace.id, threadId) : null;
            return toolResult({
                workspaceId: workspace.workspaceId,
                label: workspace.label,
                kind: workspace.kind,
                engine: workspace.engine,
                active: workspace.active,
                roomId: targetRoomId,
                sessionName,
                ...(threadId !== null ? { threadId } : {}),
                ...(topicRow !== null
                    ? { topicTitle: topicRow.title, topicClosed: topicRow.closed }
                    : {}),
                admins: admins.map((a) => ({
                    userId: a.userId,
                    username: a.username,
                    displayName: a.displayName,
                })),
            });
        }

        if (adapter === null) {
            return toolResult(
                {
                    error: "adapter-unconfigured",
                    detail: `Chat adapter '${workspace.engine}' is not configured.`,
                },
                true,
            );
        }

        if (workspace.kind === "group" && targetRoomId === null) {
            return toolResult(
                {
                    error: "chat-inactive",
                    detail: `Workspace '${workspace.workspaceId}' is not linked to an active chat room.`,
                },
                true,
            );
        }

        if (rawParams.name === "send_message") {
            const text = typeof args.text === "string" ? args.text.trim() : "";
            if (text.length === 0) {
                return toolResult({ error: "invalid-params", detail: "text must be non-empty." }, true);
            }
            const rawReply =
                typeof args.replyToMessageId === "string" ? args.replyToMessageId.trim() : "";
            const replyToMessageId =
                rawReply.length > 0 && (adapter.isValidMessageId?.(rawReply) ?? true)
                    ? rawReply
                    : undefined;

            let deliveredRoomId: string;
            let sentMessageId: string | null;
            if (workspace.kind === "group" && targetRoomId !== null) {
                deliveredRoomId = targetRoomId;
                sentMessageId = await adapter.sendMessage(targetRoomId, text, {
                    format: "markdown",
                    ...(replyToMessageId === undefined ? {} : { replyToMessageId }),
                    ...(threadId === null ? {} : { threadId }),
                });
            } else {
                const ownerUserId =
                    this.#resolveOwnerChatUserId !== undefined
                        ? await this.#resolveOwnerChatUserId(ownerId, adapter.engine)
                        : ownerId;
                if (ownerUserId === null) {
                    return toolResult(
                        {
                            error: "owner-unreachable",
                            detail: `No ${adapter.engine} account is linked for this owner.`,
                        },
                        true,
                    );
                }
                const sent = await adapter.sendDirectMessage(ownerUserId, text, {
                    format: "markdown",
                    ...(replyToMessageId === undefined ? {} : { replyToMessageId }),
                });
                deliveredRoomId = sent.roomId;
                sentMessageId = sent.messageId;
            }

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
                    // Best-effort transcript capture; chat delivery already succeeded.
                }
            }
            return toolResult({
                ok: true,
                workspaceId: workspace.workspaceId,
                engine: workspace.engine,
                sessionName,
                roomId: deliveredRoomId,
                ...(threadId === null ? {} : { threadId }),
                ...(sentMessageId === null ? {} : { messageId: sentMessageId }),
            });
        }

        if (rawParams.name === "react") {
            if (adapter.react === undefined) {
                return toolResult(
                    {
                        error: "unsupported-capability",
                        detail: `Chat adapter '${adapter.engine}' does not support message reactions.`,
                    },
                    true,
                );
            }
            const messageId = typeof args.messageId === "string" ? args.messageId.trim() : "";
            const emoji = typeof args.emoji === "string" ? args.emoji.trim() : "";
            if (
                messageId.length === 0 ||
                emoji.length === 0 ||
                (adapter.isValidMessageId !== undefined && !adapter.isValidMessageId(messageId))
            ) {
                return toolResult(
                    { error: "invalid-params", detail: "Valid messageId and emoji are required." },
                    true,
                );
            }
            let reactRoomId = targetRoomId;
            if (reactRoomId === null) {
                const ownerUserId =
                    this.#resolveOwnerChatUserId !== undefined
                        ? await this.#resolveOwnerChatUserId(ownerId, adapter.engine)
                        : ownerId;
                reactRoomId = ownerUserId;
            }
            if (reactRoomId === null) {
                return toolResult(
                    { error: "chat-inactive", detail: "No active chat target for reaction." },
                    true,
                );
            }
            await adapter.react(reactRoomId, messageId, emoji);
            return toolResult({
                ok: true,
                workspaceId: workspace.workspaceId,
                engine: workspace.engine,
                roomId: reactRoomId,
                messageId,
                emoji,
            });
        }

        return toolResult({ error: "unknown-tool", detail: `Unknown tool '${rawParams.name}'.` }, true);
    }

    async #listResources(
        ownerId: string,
        workspaceId: string,
    ): Promise<readonly Record<string, unknown>[]> {
        if (this.#store.listChatMedia === undefined) {
            return [];
        }
        const workspace = await this.#store.getWorkspaceByOwnerAndId(ownerId, workspaceId);
        if (workspace === null || (workspace.kind === "group" && !workspace.active)) {
            return [];
        }
        const records = await this.#store.listChatMedia(workspace.id, MAX_LISTED_MEDIA_RESOURCES);
        return records.map((record) => this.#formatResourceMetadata(record));
    }

    #formatResourceMetadata(record: ChatMediaRecord): Record<string, unknown> {
        const uri = buildChatMediaResourceUri(record.messageId, record.fileName);
        const parts: string[] = [record.kind];
        if (record.durationSec !== null) {
            parts.push(`${record.durationSec}s`);
        }
        if (record.sizeBytes !== null) {
            parts.push(`${record.sizeBytes} bytes`);
        }
        return {
            uri,
            name: record.fileName,
            title: `Chat #${record.messageId} (${record.kind})`,
            description: `Message #${record.messageId} attachment (${parts.join(", ")}).`,
            mimeType: record.mimeType,
            ...(record.sizeBytes !== null ? { size: record.sizeBytes } : {}),
        };
    }

    async #readResource(
        ownerId: string,
        workspaceId: string,
        rawParams: unknown,
    ): Promise<
        | { readonly result: Record<string, unknown> }
        | { readonly error: { readonly code: number; readonly message: string } }
    > {
        if (!isRecord(rawParams) || typeof rawParams.uri !== "string") {
            return { error: { code: -32602, message: "Resource 'uri' string is required." } };
        }
        const uri = rawParams.uri.trim();
        const parsed = parseChatMediaResourceUri(uri);
        if (parsed === null) {
            return {
                error: {
                    code: -32602,
                    message: `Unsupported chat media resource URI '${uri}'.`,
                },
            };
        }

        const workspace = await this.#store.getWorkspaceByOwnerAndId(ownerId, workspaceId);
        if (workspace === null) {
            return {
                error: {
                    code: -32002,
                    message: `Workspace '${workspaceId}' is not bound to this owner.`,
                },
            };
        }
        if (workspace.kind === "group" && !workspace.active) {
            return {
                error: {
                    code: -32002,
                    message: `Workspace '${workspaceId}' is not linked to an active chat room.`,
                },
            };
        }
        if (this.#store.getChatMedia === undefined) {
            return {
                error: {
                    code: -32002,
                    message: "Chat media indexing is not enabled on this state store.",
                },
            };
        }

        const record = await this.#store.getChatMedia(workspace.id, parsed.messageId);
        if (record === null) {
            return {
                error: {
                    code: -32002,
                    message: `No chat media recorded for message #${parsed.messageId} in workspace '${workspaceId}'.`,
                },
            };
        }
        if (record.sizeBytes !== null && record.sizeBytes > this.#maxMediaBytes) {
            return {
                error: {
                    code: -32000,
                    message: `Chat media #${record.messageId} (${record.sizeBytes} bytes) exceeds limit of ${this.#maxMediaBytes} bytes.`,
                },
            };
        }
        const adapter = this.#adapterFor(workspace.engine);
        if (adapter === null || adapter.downloadMedia === undefined) {
            return {
                error: {
                    code: -32000,
                    message: "Media download is unavailable on this chat adapter.",
                },
            };
        }

        try {
            const downloaded = await adapter.downloadMedia(record.mediaRef, {
                maxBytes: this.#maxMediaBytes,
            });
            const content = isTextMediaMimeType(record.mimeType)
                ? {
                      uri,
                      mimeType: record.mimeType,
                      text: Buffer.from(downloaded.bytes).toString("utf8"),
                  }
                : {
                      uri,
                      mimeType: record.mimeType,
                      blob: Buffer.from(downloaded.bytes).toString("base64"),
                  };
            return { result: { contents: [content] } };
        } catch (error) {
            const detail = error instanceof Error ? error.message : "Chat media download failed.";
            return { error: { code: -32000, message: detail } };
        }
    }
}
