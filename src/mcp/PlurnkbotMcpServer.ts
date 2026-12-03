// {§plurnkbot-chat-bridge} {§plurnkbot-mcp}
// Loopback-only, workspace-scoped Streamable HTTP MCP server (/mcp) built on
// @modelcontextprotocol/server (createMcpHandler + McpServer + ResourceTemplate),
// authenticating Plurnk via PlurnkBackend and strictly binding every chat action to
// unforgeable _meta.plurnkWorkspace / _meta.plurnkSession (with X-Plurnk-Workspace / X-Plurnk-Session fallback).
import { AsyncLocalStorage } from "node:async_hooks";
import type { IncomingMessage, ServerResponse } from "node:http";
import {
    createMcpHandler,
    fromJsonSchema,
    isLegacyRequest,
    McpServer,
    ProtocolError,
    ProtocolErrorCode,
    ResourceNotFoundError,
    ResourceTemplate,
    WebStandardStreamableHTTPServerTransport,
    type CallToolResult,
    type McpHttpHandler,
    type Resource,
} from "@modelcontextprotocol/server";
import { isLoopbackHost, isRecord } from "@plurnk/plurnk-contracts";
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
const MAX_MCP_BODY_BYTES = 128 * 1024;
const MAX_LISTED_MEDIA_RESOURCES = 50;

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

const SEND_MESSAGE_SCHEMA = fromJsonSchema<{
    readonly text: string;
    readonly replyToMessageId?: string;
}>({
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
});

const REACT_SCHEMA = fromJsonSchema<{
    readonly messageId: string;
    readonly emoji: string;
}>({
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
});

const ROOM_INFO_SCHEMA = fromJsonSchema<Record<string, never>>({
    type: "object",
    additionalProperties: false,
    properties: {},
});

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

interface McpCallContext {
    readonly ownerId: string;
    readonly headerWorkspaceId: string | null;
    readonly headerSessionName: string | null;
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
    const rawRemote = req.socket?.remoteAddress ?? "";
    const normalized = rawRemote.startsWith("::ffff:") ? rawRemote.slice("::ffff:".length) : rawRemote;
    return isLoopbackHost(normalized);
}

function parseBearer(header: string | string[] | undefined): string | null {
    if (typeof header !== "string") return null;
    const match = /^\s*Bearer\s+([^\s,]+)\s*$/iu.exec(header);
    return match ? match[1] : null;
}

async function readBodyBuffer(req: IncomingMessage): Promise<Buffer> {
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
    return Buffer.concat(chunks);
}

async function writeWebResponse(response: Response, res: ServerResponse): Promise<void> {
    const headers: Record<string, string | string[]> = {};
    response.headers.forEach((value, key) => {
        headers[key] = value;
    });
    if (headers["cache-control"] === undefined) {
        headers["cache-control"] = "no-store";
    }
    if (headers["x-content-type-options"] === undefined) {
        headers["x-content-type-options"] = "nosniff";
    }
    if (response.body === null) {
        res.writeHead(response.status, headers);
        res.end();
        return;
    }
    const contentType = String(headers["content-type"] ?? "").toLowerCase();
    if (contentType.includes("text/event-stream")) {
        delete headers["content-length"];
        headers["x-accel-buffering"] = "no";
        res.writeHead(response.status, headers);
        res.flushHeaders();
        const reader = response.body.getReader();
        const onClose = (): void => {
            void reader.cancel().catch(() => undefined);
        };
        res.once("close", onClose);
        try {
            while (!res.destroyed && !res.writableEnded) {
                const { done, value } = await reader.read();
                if (done) break;
                if (value.byteLength > 0 && !res.destroyed && !res.writableEnded) {
                    res.write(value);
                }
            }
        } catch {
            // Stream closed/aborted by client or server shutdown.
        } finally {
            res.off("close", onClose);
            reader.releaseLock();
            if (!res.writableEnded && !res.destroyed) {
                res.end();
            }
        }
        return;
    }
    const bytes = Buffer.from(await response.arrayBuffer());
    headers["content-length"] = String(bytes.byteLength);
    res.writeHead(response.status, headers);
    res.end(bytes);
}

function toolResult(payload: unknown, isError = false): CallToolResult {
    return {
        content: [{ type: "text", text: JSON.stringify(payload) }],
        ...(isError ? { isError: true } : {}),
    };
}

function extractMetaString(meta: unknown, key: string): string | null {
    if (!isRecord(meta)) return null;
    const value = meta[key];
    return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

export default class PlurnkbotMcpServer {
    readonly #store: ChatStateStore;
    readonly #authenticateToken: PlurnkbotMcpServerOptions["authenticateToken"];
    readonly #adapters = new Map<ChatEngine, ChatAdapter>();
    readonly #defaultAdapter: ChatAdapter | null;
    readonly #resolveOwnerChatUserId: PlurnkbotMcpServerOptions["resolveOwnerChatUserId"];
    readonly #maxMediaBytes: number;
    readonly #onGroupMessageSent: PlurnkbotMcpServerOptions["onGroupMessageSent"];
    readonly #callContext = new AsyncLocalStorage<McpCallContext>();
    readonly #handler: McpHttpHandler;

    constructor(options: PlurnkbotMcpServerOptions) {
        this.#store = options.store;
        this.#authenticateToken = options.authenticateToken;
        if (options.adapter !== undefined && options.adapter !== null) {
            this.#adapters.set(options.adapter.engine, options.adapter);
        }
        for (const candidate of options.adapters ?? []) {
            this.#adapters.set(candidate.engine, candidate);
        }
        this.#defaultAdapter = options.adapter ?? options.adapters?.[0] ?? null;
        this.#resolveOwnerChatUserId = options.resolveOwnerChatUserId;
        this.#maxMediaBytes = options.maxMediaBytes ?? DEFAULT_MAX_MEDIA_BYTES;
        this.#onGroupMessageSent = options.onGroupMessageSent;
        this.#handler = createMcpHandler(() => this.#buildServer(), {
            legacy: "reject",
            keepAliveMs: 0,
            maxRequestBodySize: MAX_MCP_BODY_BYTES,
        });
    }

    async close(): Promise<void> {
        await this.#handler.close();
    }

    #adapterFor(engine: ChatEngine): ChatAdapter | null {
        return this.#adapters.get(engine) ?? this.#defaultAdapter;
    }

    #requireContext(): McpCallContext {
        const ctx = this.#callContext.getStore();
        if (ctx === undefined) {
            throw new ProtocolError(ProtocolErrorCode.InternalError, "Missing MCP request context.");
        }
        return ctx;
    }

    #resolveWorkspaceId(meta: unknown): string {
        const ctx = this.#requireContext();
        const resolved = extractMetaString(meta, "plurnkWorkspace") ?? ctx.headerWorkspaceId;
        if (resolved === null) {
            throw new ProtocolError(
                ProtocolErrorCode.InvalidParams,
                "Missing workspace binding (_meta.plurnkWorkspace or X-Plurnk-Workspace).",
            );
        }
        return resolved;
    }

    #resolveSessionName(workspace: BoundWorkspace, meta: unknown): string {
        const ctx = this.#requireContext();
        const requested = extractMetaString(meta, "plurnkSession") ?? ctx.headerSessionName;
        if (workspace.kind === "group") {
            return requested !== null && isGroupSessionName(requested)
                ? requested
                : GROUP_SESSION_NAME;
        }
        return requested ?? DM_SESSION_NAME;
    }

    #buildServer(): McpServer {
        const server = new McpServer(
            { name: "plurnkbot", version: "0.1.0" },
            { capabilities: { tools: {}, resources: {} } },
        );

        server.registerTool(
            "send_message",
            {
                description:
                    "Send an unsolicited or proactive message to the group room or private chat bound to this Plurnk workspace (ordinary turn replies already deliver automatically via plurnk.done).",
                annotations: {
                    readOnlyHint: false,
                    destructiveHint: false,
                    idempotentHint: false,
                    openWorldHint: true,
                },
                inputSchema: SEND_MESSAGE_SCHEMA,
            },
            async (args, extra) =>
                await this.#invokeTool("send_message", args, extra.mcpReq._meta),
        );

        server.registerTool(
            "react",
            {
                description:
                    "Set an emoji reaction on a message in the chat room bound to this workspace.",
                annotations: {
                    readOnlyHint: false,
                    destructiveHint: false,
                    idempotentHint: true,
                    openWorldHint: true,
                },
                inputSchema: REACT_SCHEMA,
            },
            async (args, extra) => await this.#invokeTool("react", args, extra.mcpReq._meta),
        );

        server.registerTool(
            "room_info",
            {
                description:
                    "Inspect metadata and active administrators for the chat room bound to this workspace.",
                annotations: {
                    readOnlyHint: true,
                    destructiveHint: false,
                    idempotentHint: true,
                    openWorldHint: false,
                },
                inputSchema: ROOM_INFO_SCHEMA,
            },
            async (args, extra) => await this.#invokeTool("room_info", args, extra.mcpReq._meta),
        );

        // Support both chat://media/{messageId} and chat://media/{messageId}/{fileName}
        const readMediaResource = async (
            uri: URL,
            extra: { readonly mcpReq: { readonly _meta?: unknown } },
        ) => {
            const ctx = this.#requireContext();
            const workspaceId = this.#resolveWorkspaceId(extra.mcpReq._meta);
            return await this.#readResource(ctx.ownerId, workspaceId, uri.href);
        };

        server.registerResource(
            "chat-media",
            new ResourceTemplate(CHAT_MEDIA_URI_TEMPLATE, {
                list: async (extra) => {
                    const ctx = this.#requireContext();
                    const workspaceId =
                        extractMetaString(extra.mcpReq._meta, "plurnkWorkspace") ??
                        ctx.headerWorkspaceId;
                    if (workspaceId === null) {
                        return { resources: [] };
                    }
                    const resources = await this.#listResources(ctx.ownerId, workspaceId);
                    return { resources: [...resources] };
                },
            }),
            {
                title: "Chat media attachment",
                description:
                    "Lazily fetch a photo, voice note, audio clip, PDF, or document from the chat bound to this workspace by message ID.",
            },
            async (uri, _variables, extra) => await readMediaResource(uri, extra),
        );

        server.registerResource(
            "chat-media-named",
            new ResourceTemplate("chat://media/{messageId}/{fileName}", { list: undefined }),
            {
                title: "Named chat media attachment",
                description:
                    "Lazily fetch a named chat media attachment from the chat bound to this workspace.",
            },
            async (uri, _variables, extra) => await readMediaResource(uri, extra),
        );

        // Preserve exact template advertising (single canonical template) and strict error mapping for malformed URIs.
        server.server.setRequestHandler("resources/templates/list", () => ({
            resourceTemplates: [
                {
                    uriTemplate: CHAT_MEDIA_URI_TEMPLATE,
                    name: "chat-media",
                    title: "Chat media attachment",
                    description:
                        "Lazily fetch a photo, voice note, audio clip, PDF, or document from the chat bound to this workspace by message ID.",
                },
            ],
        }));

        return server;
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
        const headerWorkspaceId =
            typeof rawWorkspace === "string" && rawWorkspace.trim().length > 0
                ? rawWorkspace.trim()
                : null;
        const rawSession = req.headers["x-plurnk-session"];
        const headerSessionName =
            typeof rawSession === "string" && rawSession.trim().length > 0
                ? rawSession.trim()
                : null;

        const bodyBuf = await readBodyBuffer(req);
        let parsedBody: unknown;
        try {
            parsedBody = JSON.parse(bodyBuf.toString("utf8")) as unknown;
        } catch (cause) {
            throw new HttpError(400, "invalid-json", "Bad Request", "MCP body must be valid JSON.", {
                cause,
            });
        }
        if (!isRecord(parsedBody)) {
            throw new HttpError(400, "invalid-rpc", "Bad Request", "MCP request must be a JSON object.");
        }
        const metaWorkspace =
            isRecord(parsedBody.params) && isRecord(parsedBody.params._meta)
                ? extractMetaString(parsedBody.params._meta, "plurnkWorkspace")
                : null;
        if (headerWorkspaceId === null && metaWorkspace === null) {
            throw new HttpError(
                400,
                "workspace-header-required",
                "Bad Request",
                "Missing X-Plurnk-Workspace header or _meta.plurnkWorkspace.",
            );
        }

        const headers = new Headers();
        for (const [key, value] of Object.entries(req.headers)) {
            if (value === undefined) continue;
            if (Array.isArray(value)) {
                for (const item of value) headers.append(key, item);
            } else {
                headers.set(key, value);
            }
        }
        // Ensure stateless legacy Streamable HTTP clients without explicit Accept header negotiate JSON cleanly.
        const accept = headers.get("accept") ?? "";
        if (!accept.includes("application/json") || !accept.includes("text/event-stream")) {
            headers.set("accept", "application/json, text/event-stream");
        }
        if (!headers.has("content-type")) {
            headers.set("content-type", "application/json");
        }

        const controller = new AbortController();
        const abort = (): void => {
            if (!controller.signal.aborted) controller.abort();
        };
        req.once("aborted", abort);
        res.once("close", () => {
            if (!res.writableEnded) abort();
        });

        const webRequest = new Request(
            new URL(req.url ?? MCP_ENDPOINT_PATH, `http://${req.headers.host ?? "127.0.0.1"}`).href,
            {
                method: "POST",
                headers,
                body: bodyBuf.toString("utf8"),
                signal: controller.signal,
            },
        );

        const response = await this.#callContext.run(
            { ownerId, headerWorkspaceId, headerSessionName },
            async () => {
                if (
                    await isLegacyRequest(webRequest, parsedBody, {
                        maxRequestBodySize: MAX_MCP_BODY_BYTES,
                    })
                ) {
                    const server = this.#buildServer();
                    const transport = new WebStandardStreamableHTTPServerTransport({
                        sessionIdGenerator: undefined,
                        enableJsonResponse: true,
                    });
                    try {
                        await server.connect(transport);
                        return await transport.handleRequest(webRequest, { parsedBody });
                    } finally {
                        await transport.close().catch(() => undefined);
                        await server.close().catch(() => undefined);
                    }
                }
                return await this.#handler.fetch(webRequest, { parsedBody });
            },
        );
        await writeWebResponse(response, res);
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
        name: "send_message" | "react" | "room_info",
        args: Readonly<Record<string, unknown>>,
        meta: unknown,
    ): Promise<CallToolResult> {
        const ctx = this.#requireContext();
        const workspaceId = this.#resolveWorkspaceId(meta);
        const workspace = await this.#store.getWorkspaceByOwnerAndId(ctx.ownerId, workspaceId);
        if (workspace === null) {
            return toolResult(
                {
                    error: "workspace-not-bound",
                    detail: `Workspace '${workspaceId}' is not bound to this owner.`,
                },
                true,
            );
        }
        const sessionName = this.#resolveSessionName(workspace, meta);
        const adapter = this.#adapterFor(workspace.engine);
        const targetRoomId =
            workspace.kind === "group" ? (workspace.active ? workspace.roomId : null) : null;
        const threadId = workspace.kind === "group" ? threadIdFromSessionName(sessionName) : null;

        if (name === "room_info") {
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

        if (name === "send_message") {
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
                        ? await this.#resolveOwnerChatUserId(ctx.ownerId, adapter.engine)
                        : ctx.ownerId;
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
                    // Best-effort passive stream capture; chat delivery already succeeded.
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
            reactRoomId =
                this.#resolveOwnerChatUserId !== undefined
                    ? await this.#resolveOwnerChatUserId(ctx.ownerId, adapter.engine)
                    : ctx.ownerId;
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

    async #listResources(ownerId: string, workspaceId: string): Promise<readonly Resource[]> {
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

    #formatResourceMetadata(record: ChatMediaRecord): Resource {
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

    async #readResource(ownerId: string, workspaceId: string, rawUri: string) {
        const uri = rawUri.trim();
        const parsed = parseChatMediaResourceUri(uri);
        if (parsed === null) {
            throw new ProtocolError(
                ProtocolErrorCode.InvalidParams,
                `Unsupported chat media resource URI '${uri}'.`,
            );
        }

        const workspace = await this.#store.getWorkspaceByOwnerAndId(ownerId, workspaceId);
        if (workspace === null) {
            throw new ResourceNotFoundError(
                uri,
                `Workspace '${workspaceId}' is not bound to this owner.`,
            );
        }
        if (workspace.kind === "group" && !workspace.active) {
            throw new ResourceNotFoundError(
                uri,
                `Workspace '${workspaceId}' is not linked to an active chat room.`,
            );
        }
        if (this.#store.getChatMedia === undefined) {
            throw new ResourceNotFoundError(
                uri,
                "Chat media indexing is not enabled on this state store.",
            );
        }

        const record = await this.#store.getChatMedia(workspace.id, parsed.messageId);
        if (record === null) {
            throw new ResourceNotFoundError(
                uri,
                `No chat media recorded for message #${parsed.messageId} in workspace '${workspaceId}'.`,
            );
        }
        if (record.sizeBytes !== null && record.sizeBytes > this.#maxMediaBytes) {
            throw new ProtocolError(
                ProtocolErrorCode.InternalError,
                `Chat media #${record.messageId} (${record.sizeBytes} bytes) exceeds limit of ${this.#maxMediaBytes} bytes.`,
            );
        }
        const adapter = this.#adapterFor(workspace.engine);
        if (adapter === null || adapter.downloadMedia === undefined) {
            throw new ProtocolError(
                ProtocolErrorCode.InternalError,
                "Media download is unavailable on this chat adapter.",
            );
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
            return { contents: [content] };
        } catch (error) {
            const detail = error instanceof Error ? error.message : "Chat media download failed.";
            throw new ProtocolError(ProtocolErrorCode.InternalError, detail);
        }
    }
}
