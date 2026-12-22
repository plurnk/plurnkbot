// {§plurnkbot-chat-bridge} {§plurnkbot-mcp} {§plurnkbot-model-perspective}
// Loopback-only, workspace-scoped Streamable HTTP MCP server (/mcp) built on
// @modelcontextprotocol/server (createMcpHandler + McpServer + ResourceTemplate),
// authenticating Plurnk via PlurnkBackend, projecting context-exact engine-neutral
// tools/schemas per workspace, and binding every chat action strictly to unforgeable
// _meta.plurnkWorkspace / _meta.plurnkSession.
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
    type Tool,
} from "@modelcontextprotocol/server";
import {
    buildMcpResourceUri,
    isLoopbackHost,
    isRecord,
    normalizeExteriorActorProfiles,
    type ExteriorActorProfile,
} from "@plurnk/plurnk-contracts";
import {
    CHAT_TOPIC_ICON_COLORS,
    DEFAULT_MAX_MEDIA_BYTES,
    isTextMediaMimeType,
    type ChatAdapter,
    type ChatBotPermissions,
    type ChatDefaultPermissions,
    type ChatEngine,
    type ChatInviteLink,
    type ChatMemberDetails,
    type ChatRoomType,
    type ChatTopicIconColor,
} from "../chat/ChatAdapter.ts";
import {
    DM_SESSION_NAME,
    GROUP_SESSION_NAME,
    isGroupSessionName,
    sessionNameForThread,
    threadIdFromSessionName,
} from "../chat/ChatBridge.ts";
import type { BoundWorkspace, ChatMediaRecord, ChatStateStore } from "../chat/ChatStateStore.ts";
import HttpError from "../HttpError.ts";
import { PACKAGE_VERSION } from "../Version.ts";

export const MCP_ENDPOINT_PATH = "/mcp";
export const DEFAULT_MCP_ALIAS = "plurnkbot";
export const CHAT_MEDIA_URI_TEMPLATE = "chat://media/{messageId}";
const MAX_MCP_BODY_BYTES = 128 * 1024;
const MAX_LISTED_MEDIA_RESOURCES = 50;
const ISO_8601_UTC_PATTERN =
    /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:\d{2})$/u;
const TOPIC_ICON_COLOR_SET = new Set<string>(CHAT_TOPIC_ICON_COLORS);

export function buildChatMediaResourceUri(messageId: string, fileName?: string): string {
    const encodedId = encodeURIComponent(messageId.trim());
    const cleanName = typeof fileName === "string" ? fileName.trim() : "";
    if (cleanName.length === 0) {
        return `chat://media/${encodedId}`;
    }
    return `chat://media/${encodedId}/${encodeURIComponent(cleanName)}`;
}

export const buildPlurnkMcpResourceUri: (mcpAlias: string, resourceUri: string) => string =
    buildMcpResourceUri;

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

function parseIsoTimestampSec(raw: unknown): number | "invalid" | undefined {
    if (raw === undefined) return undefined;
    if (typeof raw !== "string") return "invalid";
    const trimmed = raw.trim();
    if (!ISO_8601_UTC_PATTERN.test(trimmed)) return "invalid";
    const ms = Date.parse(trimmed);
    if (!Number.isFinite(ms)) return "invalid";
    const sec = Math.floor(ms / 1000);
    return sec > 0 ? sec : "invalid";
}

function formatIsoTimestampSec(sec: number | null | undefined): string | undefined {
    if (typeof sec !== "number" || !Number.isFinite(sec) || sec <= 0) {
        return undefined;
    }
    return new Date(sec * 1000).toISOString().replace(".000Z", "Z");
}

function formatInviteLinkReceipt(link: ChatInviteLink): Record<string, unknown> {
    const expiresAt = formatIsoTimestampSec(link.expireDateSec);
    return {
        ok: true,
        inviteLink: link.inviteLink,
        ...(typeof link.name === "string" && link.name.length > 0 ? { name: link.name } : {}),
        ...(expiresAt !== undefined ? { expiresAt } : {}),
        ...(typeof link.memberLimit === "number" && link.memberLimit > 0
            ? { memberLimit: link.memberLimit }
            : {}),
        ...(link.createsJoinRequest !== undefined
            ? { createsJoinRequest: link.createsJoinRequest }
            : {}),
        ...(typeof link.pendingJoinRequestCount === "number" && link.pendingJoinRequestCount > 0
            ? { pendingJoinRequestCount: link.pendingJoinRequestCount }
            : {}),
        ...(link.isPrimary !== undefined ? { isPrimary: link.isPrimary } : {}),
        ...(link.isRevoked !== undefined ? { isRevoked: link.isRevoked } : {}),
    };
}

function formatMemberReceipt(member: ChatMemberDetails): Record<string, unknown> {
    const until = formatIsoTimestampSec(member.untilDateSec);
    return {
        user: {
            userId: member.user.userId,
            ...(member.user.username !== null ? { username: member.user.username } : {}),
            displayName: member.user.displayName,
            ...(member.user.isBot ? { isBot: true } : {}),
        },
        status: member.status,
        ...(typeof member.customTitle === "string" && member.customTitle.length > 0
            ? { customTitle: member.customTitle }
            : {}),
        ...(member.isAnonymous === true ? { isAnonymous: true } : {}),
        ...(until !== undefined ? { until } : {}),
        ...(member.adminRights !== undefined && member.adminRights !== null
            ? { adminRights: member.adminRights }
            : {}),
        ...(member.memberPermissions !== undefined && member.memberPermissions !== null
            ? { memberPermissions: member.memberPermissions }
            : {}),
    };
}

function projectToolSchema(
    rawSchema: Tool["inputSchema"],
    includeThreadId: boolean,
): Tool["inputSchema"] {
    if (includeThreadId || rawSchema.properties === undefined || !("threadId" in rawSchema.properties)) {
        return rawSchema;
    }
    const filteredProps = Object.fromEntries(
        Object.entries(rawSchema.properties).filter(([key]) => key !== "threadId"),
    );
    return {
        ...rawSchema,
        properties: filteredProps,
    };
}

interface ToolAnnotationsSpec {
    readonly readOnlyHint: boolean;
    readonly destructiveHint: boolean;
    readonly idempotentHint: boolean;
    readonly openWorldHint: boolean;
}

interface ToolVisibilityContext {
    readonly adapter: ChatAdapter;
    readonly isPersonalDm: boolean;
    readonly roomType: ChatRoomType;
    readonly isForum: boolean;
    readonly perms: ChatBotPermissions;
}

interface ProjectedTool {
    readonly def: McpToolDefinition;
    readonly includeThreadId: boolean;
}

type ToolName =
    | "send_message"
    | "edit_message"
    | "delete_message"
    | "delete_messages"
    | "copy_message"
    | "forward_message"
    | "send_media"
    | "send_poll"
    | "stop_poll"
    | "pin_message"
    | "unpin_message"
    | "react"
    | "room_info"
    | "set_room_title"
    | "set_room_description"
    | "set_room_permissions"
    | "create_topic"
    | "edit_topic"
    | "close_topic"
    | "reopen_topic"
    | "delete_topic"
    | "create_invite_link"
    | "edit_invite_link"
    | "revoke_invite_link"
    | "get_member"
    | "restrict_member"
    | "ban_member"
    | "unban_member"
    | "approve_join_request"
    | "decline_join_request"
    | "promote_member";

interface McpToolDefinition {
    readonly name: ToolName;
    readonly description: string;
    readonly annotations: ToolAnnotationsSpec;
    readonly rawSchema: Tool["inputSchema"];
    readonly allowInDm: boolean;
    readonly checkAdapterMethod: (adapter: ChatAdapter) => boolean;
    readonly checkRoomAccess: (ctx: ToolVisibilityContext) => boolean;
}

const DEFAULT_PERMISSIONS_PROPERTIES: NonNullable<Tool["inputSchema"]["properties"]> =
    Object.freeze({
        canSendMessages: { type: "boolean", description: "Allow sending text messages." },
        canSendAudios: { type: "boolean", description: "Allow sending audio files." },
        canSendDocuments: { type: "boolean", description: "Allow sending documents." },
        canSendPhotos: { type: "boolean", description: "Allow sending photos." },
        canSendVideos: { type: "boolean", description: "Allow sending videos." },
        canSendVideoNotes: { type: "boolean", description: "Allow sending video notes." },
        canSendVoiceNotes: { type: "boolean", description: "Allow sending voice notes." },
        canSendPolls: { type: "boolean", description: "Allow sending polls." },
        canSendOtherMessages: {
            type: "boolean",
            description: "Allow sending animations, stickers, and inline results.",
        },
        canAddWebPagePreviews: { type: "boolean", description: "Allow link previews." },
        canChangeInfo: { type: "boolean", description: "Allow changing room title and settings." },
        canInviteUsers: { type: "boolean", description: "Allow inviting new members." },
        canPinMessages: { type: "boolean", description: "Allow pinning messages." },
        canManageTopics: { type: "boolean", description: "Allow creating forum topics." },
    });

function canPublishInRoom(ctx: ToolVisibilityContext): boolean {
    if (ctx.roomType === "channel") {
        return ctx.perms.isAdmin && ctx.perms.canPostMessages === true;
    }
    return true;
}

function canEditBotPostInRoom(ctx: ToolVisibilityContext): boolean {
    if (ctx.roomType === "channel") {
        return (
            ctx.perms.isAdmin &&
            (ctx.perms.canEditMessages === true || ctx.perms.canPostMessages === true)
        );
    }
    return true;
}

function canPinInRoom(ctx: ToolVisibilityContext): boolean {
    if (!ctx.perms.isAdmin) return false;
    if (ctx.roomType === "channel") {
        return (
            ctx.perms.canPinMessages === true ||
            ctx.perms.canEditMessages === true ||
            ctx.perms.canPostMessages === true
        );
    }
    return ctx.perms.canPinMessages === true;
}

function canManageForumTopics(ctx: ToolVisibilityContext): boolean {
    return (
        ctx.roomType === "supergroup" &&
        ctx.isForum &&
        ctx.perms.isAdmin &&
        ctx.perms.canManageTopics === true
    );
}

const MCP_TOOL_DEFINITIONS: readonly McpToolDefinition[] = Object.freeze<McpToolDefinition[]>([
    {
        name: "send_message",
        description:
            "Send a proactive message to this workspace's chat (normal turn replies deliver automatically via plurnk.done).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: false,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["text"],
            properties: {
                text: { type: "string", minLength: 1, description: "Markdown message text." },
                replyToMessageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Optional message ID to reply to.",
                },
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional forum topic thread ID override.",
                },
            },
        },
        allowInDm: true,
        checkAdapterMethod: () => true,
        checkRoomAccess: canPublishInRoom,
    },
    {
        name: "edit_message",
        description: "Edit a message previously sent by the bot.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId", "text"],
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Message ID to edit.",
                },
                text: { type: "string", minLength: 1, description: "Updated Markdown text." },
            },
        },
        allowInDm: true,
        checkAdapterMethod: (a) => a.editMessage !== undefined,
        checkRoomAccess: canEditBotPostInRoom,
    },
    {
        name: "delete_message",
        description:
            "Delete a message by ID (chat platforms enforce server-side age limits such as 48-hour deletion windows).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: true,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId"],
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Message ID to delete.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.deleteMessage !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canDeleteMessages === true,
    },
    {
        name: "delete_messages",
        description:
            "Batch-delete 1..100 messages by ID (subject to server-side 48-hour deletion age limits).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: true,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageIds"],
            properties: {
                messageIds: {
                    type: "array",
                    minItems: 1,
                    maxItems: 100,
                    items: { type: "string", minLength: 1, maxLength: 128 },
                    description: "1..100 message IDs to delete.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.deleteMessages !== undefined || a.deleteMessage !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canDeleteMessages === true,
    },
    {
        name: "copy_message",
        description:
            "Copy a message into this chat without forwarding attribution (from this chat, its linked chat, or another owned workspace).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: false,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId"],
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Source message ID to copy.",
                },
                fromRoomId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Optional source room ID (defaults to this chat).",
                },
                caption: {
                    type: "string",
                    maxLength: 1024,
                    description: "Optional replacement Markdown caption for media.",
                },
                replyToMessageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Optional destination message ID to reply to.",
                },
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional destination forum topic thread ID.",
                },
            },
        },
        allowInDm: true,
        checkAdapterMethod: (a) => a.copyMessage !== undefined,
        checkRoomAccess: canPublishInRoom,
    },
    {
        name: "forward_message",
        description:
            "Forward a message with sender attribution into this chat (from this chat, its linked chat, or another owned workspace).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: false,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId"],
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Source message ID to forward.",
                },
                fromRoomId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Optional source room ID (defaults to this chat).",
                },
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional destination forum topic thread ID.",
                },
            },
        },
        allowInDm: true,
        checkAdapterMethod: (a) => a.forwardMessage !== undefined,
        checkRoomAccess: canPublishInRoom,
    },
    {
        name: "send_media",
        description:
            "Send a photo, document, audio clip, or video using a public https:// URL or a chat://media/{messageId} URI from this workspace.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: false,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["kind", "media"],
            properties: {
                kind: {
                    type: "string",
                    enum: ["photo", "document", "audio", "video"],
                    description: "Media attachment kind.",
                },
                media: {
                    type: "string",
                    minLength: 1,
                    maxLength: 2048,
                    description: "Public https:// URL or workspace chat://media/{messageId} URI.",
                },
                caption: {
                    type: "string",
                    maxLength: 1024,
                    description: "Optional Markdown caption.",
                },
                replyToMessageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Optional message ID to reply to.",
                },
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional forum topic thread ID.",
                },
            },
        },
        allowInDm: true,
        checkAdapterMethod: (a) => a.sendMedia !== undefined,
        checkRoomAccess: canPublishInRoom,
    },
    {
        name: "send_poll",
        description: "Publish a native poll or quiz (2..12 options).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: false,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["question", "options"],
            properties: {
                question: {
                    type: "string",
                    minLength: 1,
                    maxLength: 300,
                    description: "Poll question (1..300 chars).",
                },
                options: {
                    type: "array",
                    minItems: 2,
                    maxItems: 12,
                    items: { type: "string", minLength: 1, maxLength: 100 },
                    description: "2..12 answer options (each 1..100 chars).",
                },
                isAnonymous: {
                    type: "boolean",
                    description: "Whether votes are anonymous (default true).",
                },
                allowsMultipleAnswers: {
                    type: "boolean",
                    description: "Allow selecting multiple options (regular polls only).",
                },
                type: {
                    type: "string",
                    enum: ["regular", "quiz"],
                    description: "Poll mode ('regular' or 'quiz').",
                },
                correctOptionId: {
                    type: "integer",
                    minimum: 0,
                    maximum: 11,
                    description: "0-based index of the correct option when type is 'quiz'.",
                },
                explanation: {
                    type: "string",
                    maxLength: 200,
                    description: "Optional quiz explanation shown after voting.",
                },
                replyToMessageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Optional message ID to reply to.",
                },
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional forum topic thread ID.",
                },
            },
        },
        allowInDm: true,
        checkAdapterMethod: (a) => a.sendPoll !== undefined,
        checkRoomAccess: canPublishInRoom,
    },
    {
        name: "stop_poll",
        description: "Close a poll sent by the bot and return its final vote tally.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId"],
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Message ID of the poll to close.",
                },
            },
        },
        allowInDm: true,
        checkAdapterMethod: (a) => a.stopPoll !== undefined,
        checkRoomAccess: canEditBotPostInRoom,
    },
    {
        name: "pin_message",
        description: "Pin a message in this room or channel.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId"],
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Message ID to pin.",
                },
                disableNotification: {
                    type: "boolean",
                    description: "Pin silently without notifying members (default false).",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.pinMessage !== undefined,
        checkRoomAccess: canPinInRoom,
    },
    {
        name: "unpin_message",
        description: "Unpin a message (or the most recent pin when messageId is omitted).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Optional message ID to unpin.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.unpinMessage !== undefined,
        checkRoomAccess: canPinInRoom,
    },
    {
        name: "react",
        description: "Set an emoji reaction on a message.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["messageId", "emoji"],
            properties: {
                messageId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Message ID to react to.",
                },
                emoji: { type: "string", minLength: 1, description: "Emoji reaction." },
            },
        },
        allowInDm: true,
        checkAdapterMethod: (a) => a.react !== undefined,
        checkRoomAccess: () => true,
    },
    {
        name: "room_info",
        description:
            "Inspect room metadata, member count, linked room ID, default permissions, bot permissions, and human administrators.",
        annotations: {
            readOnlyHint: true,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: false,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            properties: {},
        },
        allowInDm: false,
        checkAdapterMethod: () => true,
        checkRoomAccess: () => true,
    },
    {
        name: "set_room_title",
        description: "Update the room or channel title.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["title"],
            properties: {
                title: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "New title (1..128 chars).",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.setRoomTitle !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canChangeInfo === true,
    },
    {
        name: "set_room_description",
        description: "Update the room or channel description.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["description"],
            properties: {
                description: {
                    type: "string",
                    maxLength: 255,
                    description: "New description (0..255 chars; empty clears).",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.setRoomDescription !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canChangeInfo === true,
    },
    {
        name: "set_room_permissions",
        description: "Set default messaging permissions for non-admin room members.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: true,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            properties: DEFAULT_PERMISSIONS_PROPERTIES,
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.setRoomPermissions !== undefined,
        checkRoomAccess: (ctx) =>
            ctx.roomType !== "channel" &&
            ctx.perms.isAdmin &&
            ctx.perms.canRestrictMembers === true,
    },
    {
        name: "create_topic",
        description: "Create a new forum topic thread.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: false,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["name"],
            properties: {
                name: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "Topic name (1..128 chars).",
                },
                iconColor: {
                    type: "string",
                    enum: [...CHAT_TOPIC_ICON_COLORS],
                    description: "Optional topic badge color.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.createTopic !== undefined,
        checkRoomAccess: canManageForumTopics,
    },
    {
        name: "edit_topic",
        description: "Rename an existing forum topic thread.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["threadId", "name"],
            properties: {
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Forum topic thread ID to rename.",
                },
                name: {
                    type: "string",
                    minLength: 1,
                    maxLength: 128,
                    description: "New topic name (1..128 chars).",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.editTopic !== undefined,
        checkRoomAccess: canManageForumTopics,
    },
    {
        name: "close_topic",
        description: "Close an open forum topic thread.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["threadId"],
            properties: {
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Forum topic thread ID to close.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.closeTopic !== undefined,
        checkRoomAccess: canManageForumTopics,
    },
    {
        name: "reopen_topic",
        description: "Reopen a closed forum topic thread.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["threadId"],
            properties: {
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Forum topic thread ID to reopen.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.reopenTopic !== undefined,
        checkRoomAccess: canManageForumTopics,
    },
    {
        name: "delete_topic",
        description: "Permanently delete a forum topic thread and its messages.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: true,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["threadId"],
            properties: {
                threadId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Forum topic thread ID to delete.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.deleteTopic !== undefined,
        checkRoomAccess: canManageForumTopics,
    },
    {
        name: "create_invite_link",
        description: "Create an invite link for this room or channel.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: false,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            properties: {
                name: {
                    type: "string",
                    maxLength: 32,
                    description: "Optional invite link label (max 32 chars).",
                },
                expiresAt: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional ISO-8601 UTC expiration timestamp (e.g. '2026-12-31T23:59:59Z').",
                },
                memberLimit: {
                    type: "integer",
                    minimum: 1,
                    maximum: 99999,
                    description: "Maximum simultaneous joins (cannot combine with createsJoinRequest).",
                },
                createsJoinRequest: {
                    type: "boolean",
                    description: "Require admin approval before applicants join.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.createInviteLink !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canInviteUsers === true,
    },
    {
        name: "edit_invite_link",
        description: "Edit a non-primary invite link created by the bot.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["inviteLink"],
            properties: {
                inviteLink: {
                    type: "string",
                    minLength: 1,
                    maxLength: 256,
                    description: "Invite link URL to edit.",
                },
                name: { type: "string", maxLength: 32, description: "Invite link label." },
                expiresAt: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional ISO-8601 UTC expiration timestamp.",
                },
                memberLimit: {
                    type: "integer",
                    minimum: 1,
                    maximum: 99999,
                    description: "Maximum simultaneous joins.",
                },
                createsJoinRequest: {
                    type: "boolean",
                    description: "Require admin approval before applicants join.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.editInviteLink !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canInviteUsers === true,
    },
    {
        name: "revoke_invite_link",
        description: "Revoke an invite link created by the bot.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: true,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["inviteLink"],
            properties: {
                inviteLink: {
                    type: "string",
                    minLength: 1,
                    maxLength: 256,
                    description: "Invite link URL to revoke.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.revokeInviteLink !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canInviteUsers === true,
    },
    {
        name: "get_member",
        description: "Inspect a member's status, custom title, and permissions.",
        annotations: {
            readOnlyHint: true,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: false,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["userId"],
            properties: {
                userId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "User ID to inspect.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.getMember !== undefined,
        checkRoomAccess: () => true,
    },
    {
        name: "restrict_member",
        description: "Restrict or restore messaging permissions for a non-admin member.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["userId", "permissions"],
            properties: {
                userId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "User ID to restrict or restore.",
                },
                permissions: {
                    type: "object",
                    additionalProperties: false,
                    properties: DEFAULT_PERMISSIONS_PROPERTIES,
                    description: "Member permission flags (false restricts, true permits).",
                },
                until: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional ISO-8601 UTC timestamp when restrictions lift (omit for permanent).",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.restrictMember !== undefined,
        checkRoomAccess: (ctx) =>
            ctx.roomType !== "channel" &&
            ctx.perms.isAdmin &&
            ctx.perms.canRestrictMembers === true,
    },
    {
        name: "ban_member",
        description: "Ban a user from this room or channel.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: true,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["userId"],
            properties: {
                userId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "User ID to ban.",
                },
                until: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "Optional ISO-8601 UTC timestamp when the ban expires (omit for permanent).",
                },
                revokeMessages: {
                    type: "boolean",
                    description: "Also delete recent messages from the banned user.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.banMember !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canRestrictMembers === true,
    },
    {
        name: "unban_member",
        description: "Lift a ban on a user in this room or channel.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["userId"],
            properties: {
                userId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "User ID to unban.",
                },
                onlyIfBanned: {
                    type: "boolean",
                    description: "Do nothing if the user is not currently banned (default true).",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.unbanMember !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canRestrictMembers === true,
    },
    {
        name: "approve_join_request",
        description: "Approve a pending join request for an applicant.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: false,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["userId"],
            properties: {
                userId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "User ID of the applicant.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.approveJoinRequest !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canInviteUsers === true,
    },
    {
        name: "decline_join_request",
        description: "Decline a pending join request for an applicant.",
        annotations: {
            readOnlyHint: false,
            destructiveHint: true,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["userId"],
            properties: {
                userId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "User ID of the applicant.",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.declineJoinRequest !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canInviteUsers === true,
    },
    {
        name: "promote_member",
        description:
            "Promote or update administrator rights for a member (limited to rights the bot itself holds).",
        annotations: {
            readOnlyHint: false,
            destructiveHint: true,
            idempotentHint: true,
            openWorldHint: true,
        },
        rawSchema: {
            type: "object",
            additionalProperties: false,
            required: ["userId"],
            properties: {
                userId: {
                    type: "string",
                    minLength: 1,
                    maxLength: 64,
                    description: "User ID to promote or update.",
                },
                isAnonymous: { type: "boolean", description: "Hide admin identity on posts." },
                canManageChat: { type: "boolean", description: "Access room logs, stats, and join requests." },
                canDeleteMessages: { type: "boolean", description: "Delete messages of other users." },
                canManageVideoChats: { type: "boolean", description: "Manage voice/video chats." },
                canRestrictMembers: { type: "boolean", description: "Restrict, ban, or unban members." },
                canPromoteMembers: { type: "boolean", description: "Add new administrators." },
                canChangeInfo: { type: "boolean", description: "Change room title, photo, and description." },
                canInviteUsers: { type: "boolean", description: "Invite users and manage invite links." },
                canPostMessages: { type: "boolean", description: "Post messages in channels." },
                canEditMessages: { type: "boolean", description: "Edit messages in channels." },
                canPinMessages: { type: "boolean", description: "Pin messages." },
                canManageTopics: { type: "boolean", description: "Manage forum topics." },
                customTitle: {
                    type: "string",
                    maxLength: 16,
                    description: "Optional custom admin badge title (0..16 chars, no emoji).",
                },
            },
        },
        allowInDm: false,
        checkAdapterMethod: (a) => a.promoteMember !== undefined,
        checkRoomAccess: (ctx) => ctx.perms.isAdmin && ctx.perms.canPromoteMembers === true,
    },
]);

export interface McpToolInvocationContext {
    readonly ownerId: string;
    readonly workspaceId: string;
    readonly sessionName: string;
    readonly toolName: string;
    readonly plurnkActors: readonly ExteriorActorProfile[];
}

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
    readonly onToolInvoked?: (context: McpToolInvocationContext) => void;
}

interface McpCallContext {
    readonly ownerId: string;
    readonly headerWorkspaceId: string | null;
    readonly headerSessionName: string | null;
    readonly plurnkActors: readonly ExteriorActorProfile[];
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

export function extractPlurnkActors(meta: unknown): readonly ExteriorActorProfile[] {
    if (!isRecord(meta) || !Array.isArray(meta.plurnkActors)) {
        return [];
    }
    return normalizeExteriorActorProfiles(meta.plurnkActors);
}

function parseDefaultPermissionsArg(raw: unknown): ChatDefaultPermissions {
    if (!isRecord(raw)) return {};
    const out: Record<string, boolean> = {};
    for (const key of Object.keys(DEFAULT_PERMISSIONS_PROPERTIES)) {
        if (typeof raw[key] === "boolean") {
            out[key] = raw[key] as boolean;
        }
    }
    return out as ChatDefaultPermissions;
}

function adapterSupportsTool(adapter: ChatAdapter, def: McpToolDefinition): boolean {
    if (adapter.supportsToolAction !== undefined) {
        return adapter.supportsToolAction(def.name);
    }
    return def.checkAdapterMethod(adapter);
}

export default class PlurnkbotMcpServer {
    readonly #store: ChatStateStore;
    readonly #authenticateToken: PlurnkbotMcpServerOptions["authenticateToken"];
    readonly #adapters = new Map<ChatEngine, ChatAdapter>();
    readonly #defaultAdapter: ChatAdapter | null;
    readonly #resolveOwnerChatUserId: PlurnkbotMcpServerOptions["resolveOwnerChatUserId"];
    readonly #maxMediaBytes: number;
    readonly #onGroupMessageSent: PlurnkbotMcpServerOptions["onGroupMessageSent"];
    readonly #onToolInvoked: PlurnkbotMcpServerOptions["onToolInvoked"];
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
        this.#onToolInvoked = options.onToolInvoked;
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

    #resolveOptionalWorkspaceId(meta: unknown): string | null {
        const ctx = this.#requireContext();
        return extractMetaString(meta, "plurnkWorkspace") ?? ctx.headerWorkspaceId;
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
            { name: "plurnkbot", version: PACKAGE_VERSION },
            { capabilities: { tools: { listChanged: false }, resources: {} } },
        );

        for (const def of MCP_TOOL_DEFINITIONS) {
            server.registerTool(
                def.name,
                {
                    description: def.description,
                    annotations: def.annotations,
                    inputSchema: fromJsonSchema<Record<string, unknown>>(def.rawSchema as never),
                },
                async (args, extra) =>
                    await this.#invokeTool(def.name, args, extra.mcpReq._meta),
            );
        }

        // Dynamic per-workspace discovery hygiene ({§plurnkbot-model-perspective}): filter tools/list
        // and project only applicable input properties (omitting threadId outside forum supergroups).
        server.server.setRequestHandler("tools/list", async (request) => {
            const visible = await this.#listVisibleTools(request.params?._meta);
            return {
                tools: visible.map(({ def, includeThreadId }) => ({
                    name: def.name,
                    description: def.description,
                    inputSchema: projectToolSchema(def.rawSchema, includeThreadId),
                    annotations: def.annotations,
                })),
            };
        });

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
                    const workspaceId = this.#resolveOptionalWorkspaceId(extra.mcpReq._meta);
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
                    "Lazily fetch a photo, voice note, audio clip, PDF, or document from this workspace's chat by message ID.",
            },
            async (uri, _variables, extra) => await readMediaResource(uri, extra),
        );

        server.registerResource(
            "chat-media-named",
            new ResourceTemplate("chat://media/{messageId}/{fileName}", { list: undefined }),
            {
                title: "Named chat media attachment",
                description:
                    "Lazily fetch a named chat media attachment from this workspace's chat.",
            },
            async (uri, _variables, extra) => await readMediaResource(uri, extra),
        );

        server.server.setRequestHandler("resources/templates/list", async (request) => {
            const ctx = this.#requireContext();
            const workspaceId = this.#resolveOptionalWorkspaceId(request.params?._meta);
            if (workspaceId === null) {
                return { resourceTemplates: [] };
            }
            const workspace = await this.#store.getWorkspaceByOwnerAndId(ctx.ownerId, workspaceId);
            if (workspace === null || (workspace.kind === "group" && !workspace.active)) {
                return { resourceTemplates: [] };
            }
            return {
                resourceTemplates: [
                    {
                        uriTemplate: CHAT_MEDIA_URI_TEMPLATE,
                        name: "chat-media",
                        title: "Chat media attachment",
                        description:
                            "Lazily fetch a photo, voice note, audio clip, PDF, or document from this workspace's chat by message ID.",
                    },
                ],
            };
        });

        return server;
    }

    async #listVisibleTools(meta: unknown): Promise<readonly ProjectedTool[]> {
        const ctx = this.#requireContext();
        const workspaceId = this.#resolveOptionalWorkspaceId(meta);
        if (workspaceId === null) {
            return [];
        }
        const workspace = await this.#store.getWorkspaceByOwnerAndId(ctx.ownerId, workspaceId);
        if (workspace === null) {
            return [];
        }
        if (workspace.kind === "group" && (!workspace.active || workspace.roomId === null)) {
            return [];
        }
        const adapter = this.#adapterFor(workspace.engine);
        if (adapter === null) {
            return [];
        }

        if (workspace.kind === "personal") {
            return MCP_TOOL_DEFINITIONS.filter(
                (def) => def.allowInDm && adapterSupportsTool(adapter, def),
            ).map((def) => ({ def, includeThreadId: false }));
        }

        const roomId = workspace.roomId!;
        let roomType: ChatRoomType = "supergroup";
        let isForum = false;
        let perms: ChatBotPermissions = { isAdmin: false };
        if (adapter.getRoomDetails !== undefined) {
            try {
                const details = await adapter.getRoomDetails(roomId);
                if (details !== null) {
                    if (details.roomType !== undefined) {
                        roomType = details.roomType;
                    }
                    if (details.isForum === true) {
                        isForum = true;
                    }
                    if (details.botPermissions !== undefined && details.botPermissions !== null) {
                        perms = details.botPermissions;
                    }
                }
            } catch {
                // Fail-safe discovery fallback on transient API blip: expose non-admin base tools.
            }
        }
        const visCtx: ToolVisibilityContext = {
            adapter,
            isPersonalDm: false,
            roomType,
            isForum,
            perms,
        };
        return MCP_TOOL_DEFINITIONS.filter(
            (def) => adapterSupportsTool(adapter, def) && def.checkRoomAccess(visCtx),
        ).map((def) => ({ def, includeThreadId: isForum }));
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
        const requestMeta =
            isRecord(parsedBody.params) && isRecord(parsedBody.params._meta)
                ? parsedBody.params._meta
                : null;
        const metaWorkspace =
            requestMeta !== null ? extractMetaString(requestMeta, "plurnkWorkspace") : null;
        const requestActors = extractPlurnkActors(requestMeta);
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
            { ownerId, headerWorkspaceId, headerSessionName, plurnkActors: requestActors },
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

    async #resolveTargetRoomId(
        ownerId: string,
        workspace: BoundWorkspace,
        adapter: ChatAdapter,
    ): Promise<string | null> {
        if (workspace.kind === "group") {
            return workspace.active ? workspace.roomId : null;
        }
        return this.#resolveOwnerChatUserId !== undefined
            ? await this.#resolveOwnerChatUserId(ownerId, adapter.engine)
            : ownerId;
    }

    async #authorizeSourceRoom(
        ownerId: string,
        adapter: ChatAdapter,
        destinationRoomId: string,
        requestedFromRoomId: string | undefined,
    ): Promise<string | null> {
        if (requestedFromRoomId === undefined || requestedFromRoomId.trim().length === 0) {
            return destinationRoomId;
        }
        const cleanFrom = requestedFromRoomId.trim();
        if (cleanFrom === destinationRoomId) {
            return cleanFrom;
        }
        const ownerChatUserId =
            this.#resolveOwnerChatUserId !== undefined
                ? await this.#resolveOwnerChatUserId(ownerId, adapter.engine)
                : ownerId;
        if (ownerChatUserId !== null && cleanFrom === ownerChatUserId) {
            return cleanFrom;
        }
        const owned = await this.#store.listWorkspacesByOwner(ownerId);
        if (owned.some((ws) => ws.active && ws.engine === adapter.engine && ws.roomId === cleanFrom)) {
            return cleanFrom;
        }
        if (adapter.getRoomDetails !== undefined) {
            const details = await adapter.getRoomDetails(destinationRoomId).catch(() => null);
            if (details?.linkedRoomId === cleanFrom) {
                return cleanFrom;
            }
        }
        return null;
    }

    async #recordGroupTranscript(
        workspace: BoundWorkspace,
        text: string,
        messageId: string | null,
        replyToMessageId: string | null,
        sessionName: string,
    ): Promise<void> {
        if (workspace.kind !== "group" || this.#onGroupMessageSent === undefined) {
            return;
        }
        try {
            await this.#onGroupMessageSent(
                workspace,
                text,
                messageId,
                Math.floor(Date.now() / 1000),
                replyToMessageId,
                sessionName,
            );
        } catch {
            // Best-effort passive stream capture; chat delivery already succeeded.
        }
    }

    async #invokeTool(
        name: ToolName,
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
        const def = MCP_TOOL_DEFINITIONS.find((item) => item.name === name);
        if (workspace.kind === "personal" && def !== undefined && !def.allowInDm) {
            return toolResult(
                {
                    error: "room-only-tool",
                    detail: `Tool '${name}' is only available on group, supergroup, or channel workspaces.`,
                },
                true,
            );
        }

        const sessionName = this.#resolveSessionName(workspace, meta);
        const plurnkActors =
            isRecord(meta) && Array.isArray(meta.plurnkActors)
                ? extractPlurnkActors(meta)
                : ctx.plurnkActors;
        this.#onToolInvoked?.({
            ownerId: ctx.ownerId,
            workspaceId: workspace.workspaceId,
            sessionName,
            toolName: name,
            plurnkActors,
        });
        const adapter = this.#adapterFor(workspace.engine);
        const targetRoomId =
            workspace.kind === "group" ? (workspace.active ? workspace.roomId : null) : null;
        const sessionThreadId =
            workspace.kind === "group" ? threadIdFromSessionName(sessionName) : null;

        if (name === "room_info") {
            const [admins, details, topicRow] = await Promise.all([
                workspace.kind === "group" &&
                workspace.active &&
                workspace.roomId !== null &&
                adapter !== null
                    ? adapter.listRoomAdmins(workspace.roomId)
                    : Promise.resolve([]),
                workspace.kind === "group" &&
                workspace.active &&
                workspace.roomId !== null &&
                adapter?.getRoomDetails !== undefined
                    ? adapter.getRoomDetails(workspace.roomId).catch(() => null)
                    : Promise.resolve(null),
                sessionThreadId !== null
                    ? this.#store.getTopic(workspace.id, sessionThreadId)
                    : Promise.resolve(null),
            ]);
            return toolResult({
                workspaceId: workspace.workspaceId,
                label: workspace.label,
                kind: workspace.kind,
                engine: workspace.engine,
                active: workspace.active,
                roomId: targetRoomId,
                sessionName,
                ...(sessionThreadId !== null ? { threadId: sessionThreadId } : {}),
                ...(topicRow !== null
                    ? { topicTitle: topicRow.title, topicClosed: topicRow.closed }
                    : {}),
                ...(details !== null
                    ? {
                          ...(details.roomType !== undefined ? { roomType: details.roomType } : {}),
                          ...(details.handle !== undefined ? { handle: details.handle } : {}),
                          ...(details.description !== undefined
                              ? { description: details.description }
                              : {}),
                          ...(details.linkedRoomId !== undefined
                              ? { linkedRoomId: details.linkedRoomId }
                              : {}),
                          ...(details.isForum !== undefined ? { isForum: details.isForum } : {}),
                          ...(details.slowModeDelaySec !== undefined
                              ? { slowModeDelaySec: details.slowModeDelaySec }
                              : {}),
                          ...(details.memberCount !== undefined
                              ? { memberCount: details.memberCount }
                              : {}),
                          ...(details.defaultPermissions !== undefined
                              ? { defaultPermissions: details.defaultPermissions }
                              : {}),
                          ...(details.botPermissions !== undefined
                              ? { botPermissions: details.botPermissions }
                              : {}),
                      }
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

        const effectiveRoomId = await this.#resolveTargetRoomId(ctx.ownerId, workspace, adapter);
        if (effectiveRoomId === null) {
            return toolResult(
                {
                    error: workspace.kind === "personal" ? "owner-unreachable" : "chat-inactive",
                    detail: `No active ${adapter.engine} chat target for workspace '${workspace.workspaceId}'.`,
                },
                true,
            );
        }

        const explicitThreadArg =
            typeof args.threadId === "string" && args.threadId.trim().length > 0
                ? args.threadId.trim()
                : null;
        const effectiveThreadId =
            workspace.kind === "group" ? (explicitThreadArg ?? sessionThreadId) : null;
        const effectiveSessionName =
            workspace.kind === "group" && explicitThreadArg !== null
                ? sessionNameForThread(explicitThreadArg)
                : sessionName;

        try {
            switch (name) {
                case "send_message": {
                    const text = typeof args.text === "string" ? args.text.trim() : "";
                    if (text.length === 0) {
                        return toolResult(
                            { error: "invalid-params", detail: "text must be non-empty." },
                            true,
                        );
                    }
                    const rawReply =
                        typeof args.replyToMessageId === "string"
                            ? args.replyToMessageId.trim()
                            : "";
                    const replyToMessageId =
                        rawReply.length > 0 && (adapter.isValidMessageId?.(rawReply) ?? true)
                            ? rawReply
                            : undefined;

                    let sentMessageId: string | null;
                    if (workspace.kind === "group") {
                        sentMessageId = await adapter.sendMessage(effectiveRoomId, text, {
                            format: "markdown",
                            ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                            ...(effectiveThreadId !== null ? { threadId: effectiveThreadId } : {}),
                        });
                    } else {
                        const sent = await adapter.sendDirectMessage(effectiveRoomId, text, {
                            format: "markdown",
                            ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                        });
                        sentMessageId = sent.messageId;
                    }

                    await this.#recordGroupTranscript(
                        workspace,
                        text,
                        sentMessageId,
                        replyToMessageId ?? null,
                        effectiveSessionName,
                    );
                    return toolResult({
                        ok: true,
                        ...(effectiveThreadId !== null ? { threadId: effectiveThreadId } : {}),
                        ...(sentMessageId !== null ? { messageId: sentMessageId } : {}),
                    });
                }

                case "edit_message": {
                    if (adapter.editMessage === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "editMessage is unsupported." },
                            true,
                        );
                    }
                    const messageId =
                        typeof args.messageId === "string" ? args.messageId.trim() : "";
                    const text = typeof args.text === "string" ? args.text.trim() : "";
                    if (
                        messageId.length === 0 ||
                        text.length === 0 ||
                        (adapter.isValidMessageId !== undefined && !adapter.isValidMessageId(messageId))
                    ) {
                        return toolResult(
                            { error: "invalid-params", detail: "Valid messageId and text are required." },
                            true,
                        );
                    }
                    await adapter.editMessage(effectiveRoomId, messageId, text, {
                        format: "markdown",
                    });
                    return toolResult({
                        ok: true,
                        messageId,
                    });
                }

                case "delete_message": {
                    if (adapter.deleteMessage === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "deleteMessage is unsupported." },
                            true,
                        );
                    }
                    const messageId =
                        typeof args.messageId === "string" ? args.messageId.trim() : "";
                    if (
                        messageId.length === 0 ||
                        (adapter.isValidMessageId !== undefined && !adapter.isValidMessageId(messageId))
                    ) {
                        return toolResult(
                            { error: "invalid-params", detail: "Valid messageId is required." },
                            true,
                        );
                    }
                    await adapter.deleteMessage(effectiveRoomId, messageId);
                    return toolResult({
                        ok: true,
                        messageId,
                    });
                }

                case "delete_messages": {
                    const rawIds = Array.isArray(args.messageIds) ? args.messageIds : [];
                    const messageIds = rawIds
                        .filter((item): item is string => typeof item === "string")
                        .map((item) => item.trim())
                        .filter((item) => item.length > 0);
                    if (
                        messageIds.length === 0 ||
                        messageIds.length > 100 ||
                        (adapter.isValidMessageId !== undefined &&
                            messageIds.some((id) => !adapter.isValidMessageId!(id)))
                    ) {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "1..100 valid messageIds are required.",
                            },
                            true,
                        );
                    }
                    if (adapter.deleteMessages !== undefined) {
                        await adapter.deleteMessages(effectiveRoomId, messageIds);
                    } else if (adapter.deleteMessage !== undefined) {
                        for (const id of messageIds) {
                            await adapter.deleteMessage(effectiveRoomId, id);
                        }
                    } else {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "deleteMessages is unsupported.",
                            },
                            true,
                        );
                    }
                    return toolResult({
                        ok: true,
                        deletedCount: messageIds.length,
                    });
                }

                case "copy_message": {
                    if (adapter.copyMessage === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "copyMessage is unsupported." },
                            true,
                        );
                    }
                    const messageId =
                        typeof args.messageId === "string" ? args.messageId.trim() : "";
                    const fromRoomId = await this.#authorizeSourceRoom(
                        ctx.ownerId,
                        adapter,
                        effectiveRoomId,
                        typeof args.fromRoomId === "string" ? args.fromRoomId : undefined,
                    );
                    if (fromRoomId === null) {
                        return toolResult(
                            {
                                error: "forbidden-source-room",
                                detail: "fromRoomId must belong to this workspace, its linked chat, or another active workspace of this owner.",
                            },
                            true,
                        );
                    }
                    const caption =
                        typeof args.caption === "string" ? args.caption : undefined;
                    const replyToMessageId =
                        typeof args.replyToMessageId === "string" &&
                        args.replyToMessageId.trim().length > 0
                            ? args.replyToMessageId.trim()
                            : undefined;
                    const copiedId = await adapter.copyMessage(
                        effectiveRoomId,
                        fromRoomId,
                        messageId,
                        {
                            format: "markdown",
                            ...(caption !== undefined ? { caption } : {}),
                            ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                            ...(effectiveThreadId !== null ? { threadId: effectiveThreadId } : {}),
                        },
                    );
                    if (caption !== undefined && caption.trim().length > 0) {
                        await this.#recordGroupTranscript(
                            workspace,
                            caption,
                            copiedId,
                            replyToMessageId ?? null,
                            effectiveSessionName,
                        );
                    }
                    return toolResult({
                        ok: true,
                        ...(copiedId !== null ? { messageId: copiedId } : {}),
                    });
                }

                case "forward_message": {
                    if (adapter.forwardMessage === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "forwardMessage is unsupported.",
                            },
                            true,
                        );
                    }
                    const messageId =
                        typeof args.messageId === "string" ? args.messageId.trim() : "";
                    const fromRoomId = await this.#authorizeSourceRoom(
                        ctx.ownerId,
                        adapter,
                        effectiveRoomId,
                        typeof args.fromRoomId === "string" ? args.fromRoomId : undefined,
                    );
                    if (fromRoomId === null) {
                        return toolResult(
                            {
                                error: "forbidden-source-room",
                                detail: "fromRoomId must belong to this workspace, its linked chat, or another active workspace of this owner.",
                            },
                            true,
                        );
                    }
                    const forwardedId = await adapter.forwardMessage(
                        effectiveRoomId,
                        fromRoomId,
                        messageId,
                        effectiveThreadId !== null ? { threadId: effectiveThreadId } : undefined,
                    );
                    return toolResult({
                        ok: true,
                        ...(forwardedId !== null ? { messageId: forwardedId } : {}),
                    });
                }

                case "send_media": {
                    if (adapter.sendMedia === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "sendMedia is unsupported." },
                            true,
                        );
                    }
                    const kind = args.kind;
                    if (
                        kind !== "photo" &&
                        kind !== "document" &&
                        kind !== "audio" &&
                        kind !== "video"
                    ) {
                        return toolResult(
                            { error: "invalid-params", detail: "Invalid media kind." },
                            true,
                        );
                    }
                    const rawMedia = typeof args.media === "string" ? args.media.trim() : "";
                    if (rawMedia.length === 0) {
                        return toolResult(
                            { error: "invalid-params", detail: "media is required." },
                            true,
                        );
                    }
                    let resolvedMedia: string;
                    if (rawMedia.startsWith("chat://media/")) {
                        const parsed = parseChatMediaResourceUri(rawMedia);
                        if (parsed === null || this.#store.getChatMedia === undefined) {
                            return toolResult(
                                { error: "invalid-params", detail: "Invalid chat://media URI." },
                                true,
                            );
                        }
                        const mediaRec = await this.#store.getChatMedia(
                            workspace.id,
                            parsed.messageId,
                        );
                        if (mediaRec === null) {
                            return toolResult(
                                {
                                    error: "media-not-found",
                                    detail: `No chat media indexed for message #${parsed.messageId} in this workspace.`,
                                },
                                true,
                            );
                        }
                        resolvedMedia = mediaRec.mediaRef;
                    } else if (rawMedia.includes("://")) {
                        let parsedUrl: URL;
                        try {
                            parsedUrl = new URL(rawMedia);
                        } catch {
                            return toolResult(
                                { error: "invalid-params", detail: "Invalid media URL." },
                                true,
                            );
                        }
                        if (parsedUrl.protocol !== "https:" || isLoopbackHost(parsedUrl.hostname)) {
                            return toolResult(
                                {
                                    error: "invalid-params",
                                    detail: "External media URLs must use public https:// origins.",
                                },
                                true,
                            );
                        }
                        resolvedMedia = rawMedia;
                    } else {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "media must be a public https:// URL or workspace chat://media/{messageId} URI.",
                            },
                            true,
                        );
                    }
                    const caption =
                        typeof args.caption === "string" && args.caption.trim().length > 0
                            ? args.caption.trim()
                            : undefined;
                    const replyToMessageId =
                        typeof args.replyToMessageId === "string" &&
                        args.replyToMessageId.trim().length > 0
                            ? args.replyToMessageId.trim()
                            : undefined;
                    const sentId = await adapter.sendMedia(effectiveRoomId, {
                        kind,
                        media: resolvedMedia,
                        format: "markdown",
                        ...(caption !== undefined ? { caption } : {}),
                        ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                        ...(effectiveThreadId !== null ? { threadId: effectiveThreadId } : {}),
                    });
                    await this.#recordGroupTranscript(
                        workspace,
                        caption ?? `[Sent ${kind}]`,
                        sentId,
                        replyToMessageId ?? null,
                        effectiveSessionName,
                    );
                    return toolResult({
                        ok: true,
                        kind,
                        ...(sentId !== null ? { messageId: sentId } : {}),
                    });
                }

                case "send_poll": {
                    if (adapter.sendPoll === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "sendPoll is unsupported." },
                            true,
                        );
                    }
                    const question =
                        typeof args.question === "string" ? args.question.trim() : "";
                    const options = Array.isArray(args.options)
                        ? args.options
                              .filter((o): o is string => typeof o === "string")
                              .map((o) => o.trim())
                              .filter((o) => o.length > 0)
                        : [];
                    if (question.length === 0 || options.length < 2 || options.length > 12) {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "question and 2..12 non-empty options are required.",
                            },
                            true,
                        );
                    }
                    const replyToMessageId =
                        typeof args.replyToMessageId === "string" &&
                        args.replyToMessageId.trim().length > 0
                            ? args.replyToMessageId.trim()
                            : undefined;
                    const pollSent = await adapter.sendPoll(effectiveRoomId, {
                        question,
                        options,
                        ...(typeof args.isAnonymous === "boolean"
                            ? { isAnonymous: args.isAnonymous }
                            : {}),
                        ...(typeof args.allowsMultipleAnswers === "boolean"
                            ? { allowsMultipleAnswers: args.allowsMultipleAnswers }
                            : {}),
                        ...(args.type === "regular" || args.type === "quiz"
                            ? { type: args.type }
                            : {}),
                        ...(typeof args.correctOptionId === "number"
                            ? { correctOptionId: args.correctOptionId }
                            : {}),
                        ...(typeof args.explanation === "string"
                            ? { explanation: args.explanation }
                            : {}),
                        ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                        ...(effectiveThreadId !== null ? { threadId: effectiveThreadId } : {}),
                    });
                    await this.#recordGroupTranscript(
                        workspace,
                        `[Poll] ${question} (${options.join(" | ")})`,
                        pollSent.messageId,
                        replyToMessageId ?? null,
                        effectiveSessionName,
                    );
                    return toolResult({
                        ok: true,
                        ...(pollSent.messageId !== null ? { messageId: pollSent.messageId } : {}),
                        ...(pollSent.pollId !== undefined && pollSent.pollId !== null
                            ? { pollId: pollSent.pollId }
                            : {}),
                    });
                }

                case "stop_poll": {
                    if (adapter.stopPoll === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "stopPoll is unsupported." },
                            true,
                        );
                    }
                    const messageId =
                        typeof args.messageId === "string" ? args.messageId.trim() : "";
                    const stopped = await adapter.stopPoll(effectiveRoomId, messageId);
                    return toolResult({
                        ok: true,
                        messageId,
                        ...(stopped !== null ? { poll: stopped } : {}),
                    });
                }

                case "pin_message": {
                    if (adapter.pinMessage === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "pinMessage is unsupported." },
                            true,
                        );
                    }
                    const messageId =
                        typeof args.messageId === "string" ? args.messageId.trim() : "";
                    await adapter.pinMessage(
                        effectiveRoomId,
                        messageId,
                        typeof args.disableNotification === "boolean"
                            ? { disableNotification: args.disableNotification }
                            : undefined,
                    );
                    return toolResult({
                        ok: true,
                        messageId,
                    });
                }

                case "unpin_message": {
                    if (adapter.unpinMessage === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "unpinMessage is unsupported.",
                            },
                            true,
                        );
                    }
                    const messageId =
                        typeof args.messageId === "string" && args.messageId.trim().length > 0
                            ? args.messageId.trim()
                            : undefined;
                    await adapter.unpinMessage(effectiveRoomId, messageId);
                    return toolResult({
                        ok: true,
                        ...(messageId !== undefined ? { messageId } : {}),
                    });
                }

                case "react": {
                    if (adapter.react === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: `Chat adapter '${adapter.engine}' does not support message reactions.`,
                            },
                            true,
                        );
                    }
                    const messageId =
                        typeof args.messageId === "string" ? args.messageId.trim() : "";
                    const emoji = typeof args.emoji === "string" ? args.emoji.trim() : "";
                    if (
                        messageId.length === 0 ||
                        emoji.length === 0 ||
                        (adapter.isValidMessageId !== undefined &&
                            !adapter.isValidMessageId(messageId))
                    ) {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "Valid messageId and emoji are required.",
                            },
                            true,
                        );
                    }
                    await adapter.react(effectiveRoomId, messageId, emoji);
                    return toolResult({
                        ok: true,
                        messageId,
                        emoji,
                    });
                }

                case "set_room_title": {
                    if (adapter.setRoomTitle === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "setRoomTitle is unsupported.",
                            },
                            true,
                        );
                    }
                    const title = typeof args.title === "string" ? args.title.trim() : "";
                    await adapter.setRoomTitle(effectiveRoomId, title);
                    return toolResult({
                        ok: true,
                        title,
                    });
                }

                case "set_room_description": {
                    if (adapter.setRoomDescription === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "setRoomDescription is unsupported.",
                            },
                            true,
                        );
                    }
                    const description =
                        typeof args.description === "string" ? args.description : "";
                    await adapter.setRoomDescription(effectiveRoomId, description);
                    return toolResult({
                        ok: true,
                    });
                }

                case "set_room_permissions": {
                    if (adapter.setRoomPermissions === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "setRoomPermissions is unsupported.",
                            },
                            true,
                        );
                    }
                    const perms = parseDefaultPermissionsArg(args);
                    await adapter.setRoomPermissions(effectiveRoomId, perms);
                    return toolResult({
                        ok: true,
                        permissions: perms,
                    });
                }

                case "create_topic": {
                    if (adapter.createTopic === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "createTopic is unsupported.",
                            },
                            true,
                        );
                    }
                    const topicName = typeof args.name === "string" ? args.name.trim() : "";
                    let iconColor: ChatTopicIconColor | undefined;
                    if (args.iconColor !== undefined) {
                        if (
                            typeof args.iconColor !== "string" ||
                            !TOPIC_ICON_COLOR_SET.has(args.iconColor)
                        ) {
                            return toolResult(
                                {
                                    error: "invalid-params",
                                    detail: `iconColor must be one of ${CHAT_TOPIC_ICON_COLORS.join(", ")}.`,
                                },
                                true,
                            );
                        }
                        iconColor = args.iconColor as ChatTopicIconColor;
                    }
                    const created = await adapter.createTopic(
                        effectiveRoomId,
                        topicName,
                        iconColor !== undefined ? { iconColor } : undefined,
                    );
                    await this.#store.upsertTopic(
                        workspace.id,
                        created.threadId,
                        created.name,
                        false,
                    );
                    return toolResult({
                        ok: true,
                        threadId: created.threadId,
                        sessionName: sessionNameForThread(created.threadId),
                        name: created.name,
                    });
                }

                case "edit_topic": {
                    if (adapter.editTopic === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "editTopic is unsupported." },
                            true,
                        );
                    }
                    const threadId =
                        typeof args.threadId === "string" ? args.threadId.trim() : "";
                    const nextName =
                        typeof args.name === "string" && args.name.trim().length > 0
                            ? args.name.trim()
                            : undefined;
                    if (threadId.length === 0 || nextName === undefined) {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "threadId and non-empty name are required.",
                            },
                            true,
                        );
                    }
                    await adapter.editTopic(effectiveRoomId, threadId, { name: nextName });
                    await this.#store.upsertTopic(workspace.id, threadId, nextName);
                    return toolResult({
                        ok: true,
                        threadId,
                        name: nextName,
                    });
                }

                case "close_topic": {
                    if (adapter.closeTopic === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "closeTopic is unsupported." },
                            true,
                        );
                    }
                    const threadId =
                        typeof args.threadId === "string" ? args.threadId.trim() : "";
                    await adapter.closeTopic(effectiveRoomId, threadId);
                    await this.#store.updateTopicClosed(workspace.id, threadId, true);
                    return toolResult({
                        ok: true,
                        threadId,
                        closed: true,
                    });
                }

                case "reopen_topic": {
                    if (adapter.reopenTopic === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "reopenTopic is unsupported.",
                            },
                            true,
                        );
                    }
                    const threadId =
                        typeof args.threadId === "string" ? args.threadId.trim() : "";
                    await adapter.reopenTopic(effectiveRoomId, threadId);
                    await this.#store.updateTopicClosed(workspace.id, threadId, false);
                    return toolResult({
                        ok: true,
                        threadId,
                        closed: false,
                    });
                }

                case "delete_topic": {
                    if (adapter.deleteTopic === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "deleteTopic is unsupported.",
                            },
                            true,
                        );
                    }
                    const threadId =
                        typeof args.threadId === "string" ? args.threadId.trim() : "";
                    await adapter.deleteTopic(effectiveRoomId, threadId);
                    return toolResult({
                        ok: true,
                        threadId,
                        deleted: true,
                    });
                }

                case "create_invite_link": {
                    if (adapter.createInviteLink === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "createInviteLink is unsupported.",
                            },
                            true,
                        );
                    }
                    const expireDateSec = parseIsoTimestampSec(args.expiresAt);
                    if (expireDateSec === "invalid") {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "expiresAt must be a valid ISO-8601 UTC timestamp.",
                            },
                            true,
                        );
                    }
                    const link = await adapter.createInviteLink(effectiveRoomId, {
                        ...(typeof args.name === "string" ? { name: args.name } : {}),
                        ...(expireDateSec !== undefined ? { expireDateSec } : {}),
                        ...(typeof args.memberLimit === "number"
                            ? { memberLimit: args.memberLimit }
                            : {}),
                        ...(typeof args.createsJoinRequest === "boolean"
                            ? { createsJoinRequest: args.createsJoinRequest }
                            : {}),
                    });
                    return toolResult(formatInviteLinkReceipt(link));
                }

                case "edit_invite_link": {
                    if (adapter.editInviteLink === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "editInviteLink is unsupported.",
                            },
                            true,
                        );
                    }
                    const expireDateSec = parseIsoTimestampSec(args.expiresAt);
                    if (expireDateSec === "invalid") {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "expiresAt must be a valid ISO-8601 UTC timestamp.",
                            },
                            true,
                        );
                    }
                    const inviteLink =
                        typeof args.inviteLink === "string" ? args.inviteLink.trim() : "";
                    const link = await adapter.editInviteLink(effectiveRoomId, inviteLink, {
                        ...(typeof args.name === "string" ? { name: args.name } : {}),
                        ...(expireDateSec !== undefined ? { expireDateSec } : {}),
                        ...(typeof args.memberLimit === "number"
                            ? { memberLimit: args.memberLimit }
                            : {}),
                        ...(typeof args.createsJoinRequest === "boolean"
                            ? { createsJoinRequest: args.createsJoinRequest }
                            : {}),
                    });
                    return toolResult(formatInviteLinkReceipt(link));
                }

                case "revoke_invite_link": {
                    if (adapter.revokeInviteLink === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "revokeInviteLink is unsupported.",
                            },
                            true,
                        );
                    }
                    const inviteLink =
                        typeof args.inviteLink === "string" ? args.inviteLink.trim() : "";
                    const link = await adapter.revokeInviteLink(effectiveRoomId, inviteLink);
                    return toolResult(formatInviteLinkReceipt(link));
                }

                case "get_member": {
                    if (adapter.getMember === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "getMember is unsupported." },
                            true,
                        );
                    }
                    const userId = typeof args.userId === "string" ? args.userId.trim() : "";
                    const member = await adapter.getMember(effectiveRoomId, userId);
                    if (member === null) {
                        return toolResult(
                            {
                                error: "member-not-found",
                                detail: `User '${userId}' was not found in this room.`,
                            },
                            true,
                        );
                    }
                    return toolResult({
                        ok: true,
                        member: formatMemberReceipt(member),
                    });
                }

                case "restrict_member": {
                    if (adapter.restrictMember === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "restrictMember is unsupported.",
                            },
                            true,
                        );
                    }
                    const untilDateSec = parseIsoTimestampSec(args.until);
                    if (untilDateSec === "invalid") {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "until must be a valid ISO-8601 UTC timestamp.",
                            },
                            true,
                        );
                    }
                    const userId = typeof args.userId === "string" ? args.userId.trim() : "";
                    const permissions = parseDefaultPermissionsArg(args.permissions);
                    await adapter.restrictMember(
                        effectiveRoomId,
                        userId,
                        permissions,
                        untilDateSec !== undefined ? { untilDateSec } : undefined,
                    );
                    return toolResult({
                        ok: true,
                        userId,
                        permissions,
                        ...(untilDateSec !== undefined
                            ? { until: formatIsoTimestampSec(untilDateSec) }
                            : {}),
                    });
                }

                case "ban_member": {
                    if (adapter.banMember === undefined) {
                        return toolResult(
                            { error: "unsupported-capability", detail: "banMember is unsupported." },
                            true,
                        );
                    }
                    const untilDateSec = parseIsoTimestampSec(args.until);
                    if (untilDateSec === "invalid") {
                        return toolResult(
                            {
                                error: "invalid-params",
                                detail: "until must be a valid ISO-8601 UTC timestamp.",
                            },
                            true,
                        );
                    }
                    const userId = typeof args.userId === "string" ? args.userId.trim() : "";
                    await adapter.banMember(effectiveRoomId, userId, {
                        ...(untilDateSec !== undefined ? { untilDateSec } : {}),
                        ...(typeof args.revokeMessages === "boolean"
                            ? { revokeMessages: args.revokeMessages }
                            : {}),
                    });
                    return toolResult({
                        ok: true,
                        userId,
                        ...(untilDateSec !== undefined
                            ? { until: formatIsoTimestampSec(untilDateSec) }
                            : {}),
                    });
                }

                case "unban_member": {
                    if (adapter.unbanMember === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "unbanMember is unsupported.",
                            },
                            true,
                        );
                    }
                    const userId = typeof args.userId === "string" ? args.userId.trim() : "";
                    await adapter.unbanMember(
                        effectiveRoomId,
                        userId,
                        typeof args.onlyIfBanned === "boolean"
                            ? { onlyIfBanned: args.onlyIfBanned }
                            : undefined,
                    );
                    return toolResult({
                        ok: true,
                        userId,
                    });
                }

                case "approve_join_request": {
                    if (adapter.approveJoinRequest === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "approveJoinRequest is unsupported.",
                            },
                            true,
                        );
                    }
                    const userId = typeof args.userId === "string" ? args.userId.trim() : "";
                    await adapter.approveJoinRequest(effectiveRoomId, userId);
                    return toolResult({
                        ok: true,
                        userId,
                        decision: "approved",
                    });
                }

                case "decline_join_request": {
                    if (adapter.declineJoinRequest === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "declineJoinRequest is unsupported.",
                            },
                            true,
                        );
                    }
                    const userId = typeof args.userId === "string" ? args.userId.trim() : "";
                    await adapter.declineJoinRequest(effectiveRoomId, userId);
                    return toolResult({
                        ok: true,
                        userId,
                        decision: "declined",
                    });
                }

                case "promote_member": {
                    if (adapter.promoteMember === undefined) {
                        return toolResult(
                            {
                                error: "unsupported-capability",
                                detail: "promoteMember is unsupported.",
                            },
                            true,
                        );
                    }
                    const userId = typeof args.userId === "string" ? args.userId.trim() : "";
                    await adapter.promoteMember(effectiveRoomId, userId, {
                        ...(typeof args.isAnonymous === "boolean"
                            ? { isAnonymous: args.isAnonymous }
                            : {}),
                        ...(typeof args.canManageChat === "boolean"
                            ? { canManageChat: args.canManageChat }
                            : {}),
                        ...(typeof args.canDeleteMessages === "boolean"
                            ? { canDeleteMessages: args.canDeleteMessages }
                            : {}),
                        ...(typeof args.canManageVideoChats === "boolean"
                            ? { canManageVideoChats: args.canManageVideoChats }
                            : {}),
                        ...(typeof args.canRestrictMembers === "boolean"
                            ? { canRestrictMembers: args.canRestrictMembers }
                            : {}),
                        ...(typeof args.canPromoteMembers === "boolean"
                            ? { canPromoteMembers: args.canPromoteMembers }
                            : {}),
                        ...(typeof args.canChangeInfo === "boolean"
                            ? { canChangeInfo: args.canChangeInfo }
                            : {}),
                        ...(typeof args.canInviteUsers === "boolean"
                            ? { canInviteUsers: args.canInviteUsers }
                            : {}),
                        ...(typeof args.canPostMessages === "boolean"
                            ? { canPostMessages: args.canPostMessages }
                            : {}),
                        ...(typeof args.canEditMessages === "boolean"
                            ? { canEditMessages: args.canEditMessages }
                            : {}),
                        ...(typeof args.canPinMessages === "boolean"
                            ? { canPinMessages: args.canPinMessages }
                            : {}),
                        ...(typeof args.canManageTopics === "boolean"
                            ? { canManageTopics: args.canManageTopics }
                            : {}),
                        ...(typeof args.customTitle === "string"
                            ? { customTitle: args.customTitle }
                            : {}),
                    });
                    return toolResult({
                        ok: true,
                        userId,
                    });
                }
            }
        } catch (error) {
            return toolResult(
                {
                    error: "chat-api-error",
                    tool: name,
                    detail: error instanceof Error ? error.message : String(error),
                },
                true,
            );
        }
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
