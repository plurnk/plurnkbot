// {§plurnkbot-chat-bridge} {§plurnkbot-backend-seam}
// Engine-neutral chat adapter contract separating Plurnk bridge mechanics from
// any specific messaging platform (Telegram, Discord, Slack, Matrix, Signal, etc.).

export type ChatEngine = string;
export type ChatMemberRole = "admin" | "member";

export type ChatMediaKind =
    | "photo"
    | "voice"
    | "audio"
    | "image"
    | "pdf"
    | "document"
    | "sticker";

export const DEFAULT_MAX_MEDIA_BYTES = 10 * 1024 * 1024;

const SUPPORTED_MEDIA_EXACT_TYPES = new Set([
    "application/pdf",
    "application/json",
    "application/jsonl",
    "application/x-ndjson",
    "application/xml",
    "application/yaml",
    "application/x-yaml",
    "application/toml",
    "application/javascript",
    "application/typescript",
    "application/sql",
    "application/csv",
    "application/xhtml+xml",
    "application/markdown",
]);

const TEXT_MEDIA_EXACT_TYPES = new Set([
    "application/json",
    "application/jsonl",
    "application/x-ndjson",
    "application/xml",
    "application/yaml",
    "application/x-yaml",
    "application/toml",
    "application/javascript",
    "application/typescript",
    "application/sql",
    "application/csv",
    "application/xhtml+xml",
    "application/markdown",
]);

export function isSupportedMediaMimeType(mimeType: string): boolean {
    const clean = mimeType.split(";")[0]?.trim().toLowerCase() ?? "";
    if (clean.length === 0) return false;
    if (clean.startsWith("image/") || clean.startsWith("audio/") || clean.startsWith("text/")) {
        return true;
    }
    return SUPPORTED_MEDIA_EXACT_TYPES.has(clean);
}

export function isTextMediaMimeType(mimeType: string): boolean {
    const clean = mimeType.split(";")[0]?.trim().toLowerCase() ?? "";
    if (clean.startsWith("text/")) return true;
    return TEXT_MEDIA_EXACT_TYPES.has(clean);
}

export interface ChatParticipant {
    readonly engine: ChatEngine;
    readonly userId: string;
    readonly username: string | null;
    readonly displayName: string;
    readonly isBot: boolean;
}

export interface ChatRoomProfile {
    readonly engine: ChatEngine;
    readonly roomId: string;
    readonly title: string;
    readonly handle?: string | null;
    readonly isPublic?: boolean;
}

export interface ChatMediaItem {
    readonly kind: ChatMediaKind;
    readonly mediaRef: string;
    readonly mimeType: string;
    readonly fileName: string;
    readonly sizeBytes?: number;
    readonly durationSec?: number;
    readonly width?: number;
    readonly height?: number;
}

export interface ChatDownloadedMedia {
    readonly bytes: Uint8Array;
    readonly pathHint?: string;
    readonly sizeBytes: number;
}

export interface ChatDownloadOptions {
    readonly maxBytes?: number;
    readonly signal?: AbortSignal;
}

export type ChatButton =
    | { readonly text: string; readonly callbackData: string }
    | { readonly text: string; readonly url: string };

export type ChatButtonGrid = readonly (readonly ChatButton[])[];

export interface ChatCommand {
    readonly command: string;
    readonly description: string;
}

export type ChatCommandScope = "default" | "private" | "group";

export interface ChatCapabilities {
    readonly reactions: boolean;
    readonly typing: boolean;
    readonly inlineButtons: boolean;
    readonly editMessage: boolean;
    readonly threads: boolean;
    readonly mediaDownload: boolean;
    readonly maxMediaBytes: number;
    readonly inlineMode?: boolean;
}

export type ChatInlineChatType = "sender" | "private" | "group" | "supergroup" | "channel";

export interface ChatInlineArticleResult {
    readonly id: string;
    readonly title: string;
    readonly description?: string;
    readonly messageText: string;
    readonly format?: "plain" | "markdown";
    readonly buttons?: ChatButtonGrid;
}

export interface ChatInlineAnswerButton {
    readonly text: string;
    readonly startParameter: string;
}

export interface ChatInlineAnswerOptions {
    readonly cacheTimeSec?: number;
    readonly isPersonal?: boolean;
    readonly button?: ChatInlineAnswerButton;
}

export interface ChatInlineFitResult {
    readonly text: string;
    readonly truncated: boolean;
}

export interface ChatSendOptions {
    readonly replyToMessageId?: string;
    readonly threadId?: string;
    readonly format?: "plain" | "markdown";
    readonly buttons?: ChatButtonGrid;
}

export interface ChatEditOptions {
    readonly format?: "plain" | "markdown";
    readonly buttons?: ChatButtonGrid;
}

export interface ChatSentMessage {
    readonly roomId: string;
    readonly messageId: string | null;
}

export interface ChatInteractionAnswerOptions {
    readonly text?: string;
    readonly showAlert?: boolean;
}

export interface ChatJoinDisclosureContext {
    readonly botHandle: string;
    readonly workspaceId: string;
    readonly botRole?: ChatMemberRole;
    readonly groupWake: "all" | "owners";
    readonly discoverRemoteWorkspaces: boolean;
    readonly webHomeUrl: string | null;
}

export type ChatInboundEvent =
    | {
          readonly kind: "bot_room_joined";
          readonly room: ChatRoomProfile;
          readonly actor: ChatParticipant | null;
          readonly botRole?: ChatMemberRole;
          readonly previousBotRole?: ChatMemberRole | null;
      }
    | {
          readonly kind: "bot_room_left";
          readonly engine: ChatEngine;
          readonly roomId: string;
      }
    | {
          readonly kind: "member_updated";
          readonly room: ChatRoomProfile;
          readonly member: ChatParticipant;
          readonly role: ChatMemberRole | null;
      }
    | {
          readonly kind: "room_migrated";
          readonly engine: ChatEngine;
          readonly oldRoomId: string;
          readonly newRoomId: string;
      }
    | {
          readonly kind: "topic_updated";
          readonly room: ChatRoomProfile;
          readonly threadId: string;
          readonly title?: string;
          readonly closed?: boolean;
      }
    | {
          readonly kind: "room_message";
          readonly room: ChatRoomProfile;
          readonly sender: ChatParticipant;
          readonly messageId: string;
          readonly threadId: string | null;
          readonly topicTitle: string | null;
          readonly replyToMessageId: string | null;
          readonly replyToSender?: ChatParticipant | null;
          readonly dateSec: number;
          readonly rawText: string;
          readonly isMention: boolean;
          readonly isReplyToBot: boolean;
          readonly isCommand: boolean;
          readonly promptText: string;
          readonly media?: readonly ChatMediaItem[];
          readonly replyToMedia?: readonly ChatMediaItem[];
      }
    | {
          readonly kind: "direct_message";
          readonly engine: ChatEngine;
          readonly roomId: string;
          readonly sender: ChatParticipant;
          readonly messageId: string;
          readonly replyToMessageId?: string | null;
          readonly replyToSender?: ChatParticipant | null;
          readonly dateSec: number;
          readonly text: string;
          readonly media?: readonly ChatMediaItem[];
          readonly replyToMedia?: readonly ChatMediaItem[];
      }
    | {
          readonly kind: "interaction";
          readonly engine: ChatEngine;
          readonly interactionId: string;
          readonly actor: ChatParticipant;
          readonly roomId: string | null;
          readonly isDirectMessage?: boolean;
          readonly roomHandle?: string | null;
          readonly isPublicRoom?: boolean;
          readonly messageId: string | null;
          readonly inlineMessageId?: string | null;
          readonly threadId: string | null;
          readonly data: string;
      }
    | {
          readonly kind: "inline_query";
          readonly engine: ChatEngine;
          readonly queryId: string;
          readonly sender: ChatParticipant;
          readonly query: string;
          readonly offset: string;
          readonly chatType?: ChatInlineChatType | null;
      }
    | {
          readonly kind: "inline_chosen";
          readonly engine: ChatEngine;
          readonly resultId: string;
          readonly sender: ChatParticipant;
          readonly query: string;
          readonly inlineMessageId: string | null;
      };

export interface ChatAdapter {
    readonly engine: ChatEngine;
    readonly botHandle: string;
    readonly capabilities: ChatCapabilities;

    getMemberRole(roomId: string, userId: string): Promise<ChatMemberRole | null>;
    listRoomAdmins(roomId: string): Promise<readonly ChatParticipant[]>;
    sendMessage(roomId: string, text: string, options?: ChatSendOptions): Promise<string | null>;
    sendDirectMessage(
        userId: string,
        text: string,
        options?: ChatSendOptions,
    ): Promise<ChatSentMessage>;
    editMessage?(
        roomId: string,
        messageId: string,
        text: string,
        options?: ChatEditOptions,
    ): Promise<void>;
    answerInteraction?(
        interactionId: string,
        options?: ChatInteractionAnswerOptions,
    ): Promise<void>;
    answerInlineQuery?(
        queryId: string,
        results: readonly ChatInlineArticleResult[],
        options?: ChatInlineAnswerOptions,
    ): Promise<void>;
    editInlineMessage?(
        inlineMessageId: string,
        text: string,
        options?: ChatEditOptions,
    ): Promise<void>;
    fitInlineMessage?(text: string, format?: "plain" | "markdown"): ChatInlineFitResult;
    sendTyping?(roomId: string, options?: { readonly threadId?: string }): Promise<void>;
    react?(roomId: string, messageId: string, emoji: string): Promise<void>;
    downloadMedia?(mediaRef: string, options?: ChatDownloadOptions): Promise<ChatDownloadedMedia>;
    registerCommands?(commands: readonly ChatCommand[], scope?: ChatCommandScope): Promise<void>;
    isValidMessageId?(messageId: string): boolean;
    formatJoinDisclosure?(context: ChatJoinDisclosureContext): string;
    formatBotRoleChangeNotice?(
        botHandle: string,
        previousRole: ChatMemberRole,
        newRole: ChatMemberRole,
    ): string | null;
}
