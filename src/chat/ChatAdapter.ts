// {§plurnkbot-chat-bridge} {§plurnkbot-backend-seam}
// Engine-neutral chat adapter contract separating Plurnk bridge mechanics from
// any specific messaging platform (Telegram, Discord, Slack, Matrix, Signal, etc.).

import {
    isBinaryMimetype,
    mimetypeForExtension,
    stripMimetypeParameters,
} from "@plurnk/plurnk-contracts";

export type ChatEngine = string;
export type ChatMemberRole = "admin" | "member";
export type ChatRoomType = "group" | "supergroup" | "channel";

export const CHAT_TOPIC_ICON_COLORS = Object.freeze([
    "blue",
    "yellow",
    "violet",
    "green",
    "rose",
    "red",
] as const);

export type ChatTopicIconColor = (typeof CHAT_TOPIC_ICON_COLORS)[number];

export type ChatMediaKind =
    | "photo"
    | "voice"
    | "audio"
    | "image"
    | "pdf"
    | "document"
    | "sticker";

export const DEFAULT_MAX_MEDIA_BYTES = 10 * 1024 * 1024;

export function isSupportedMediaMimeType(mimeType: string): boolean {
    const clean = stripMimetypeParameters(mimeType);
    if (clean.length === 0) return false;
    if (
        clean.startsWith("image/") ||
        clean.startsWith("audio/") ||
        clean === "application/pdf"
    ) {
        return true;
    }
    return !isBinaryMimetype(clean);
}

export function isTextMediaMimeType(mimeType: string): boolean {
    const clean = stripMimetypeParameters(mimeType);
    return clean.length > 0 && !isBinaryMimetype(clean);
}

export function classifyOutboundMediaKind(
    mimeType?: string,
    fileName?: string,
    sizeBytes?: number,
): "photo" | "document" | "audio" | "video" {
    let clean = typeof mimeType === "string" ? stripMimetypeParameters(mimeType) : "";
    if (
        (clean.length === 0 || clean === "application/octet-stream") &&
        typeof fileName === "string"
    ) {
        const dotIdx = fileName.lastIndexOf(".");
        if (dotIdx >= 0) {
            clean = mimetypeForExtension(fileName.slice(dotIdx)) ?? clean;
        }
    }
    if (
        (clean === "image/jpeg" || clean === "image/png" || clean === "image/webp") &&
        (sizeBytes === undefined || sizeBytes <= DEFAULT_MAX_MEDIA_BYTES)
    ) {
        return "photo";
    }
    if (clean.startsWith("audio/")) {
        return "audio";
    }
    if (clean.startsWith("video/")) {
        return "video";
    }
    return "document";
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
    readonly roomType?: ChatRoomType;
    readonly handle?: string | null;
    readonly isPublic?: boolean;
}

export interface ChatBotPermissions {
    readonly isAdmin: boolean;
    readonly canManageChat?: boolean;
    readonly canDeleteMessages?: boolean;
    readonly canManageVideoChats?: boolean;
    readonly canRestrictMembers?: boolean;
    readonly canPromoteMembers?: boolean;
    readonly canChangeInfo?: boolean;
    readonly canInviteUsers?: boolean;
    readonly canPostMessages?: boolean;
    readonly canEditMessages?: boolean;
    readonly canPinMessages?: boolean;
    readonly canManageTopics?: boolean;
}

export interface ChatDefaultPermissions {
    readonly canSendMessages?: boolean;
    readonly canSendAudios?: boolean;
    readonly canSendDocuments?: boolean;
    readonly canSendPhotos?: boolean;
    readonly canSendVideos?: boolean;
    readonly canSendVideoNotes?: boolean;
    readonly canSendVoiceNotes?: boolean;
    readonly canSendPolls?: boolean;
    readonly canSendOtherMessages?: boolean;
    readonly canAddWebPagePreviews?: boolean;
    readonly canChangeInfo?: boolean;
    readonly canInviteUsers?: boolean;
    readonly canPinMessages?: boolean;
    readonly canManageTopics?: boolean;
}

export interface ChatRoomDetails {
    readonly roomType?: ChatRoomType;
    readonly title?: string;
    readonly handle?: string | null;
    readonly description?: string | null;
    readonly linkedRoomId?: string | null;
    readonly isForum?: boolean;
    readonly slowModeDelaySec?: number | null;
    readonly memberCount?: number | null;
    readonly defaultPermissions?: ChatDefaultPermissions | null;
    readonly botPermissions?: ChatBotPermissions | null;
}

export type ChatMemberStatus =
    | "creator"
    | "administrator"
    | "member"
    | "restricted"
    | "left"
    | "kicked";

export interface ChatMemberDetails {
    readonly user: ChatParticipant;
    readonly status: ChatMemberStatus;
    readonly customTitle?: string | null;
    readonly isAnonymous?: boolean;
    readonly untilDateSec?: number | null;
    readonly adminRights?: Omit<ChatBotPermissions, "isAdmin"> | null;
    readonly memberPermissions?: ChatDefaultPermissions | null;
}

export interface ChatInviteLink {
    readonly inviteLink: string;
    readonly name?: string | null;
    readonly expireDateSec?: number | null;
    readonly memberLimit?: number | null;
    readonly createsJoinRequest?: boolean;
    readonly pendingJoinRequestCount?: number | null;
    readonly isPrimary?: boolean;
    readonly isRevoked?: boolean;
}

export interface ChatPollResult {
    readonly messageId: string | null;
    readonly pollId?: string | null;
}

export interface ChatStoppedPoll {
    readonly question: string;
    readonly totalVoterCount: number;
    readonly isClosed: boolean;
    readonly options: readonly { readonly text: string; readonly voterCount: number }[];
}

export interface ChatMediaUpload {
    readonly bytes: Uint8Array;
    readonly fileName: string;
    readonly mimeType?: string;
}

export interface ChatSendMediaOptions {
    readonly kind: "photo" | "document" | "audio" | "video";
    readonly media: string | ChatMediaUpload;
    readonly caption?: string;
    readonly format?: "plain" | "markdown";
    readonly threadId?: string;
    readonly replyToMessageId?: string;
}

export interface ChatSendPollOptions {
    readonly question: string;
    readonly options: readonly string[];
    readonly isAnonymous?: boolean;
    readonly allowsMultipleAnswers?: boolean;
    readonly type?: "regular" | "quiz";
    readonly correctOptionId?: number;
    readonly explanation?: string;
    readonly threadId?: string;
    readonly replyToMessageId?: string;
}

export interface ChatCopyMessageOptions {
    readonly threadId?: string;
    readonly replyToMessageId?: string;
    readonly caption?: string;
    readonly format?: "plain" | "markdown";
}

export interface ChatInviteLinkOptions {
    readonly name?: string;
    readonly expireDateSec?: number;
    readonly memberLimit?: number;
    readonly createsJoinRequest?: boolean;
}

export interface ChatPromoteMemberOptions {
    readonly isAnonymous?: boolean;
    readonly canManageChat?: boolean;
    readonly canDeleteMessages?: boolean;
    readonly canManageVideoChats?: boolean;
    readonly canRestrictMembers?: boolean;
    readonly canPromoteMembers?: boolean;
    readonly canChangeInfo?: boolean;
    readonly canInviteUsers?: boolean;
    readonly canPostMessages?: boolean;
    readonly canEditMessages?: boolean;
    readonly canPinMessages?: boolean;
    readonly canManageTopics?: boolean;
    readonly customTitle?: string;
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
    readonly miniAppMenuButton?: boolean;
}

export interface ChatMiniAppMenuButton {
    readonly text: string;
    readonly url: string;
}

export interface ChatSetMiniAppMenuButtonOptions {
    /**
     * Optional private-chat (DM) user/chat identifier to scope registration.
     * When omitted, configures the bot-wide default private-chat menu button.
     * Group/supergroup/channel room IDs are never valid targets.
     */
    readonly userId?: string;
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
    readonly urgent?: boolean;
}

export interface ChatReactOptions {
    readonly cosmetic?: boolean;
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
          readonly botPermissions?: ChatBotPermissions;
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
          readonly replyToText?: string | null;
          readonly dateSec: number;
          readonly rawText: string;
          readonly isMention: boolean;
          readonly isReplyToBot: boolean;
          readonly isCommand: boolean;
          readonly promptText: string;
          readonly media?: readonly ChatMediaItem[];
          readonly replyToMedia?: readonly ChatMediaItem[];
          readonly edited?: boolean;
          readonly isAutomaticForward?: boolean;
      }
    | {
          readonly kind: "join_request";
          readonly room: ChatRoomProfile;
          readonly applicant: ChatParticipant;
          readonly dateSec: number;
          readonly bio?: string | null;
          readonly inviteLinkName?: string | null;
      }
    | {
          readonly kind: "direct_message";
          readonly engine: ChatEngine;
          readonly roomId: string;
          readonly sender: ChatParticipant;
          readonly messageId: string;
          readonly replyToMessageId?: string | null;
          readonly replyToSender?: ChatParticipant | null;
          readonly replyToText?: string | null;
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
    react?(
        roomId: string,
        messageId: string,
        emoji: string,
        options?: ChatReactOptions,
    ): Promise<void>;
    deleteMessage?(roomId: string, messageId: string): Promise<void>;
    deleteMessages?(roomId: string, messageIds: readonly string[]): Promise<void>;
    copyMessage?(
        toRoomId: string,
        fromRoomId: string,
        messageId: string,
        options?: ChatCopyMessageOptions,
    ): Promise<string | null>;
    forwardMessage?(
        toRoomId: string,
        fromRoomId: string,
        messageId: string,
        options?: { readonly threadId?: string },
    ): Promise<string | null>;
    sendMedia?(roomId: string, options: ChatSendMediaOptions): Promise<string | null>;
    sendPoll?(roomId: string, options: ChatSendPollOptions): Promise<ChatPollResult>;
    stopPoll?(roomId: string, messageId: string): Promise<ChatStoppedPoll | null>;
    pinMessage?(
        roomId: string,
        messageId: string,
        options?: { readonly disableNotification?: boolean },
    ): Promise<void>;
    unpinMessage?(roomId: string, messageId?: string): Promise<void>;
    getRoomDetails?(roomId: string): Promise<ChatRoomDetails | null>;
    invalidateRoomCache?(roomId: string): void;
    supportsToolAction?(action: string): boolean;
    setRoomTitle?(roomId: string, title: string): Promise<void>;
    setRoomDescription?(roomId: string, description: string): Promise<void>;
    setRoomPermissions?(roomId: string, permissions: ChatDefaultPermissions): Promise<void>;
    createTopic?(
        roomId: string,
        name: string,
        options?: { readonly iconColor?: ChatTopicIconColor | number; readonly iconCustomEmojiId?: string },
    ): Promise<{ readonly threadId: string; readonly name: string }>;
    editTopic?(
        roomId: string,
        threadId: string,
        options: { readonly name?: string; readonly iconCustomEmojiId?: string },
    ): Promise<void>;
    closeTopic?(roomId: string, threadId: string): Promise<void>;
    reopenTopic?(roomId: string, threadId: string): Promise<void>;
    deleteTopic?(roomId: string, threadId: string): Promise<void>;
    createInviteLink?(roomId: string, options?: ChatInviteLinkOptions): Promise<ChatInviteLink>;
    editInviteLink?(
        roomId: string,
        inviteLink: string,
        options?: ChatInviteLinkOptions,
    ): Promise<ChatInviteLink>;
    revokeInviteLink?(roomId: string, inviteLink: string): Promise<ChatInviteLink>;
    getMember?(roomId: string, userId: string): Promise<ChatMemberDetails | null>;
    restrictMember?(
        roomId: string,
        userId: string,
        permissions: ChatDefaultPermissions,
        options?: { readonly untilDateSec?: number },
    ): Promise<void>;
    banMember?(
        roomId: string,
        userId: string,
        options?: { readonly untilDateSec?: number; readonly revokeMessages?: boolean },
    ): Promise<void>;
    unbanMember?(
        roomId: string,
        userId: string,
        options?: { readonly onlyIfBanned?: boolean },
    ): Promise<void>;
    approveJoinRequest?(roomId: string, userId: string): Promise<void>;
    declineJoinRequest?(roomId: string, userId: string): Promise<void>;
    promoteMember?(
        roomId: string,
        userId: string,
        options: ChatPromoteMemberOptions,
    ): Promise<void>;
    downloadMedia?(mediaRef: string, options?: ChatDownloadOptions): Promise<ChatDownloadedMedia>;
    registerCommands?(commands: readonly ChatCommand[], scope?: ChatCommandScope): Promise<void>;
    setMiniAppMenuButton?(
        button: ChatMiniAppMenuButton | null,
        options?: ChatSetMiniAppMenuButtonOptions,
    ): Promise<void>;
    isValidMessageId?(messageId: string): boolean;
    close?(): Promise<void> | void;
    formatJoinDisclosure?(context: ChatJoinDisclosureContext): string;
    formatBotRoleChangeNotice?(
        botHandle: string,
        previousRole: ChatMemberRole,
        newRole: ChatMemberRole,
    ): string | null;
}
