// {§plurnkbot-chat-bridge} {§plurnkbot-model-perspective}
// Telegram implementation of the engine-neutral ChatAdapter contract.
// Encapsulates Telegram Bot API wire mapping, 64-byte callback_data compaction,
// Privacy Mode join/role disclosures, and HKDF-verified webhook ingress.
import { randomBytes } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import type {
    ChatAdapter,
    ChatBotPermissions,
    ChatButtonGrid,
    ChatCapabilities,
    ChatCommand,
    ChatCommandScope,
    ChatCopyMessageOptions,
    ChatDefaultPermissions,
    ChatDownloadedMedia,
    ChatDownloadOptions,
    ChatEditOptions,
    ChatInboundEvent,
    ChatInlineAnswerOptions,
    ChatInlineArticleResult,
    ChatInlineFitResult,
    ChatInteractionAnswerOptions,
    ChatInviteLink,
    ChatInviteLinkOptions,
    ChatJoinDisclosureContext,
    ChatMediaItem,
    ChatMemberDetails,
    ChatMemberRole,
    ChatMiniAppMenuButton,
    ChatParticipant,
    ChatPollResult,
    ChatPromoteMemberOptions,
    ChatReactOptions,
    ChatRoomDetails,
    ChatRoomProfile,
    ChatSendMediaOptions,
    ChatSendOptions,
    ChatSendPollOptions,
    ChatSentMessage,
    ChatSetMiniAppMenuButtonOptions,
    ChatStoppedPoll,
    ChatTopicIconColor,
} from "../../chat/ChatAdapter.ts";
import type ChatBridge from "../../chat/ChatBridge.ts";
import type { IngestEventsResult } from "../../chat/ChatBridge.ts";
import HttpError from "../../HttpError.ts";
import {
    extractTelegramUpdateId,
    TELEGRAM_MAX_FILE_DOWNLOAD_BYTES,
    TELEGRAM_MAX_MESSAGE_LENGTH,
    type TelegramCommandScope,
    type TelegramGroupProfile,
    type TelegramInboundEvent,
    type TelegramInlineKeyboard,
    type TelegramInlineQueryResultArticle,
    type TelegramMediaItem,
    type TelegramParticipant,
    type TelegramTransport,
} from "./TelegramClient.ts";
import { fitMarkdownForTelegramHtml } from "./TelegramFormatting.ts";

export const TELEGRAM_ENGINE = "telegram" as const;
const MAX_CALLBACK_DATA_BYTES = 64;
const MAX_CALLBACK_TOKENS = 512;
const MAX_WEBHOOK_BODY_BYTES = 256 * 1024;
const NUMERIC_ID_PATTERN = /^[0-9]+$/u;
const ROOM_DETAILS_CACHE_TTL_MS = 30_000;
const MAX_ROOM_CACHE_ENTRIES = 256;

export interface TelegramAdapterOptions {
    readonly telegram: TelegramTransport;
    readonly botHandle: string;
    readonly canReadAllGroupMessages?: boolean;
}

function toChatParticipant(participant: TelegramParticipant): ChatParticipant {
    return {
        engine: TELEGRAM_ENGINE,
        userId: participant.tgid,
        username: participant.username,
        displayName: participant.displayName,
        isBot: participant.isBot,
    };
}

function toChatRoom(group: TelegramGroupProfile): ChatRoomProfile {
    const cleanHandle =
        typeof group.username === "string" && group.username.trim().length > 0
            ? group.username.trim().replace(/^@+/u, "")
            : null;
    return {
        engine: TELEGRAM_ENGINE,
        roomId: group.chatId,
        title: group.title,
        ...(group.roomType !== undefined ? { roomType: group.roomType } : {}),
        handle: cleanHandle,
        isPublic: cleanHandle !== null,
    };
}

function toChatMedia(items: readonly TelegramMediaItem[] | undefined): readonly ChatMediaItem[] | undefined {
    if (items === undefined || items.length === 0) return undefined;
    return items.map((item) => ({
        kind: item.kind,
        mediaRef: item.fileId,
        mimeType: item.mimeType,
        fileName: item.fileName,
        ...(item.sizeBytes !== undefined ? { sizeBytes: item.sizeBytes } : {}),
        ...(item.durationSec !== undefined ? { durationSec: item.durationSec } : {}),
        ...(item.width !== undefined ? { width: item.width } : {}),
        ...(item.height !== undefined ? { height: item.height } : {}),
    }));
}

function parseTelegramThreadId(threadId: string | undefined): number | undefined {
    if (threadId === undefined) return undefined;
    const parsed = Number(threadId);
    return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : undefined;
}

function toTelegramCommandScope(scope: ChatCommandScope | undefined): TelegramCommandScope {
    if (scope === "private") return { type: "all_private_chats" };
    if (scope === "group") return { type: "all_group_chats" };
    return { type: "default" };
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
    const chunks: Buffer[] = [];
    let total = 0;
    for await (const chunk of req) {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array | string);
        total += buf.byteLength;
        if (total > MAX_WEBHOOK_BODY_BYTES) {
            throw new HttpError(
                413,
                "payload-too-large",
                "Payload Too Large",
                "Telegram webhook payload exceeds size limit.",
            );
        }
        chunks.push(buf);
    }
    const raw = Buffer.concat(chunks).toString("utf8");
    try {
        return JSON.parse(raw) as unknown;
    } catch (cause) {
        throw new HttpError(
            400,
            "invalid-json",
            "Bad Request",
            "Telegram webhook body must be valid JSON.",
            { cause },
        );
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

const TELEGRAM_TOPIC_ICON_RGB: Readonly<Record<ChatTopicIconColor, number>> = Object.freeze({
    blue: 7322096,
    yellow: 16766590,
    violet: 13338331,
    green: 9367192,
    rose: 16749490,
    red: 16478047,
});

function resolveTelegramTopicIconColor(
    iconColor: ChatTopicIconColor | number | undefined,
): number | undefined {
    if (iconColor === undefined) return undefined;
    if (typeof iconColor === "number") return iconColor;
    return TELEGRAM_TOPIC_ICON_RGB[iconColor];
}

export default class TelegramAdapter implements ChatAdapter {
    readonly engine = TELEGRAM_ENGINE;
    readonly botHandle: string;
    readonly capabilities: ChatCapabilities = Object.freeze({
        reactions: true,
        typing: true,
        inlineButtons: true,
        editMessage: true,
        threads: true,
        mediaDownload: true,
        maxMediaBytes: TELEGRAM_MAX_FILE_DOWNLOAD_BYTES,
        inlineMode: true,
        miniAppMenuButton: true,
    });

    readonly #telegram: TelegramTransport;
    readonly #callbackTokens = new Map<string, string>();
    readonly #roomDetailsCache = new Map<
        string,
        { readonly details: ChatRoomDetails; readonly fetchedAtMs: number }
    >();
    readonly #botPermissionsHints = new Map<string, ChatBotPermissions>();
    #canReadAllGroupMessages: boolean;

    constructor(options: TelegramAdapterOptions) {
        this.#telegram = options.telegram;
        this.botHandle = options.botHandle.trim().replace(/^@+/u, "");
        this.#canReadAllGroupMessages = options.canReadAllGroupMessages ?? true;
    }

    get transport(): TelegramTransport {
        return this.#telegram;
    }

    setCanReadAllGroupMessages(canReadAll: boolean): void {
        this.#canReadAllGroupMessages = canReadAll;
    }

    async close(): Promise<void> {
        await this.#telegram.close?.();
    }

    isValidMessageId(messageId: string): boolean {
        return NUMERIC_ID_PATTERN.test(messageId);
    }

    async getMemberRole(roomId: string, userId: string): Promise<ChatMemberRole | null> {
        return await this.#telegram.getChatMember(roomId, userId);
    }

    async listRoomAdmins(roomId: string): Promise<readonly ChatParticipant[]> {
        const admins = await this.#telegram.listChatAdministrators(roomId);
        return admins.map(toChatParticipant);
    }

    async sendMessage(
        roomId: string,
        text: string,
        options: ChatSendOptions = {},
    ): Promise<string | null> {
        const threadId = parseTelegramThreadId(options.threadId);
        const inlineKeyboard =
            options.buttons !== undefined ? this.#toInlineKeyboard(options.buttons) : undefined;
        return await this.#telegram.sendMessage(roomId, text, {
            ...(options.format !== undefined ? { format: options.format } : {}),
            ...(options.replyToMessageId !== undefined
                ? { replyToMessageId: options.replyToMessageId }
                : {}),
            ...(threadId !== undefined ? { threadId } : {}),
            ...(inlineKeyboard !== undefined ? { inlineKeyboard } : {}),
            ...(options.urgent === true ? { priority: "p0" } : {}),
        });
    }

    async sendDirectMessage(
        userId: string,
        text: string,
        options: ChatSendOptions = {},
    ): Promise<ChatSentMessage> {
        const messageId = await this.sendMessage(userId, text, options);
        return { roomId: userId, messageId };
    }

    async editMessage(
        roomId: string,
        messageId: string,
        text: string,
        options: ChatEditOptions = {},
    ): Promise<void> {
        if (this.#telegram.editMessageText === undefined) return;
        const inlineKeyboard =
            options.buttons !== undefined ? this.#toInlineKeyboard(options.buttons) : undefined;
        await this.#telegram.editMessageText(roomId, messageId, text, {
            ...(options.format !== undefined ? { format: options.format } : {}),
            ...(inlineKeyboard !== undefined ? { inlineKeyboard } : {}),
        });
    }

    async answerInteraction(
        interactionId: string,
        options?: ChatInteractionAnswerOptions,
    ): Promise<void> {
        await this.#telegram.answerCallbackQuery?.(interactionId, options);
    }

    async answerInlineQuery(
        queryId: string,
        results: readonly ChatInlineArticleResult[],
        options?: ChatInlineAnswerOptions,
    ): Promise<void> {
        if (this.#telegram.answerInlineQuery === undefined) return;
        const telegramResults: TelegramInlineQueryResultArticle[] = results.map((item) => ({
            id: item.id,
            title: item.title,
            ...(item.description !== undefined ? { description: item.description } : {}),
            messageText: item.messageText,
            ...(item.format !== undefined ? { format: item.format } : {}),
            ...(item.buttons !== undefined
                ? { inlineKeyboard: this.#toInlineKeyboard(item.buttons) }
                : {}),
        }));
        await this.#telegram.answerInlineQuery(queryId, telegramResults, options);
    }

    async editInlineMessage(
        inlineMessageId: string,
        text: string,
        options: ChatEditOptions = {},
    ): Promise<void> {
        if (this.#telegram.editInlineMessageText === undefined) return;
        const inlineKeyboard =
            options.buttons !== undefined ? this.#toInlineKeyboard(options.buttons) : undefined;
        await this.#telegram.editInlineMessageText(inlineMessageId, text, {
            ...(options.format !== undefined ? { format: options.format } : {}),
            ...(inlineKeyboard !== undefined ? { inlineKeyboard } : {}),
        });
    }

    fitInlineMessage(text: string, format: "plain" | "markdown" = "markdown"): ChatInlineFitResult {
        if (format === "plain") {
            if (text.length <= TELEGRAM_MAX_MESSAGE_LENGTH) {
                return { text, truncated: false };
            }
            return {
                text: `${text.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH - 3).trimEnd()}\n\n…`,
                truncated: true,
            };
        }
        const fitted = fitMarkdownForTelegramHtml(text, TELEGRAM_MAX_MESSAGE_LENGTH);
        return { text: fitted.markdown, truncated: fitted.truncated };
    }

    async sendTyping(roomId: string, options?: { readonly threadId?: string }): Promise<void> {
        const threadId = parseTelegramThreadId(options?.threadId);
        await this.#telegram.sendChatAction(
            roomId,
            "typing",
            threadId !== undefined ? { threadId } : undefined,
        );
    }

    async react(
        roomId: string,
        messageId: string,
        emoji: string,
        options?: ChatReactOptions,
    ): Promise<void> {
        await this.#telegram.setMessageReaction(
            roomId,
            messageId,
            emoji,
            options?.cosmetic === true ? { cosmetic: true } : undefined,
        );
    }

    async deleteMessage(roomId: string, messageId: string): Promise<void> {
        if (this.#telegram.deleteMessage === undefined) {
            throw new Error("Telegram message deletion is unavailable on this transport.");
        }
        await this.#telegram.deleteMessage(roomId, messageId);
    }

    async deleteMessages(roomId: string, messageIds: readonly string[]): Promise<void> {
        if (this.#telegram.deleteMessages !== undefined) {
            await this.#telegram.deleteMessages(roomId, messageIds);
            return;
        }
        if (this.#telegram.deleteMessage === undefined) {
            throw new Error("Telegram message deletion is unavailable on this transport.");
        }
        for (const id of messageIds) {
            await this.#telegram.deleteMessage(roomId, id);
        }
    }

    invalidateRoomCache(roomId: string): void {
        this.#roomDetailsCache.delete(roomId);
    }

    supportsToolAction(action: string): boolean {
        switch (action) {
            case "send_message":
            case "react":
            case "room_info":
                return true;
            case "edit_message":
                return this.#telegram.editMessageText !== undefined;
            case "delete_message":
                return this.#telegram.deleteMessage !== undefined;
            case "delete_messages":
                return (
                    this.#telegram.deleteMessages !== undefined ||
                    this.#telegram.deleteMessage !== undefined
                );
            case "copy_message":
                return this.#telegram.copyMessage !== undefined;
            case "forward_message":
                return this.#telegram.forwardMessage !== undefined;
            case "send_media":
                return this.#telegram.sendMedia !== undefined;
            case "send_poll":
                return this.#telegram.sendPoll !== undefined;
            case "stop_poll":
                return this.#telegram.stopPoll !== undefined;
            case "pin_message":
                return this.#telegram.pinChatMessage !== undefined;
            case "unpin_message":
                return this.#telegram.unpinChatMessage !== undefined;
            case "set_room_title":
                return this.#telegram.setChatTitle !== undefined;
            case "set_room_description":
                return this.#telegram.setChatDescription !== undefined;
            case "set_room_permissions":
                return this.#telegram.setChatPermissions !== undefined;
            case "create_topic":
                return this.#telegram.createForumTopic !== undefined;
            case "edit_topic":
                return this.#telegram.editForumTopic !== undefined;
            case "close_topic":
                return this.#telegram.closeForumTopic !== undefined;
            case "reopen_topic":
                return this.#telegram.reopenForumTopic !== undefined;
            case "delete_topic":
                return this.#telegram.deleteForumTopic !== undefined;
            case "create_invite_link":
                return this.#telegram.createChatInviteLink !== undefined;
            case "edit_invite_link":
                return this.#telegram.editChatInviteLink !== undefined;
            case "revoke_invite_link":
                return this.#telegram.revokeChatInviteLink !== undefined;
            case "get_member":
                return this.#telegram.getChatMemberDetails !== undefined;
            case "restrict_member":
                return this.#telegram.restrictChatMember !== undefined;
            case "ban_member":
                return this.#telegram.banChatMember !== undefined;
            case "unban_member":
                return this.#telegram.unbanChatMember !== undefined;
            case "approve_join_request":
                return this.#telegram.approveChatJoinRequest !== undefined;
            case "decline_join_request":
                return this.#telegram.declineChatJoinRequest !== undefined;
            case "promote_member":
                return this.#telegram.promoteChatMember !== undefined;
            default:
                return false;
        }
    }

    async getRoomDetails(roomId: string): Promise<ChatRoomDetails | null> {
        const now = Date.now();
        const cached = this.#roomDetailsCache.get(roomId);
        if (cached !== undefined && now - cached.fetchedAtMs < ROOM_DETAILS_CACHE_TTL_MS) {
            return cached.details;
        }
        const hint = this.#botPermissionsHints.get(roomId);
        if (this.#telegram.getRoomDetails === undefined) {
            return hint !== undefined ? { botPermissions: hint } : null;
        }
        const live = await this.#telegram.getRoomDetails(roomId);
        const merged: ChatRoomDetails =
            live.botPermissions === null && hint !== undefined
                ? { ...live, botPermissions: hint }
                : live;
        if (merged.botPermissions !== null && merged.botPermissions !== undefined) {
            this.#botPermissionsHints.set(roomId, merged.botPermissions);
        }
        this.#roomDetailsCache.delete(roomId);
        this.#roomDetailsCache.set(roomId, { details: merged, fetchedAtMs: now });
        if (this.#roomDetailsCache.size > MAX_ROOM_CACHE_ENTRIES) {
            const oldest = this.#roomDetailsCache.keys().next().value;
            if (oldest !== undefined) this.#roomDetailsCache.delete(oldest);
        }
        return merged;
    }

    async copyMessage(
        toRoomId: string,
        fromRoomId: string,
        messageId: string,
        options?: ChatCopyMessageOptions,
    ): Promise<string | null> {
        if (this.#telegram.copyMessage === undefined) {
            throw new Error("Telegram copyMessage is unavailable on this transport.");
        }
        return await this.#telegram.copyMessage(toRoomId, fromRoomId, messageId, options);
    }

    async forwardMessage(
        toRoomId: string,
        fromRoomId: string,
        messageId: string,
        options?: { readonly threadId?: string },
    ): Promise<string | null> {
        if (this.#telegram.forwardMessage === undefined) {
            throw new Error("Telegram forwardMessage is unavailable on this transport.");
        }
        return await this.#telegram.forwardMessage(toRoomId, fromRoomId, messageId, options);
    }

    async sendMedia(roomId: string, options: ChatSendMediaOptions): Promise<string | null> {
        if (this.#telegram.sendMedia === undefined) {
            throw new Error("Telegram sendMedia is unavailable on this transport.");
        }
        return await this.#telegram.sendMedia(roomId, options);
    }

    async sendPoll(roomId: string, options: ChatSendPollOptions): Promise<ChatPollResult> {
        if (this.#telegram.sendPoll === undefined) {
            throw new Error("Telegram sendPoll is unavailable on this transport.");
        }
        return await this.#telegram.sendPoll(roomId, options);
    }

    async stopPoll(roomId: string, messageId: string): Promise<ChatStoppedPoll | null> {
        if (this.#telegram.stopPoll === undefined) {
            throw new Error("Telegram stopPoll is unavailable on this transport.");
        }
        return await this.#telegram.stopPoll(roomId, messageId);
    }

    async pinMessage(
        roomId: string,
        messageId: string,
        options?: { readonly disableNotification?: boolean },
    ): Promise<void> {
        if (this.#telegram.pinChatMessage === undefined) {
            throw new Error("Telegram pinChatMessage is unavailable on this transport.");
        }
        await this.#telegram.pinChatMessage(roomId, messageId, options);
    }

    async unpinMessage(roomId: string, messageId?: string): Promise<void> {
        if (this.#telegram.unpinChatMessage === undefined) {
            throw new Error("Telegram unpinChatMessage is unavailable on this transport.");
        }
        await this.#telegram.unpinChatMessage(roomId, messageId);
    }

    async setRoomTitle(roomId: string, title: string): Promise<void> {
        if (this.#telegram.setChatTitle === undefined) {
            throw new Error("Telegram setChatTitle is unavailable on this transport.");
        }
        this.#roomDetailsCache.delete(roomId);
        await this.#telegram.setChatTitle(roomId, title);
    }

    async setRoomDescription(roomId: string, description: string): Promise<void> {
        if (this.#telegram.setChatDescription === undefined) {
            throw new Error("Telegram setChatDescription is unavailable on this transport.");
        }
        this.#roomDetailsCache.delete(roomId);
        await this.#telegram.setChatDescription(roomId, description);
    }

    async setRoomPermissions(roomId: string, permissions: ChatDefaultPermissions): Promise<void> {
        if (this.#telegram.setChatPermissions === undefined) {
            throw new Error("Telegram setChatPermissions is unavailable on this transport.");
        }
        this.#roomDetailsCache.delete(roomId);
        await this.#telegram.setChatPermissions(roomId, permissions);
    }

    async createTopic(
        roomId: string,
        name: string,
        options?: {
            readonly iconColor?: ChatTopicIconColor | number;
            readonly iconCustomEmojiId?: string;
        },
    ): Promise<{ readonly threadId: string; readonly name: string }> {
        if (this.#telegram.createForumTopic === undefined) {
            throw new Error("Telegram createForumTopic is unavailable on this transport.");
        }
        const resolvedColor = resolveTelegramTopicIconColor(options?.iconColor);
        return await this.#telegram.createForumTopic(roomId, name, {
            ...(resolvedColor !== undefined ? { iconColor: resolvedColor } : {}),
            ...(options?.iconCustomEmojiId !== undefined
                ? { iconCustomEmojiId: options.iconCustomEmojiId }
                : {}),
        });
    }

    async editTopic(
        roomId: string,
        threadId: string,
        options: { readonly name?: string; readonly iconCustomEmojiId?: string },
    ): Promise<void> {
        if (this.#telegram.editForumTopic === undefined) {
            throw new Error("Telegram editForumTopic is unavailable on this transport.");
        }
        const parsed = parseTelegramThreadId(threadId);
        if (parsed === undefined) {
            throw new HttpError(400, "invalid-params", "Bad Request", "Invalid Telegram threadId.");
        }
        await this.#telegram.editForumTopic(roomId, parsed, options);
    }

    async closeTopic(roomId: string, threadId: string): Promise<void> {
        if (this.#telegram.closeForumTopic === undefined) {
            throw new Error("Telegram closeForumTopic is unavailable on this transport.");
        }
        const parsed = parseTelegramThreadId(threadId);
        if (parsed === undefined) {
            throw new HttpError(400, "invalid-params", "Bad Request", "Invalid Telegram threadId.");
        }
        await this.#telegram.closeForumTopic(roomId, parsed);
    }

    async reopenTopic(roomId: string, threadId: string): Promise<void> {
        if (this.#telegram.reopenForumTopic === undefined) {
            throw new Error("Telegram reopenForumTopic is unavailable on this transport.");
        }
        const parsed = parseTelegramThreadId(threadId);
        if (parsed === undefined) {
            throw new HttpError(400, "invalid-params", "Bad Request", "Invalid Telegram threadId.");
        }
        await this.#telegram.reopenForumTopic(roomId, parsed);
    }

    async deleteTopic(roomId: string, threadId: string): Promise<void> {
        if (this.#telegram.deleteForumTopic === undefined) {
            throw new Error("Telegram deleteForumTopic is unavailable on this transport.");
        }
        const parsed = parseTelegramThreadId(threadId);
        if (parsed === undefined) {
            throw new HttpError(400, "invalid-params", "Bad Request", "Invalid Telegram threadId.");
        }
        await this.#telegram.deleteForumTopic(roomId, parsed);
    }

    async createInviteLink(
        roomId: string,
        options?: ChatInviteLinkOptions,
    ): Promise<ChatInviteLink> {
        if (this.#telegram.createChatInviteLink === undefined) {
            throw new Error("Telegram createChatInviteLink is unavailable on this transport.");
        }
        return await this.#telegram.createChatInviteLink(roomId, options);
    }

    async editInviteLink(
        roomId: string,
        inviteLink: string,
        options?: ChatInviteLinkOptions,
    ): Promise<ChatInviteLink> {
        if (this.#telegram.editChatInviteLink === undefined) {
            throw new Error("Telegram editChatInviteLink is unavailable on this transport.");
        }
        return await this.#telegram.editChatInviteLink(roomId, inviteLink, options);
    }

    async revokeInviteLink(roomId: string, inviteLink: string): Promise<ChatInviteLink> {
        if (this.#telegram.revokeChatInviteLink === undefined) {
            throw new Error("Telegram revokeChatInviteLink is unavailable on this transport.");
        }
        return await this.#telegram.revokeChatInviteLink(roomId, inviteLink);
    }

    async getMember(roomId: string, userId: string): Promise<ChatMemberDetails | null> {
        if (this.#telegram.getChatMemberDetails === undefined) {
            throw new Error("Telegram getChatMemberDetails is unavailable on this transport.");
        }
        return await this.#telegram.getChatMemberDetails(roomId, userId);
    }

    async restrictMember(
        roomId: string,
        userId: string,
        permissions: ChatDefaultPermissions,
        options?: { readonly untilDateSec?: number },
    ): Promise<void> {
        if (this.#telegram.restrictChatMember === undefined) {
            throw new Error("Telegram restrictChatMember is unavailable on this transport.");
        }
        await this.#telegram.restrictChatMember(roomId, userId, permissions, options);
    }

    async banMember(
        roomId: string,
        userId: string,
        options?: { readonly untilDateSec?: number; readonly revokeMessages?: boolean },
    ): Promise<void> {
        if (this.#telegram.banChatMember === undefined) {
            throw new Error("Telegram banChatMember is unavailable on this transport.");
        }
        await this.#telegram.banChatMember(roomId, userId, options);
    }

    async unbanMember(
        roomId: string,
        userId: string,
        options?: { readonly onlyIfBanned?: boolean },
    ): Promise<void> {
        if (this.#telegram.unbanChatMember === undefined) {
            throw new Error("Telegram unbanChatMember is unavailable on this transport.");
        }
        await this.#telegram.unbanChatMember(roomId, userId, options);
    }

    async approveJoinRequest(roomId: string, userId: string): Promise<void> {
        if (this.#telegram.approveChatJoinRequest === undefined) {
            throw new Error("Telegram approveChatJoinRequest is unavailable on this transport.");
        }
        await this.#telegram.approveChatJoinRequest(roomId, userId);
    }

    async declineJoinRequest(roomId: string, userId: string): Promise<void> {
        if (this.#telegram.declineChatJoinRequest === undefined) {
            throw new Error("Telegram declineChatJoinRequest is unavailable on this transport.");
        }
        await this.#telegram.declineChatJoinRequest(roomId, userId);
    }

    async promoteMember(
        roomId: string,
        userId: string,
        options: ChatPromoteMemberOptions,
    ): Promise<void> {
        if (this.#telegram.promoteChatMember === undefined) {
            throw new Error("Telegram promoteChatMember is unavailable on this transport.");
        }
        await this.#telegram.promoteChatMember(roomId, userId, options);
    }

    async downloadMedia(
        mediaRef: string,
        options?: ChatDownloadOptions,
    ): Promise<ChatDownloadedMedia> {
        if (this.#telegram.downloadFile === undefined) {
            throw new Error("Telegram file download is unavailable on this transport.");
        }
        const downloaded = await this.#telegram.downloadFile(mediaRef, options);
        return {
            bytes: downloaded.bytes,
            pathHint: downloaded.filePath,
            sizeBytes: downloaded.sizeBytes,
        };
    }

    async registerCommands(
        commands: readonly ChatCommand[],
        scope?: ChatCommandScope,
    ): Promise<void> {
        await this.#telegram.registerCommands?.(commands, toTelegramCommandScope(scope));
    }

    async setMiniAppMenuButton(
        button: ChatMiniAppMenuButton | null,
        options?: ChatSetMiniAppMenuButtonOptions,
    ): Promise<void> {
        if (this.#telegram.setChatMenuButton === undefined) return;
        const userId = options?.userId?.trim();
        if (userId !== undefined && !/^[1-9][0-9]{0,19}$/u.test(userId)) {
            throw new Error(
                "Telegram Mini App menu button only supports private chats (positive numeric userId); group rooms are not supported.",
            );
        }
        if (button === null) {
            await this.#telegram.setChatMenuButton({ type: "default" }, userId);
            return;
        }
        await this.#telegram.setChatMenuButton(
            {
                type: "web_app",
                text: button.text,
                web_app: { url: button.url },
            },
            userId,
        );
    }

    formatJoinDisclosure(context: ChatJoinDisclosureContext): string {
        const webHomeUrl = context.webHomeUrl?.trim() ?? "";
        const originClause = webHomeUrl.length > 0 ? `, from ${webHomeUrl}` : "";
        const intro = `Hello, I'm @${context.botHandle}${originClause}`;
        const hasFullVisibility = this.#canReadAllGroupMessages || context.botRole === "admin";
        if (!hasFullVisibility) {
            return (
                `${intro}\n\n` +
                "Privacy Mode is enabled and I'm not an admin yet, so I can only see replies and /commands until promoted or Privacy Mode is disabled."
            );
        }
        const body =
            context.groupWake === "owners"
                ? "I will remember everything in here and respond to tagged questions from the workspace owner unless removed."
                : "I will remember everything in here and respond to tagged questions unless removed.";
        return `${intro}\n\n${body}`;
    }

    formatBotRoleChangeNotice(
        botHandle: string,
        _previousRole: ChatMemberRole,
        newRole: ChatMemberRole,
    ): string | null {
        if (this.#canReadAllGroupMessages) {
            return null;
        }
        return newRole === "admin"
            ? `@${botHandle} now has full group message visibility (admin role) — room messages are remembered in the transcript and @${botHandle} mentions work.`
            : `@${botHandle} is now a regular member with Telegram Privacy Mode enabled — I can only see /commands and direct replies to my messages (not untagged messages or plain @${botHandle} mentions).`;
    }

    parseUpdate(payload: unknown): {
        readonly eventId: string | null;
        readonly events: readonly ChatInboundEvent[];
    } {
        const updateId = extractTelegramUpdateId(payload);
        const rawEvents = this.#telegram.parseUpdate(payload);
        const events = rawEvents.map((ev) => this.#convertEvent(ev));
        return {
            eventId: updateId !== null ? String(updateId) : null,
            events,
        };
    }

    async ingestUpdate(payload: unknown, bridge: ChatBridge): Promise<IngestEventsResult> {
        const { eventId, events } = this.parseUpdate(payload);
        return await bridge.ingestEvents(TELEGRAM_ENGINE, eventId, events);
    }

    async handleWebhook(
        req: IncomingMessage,
        res: ServerResponse,
        bridge: ChatBridge,
    ): Promise<void> {
        const method = req.method ?? "GET";
        if (method !== "POST") {
            throw new HttpError(
                405,
                "method-not-allowed",
                "Method Not Allowed",
                `Method ${method} is not allowed on Telegram webhook endpoint.`,
                { headers: { Allow: "POST" } },
            );
        }
        const rawToken = req.headers["x-telegram-bot-api-secret-token"];
        const suppliedToken = typeof rawToken === "string" ? rawToken : undefined;
        this.#telegram.verifyWebhookSecret(suppliedToken);

        const payload = await readJsonBody(req);
        const { eventId, events } = this.parseUpdate(payload);
        if (this.#telegram.runWithWebhookReplySlot !== undefined) {
            const waitMs = events.some((ev) => ev.kind === "interaction") ? 25 : 0;
            const { value: result, webhookReply } = await this.#telegram.runWithWebhookReplySlot(
                () => bridge.ingestEvents(TELEGRAM_ENGINE, eventId, events),
                waitMs,
            );
            if (!result.duplicate && webhookReply !== null) {
                writeJson(res, 200, webhookReply);
                return;
            }
            writeJson(res, 200, { ok: true, ...result });
            return;
        }
        const result = await bridge.ingestEvents(TELEGRAM_ENGINE, eventId, events);
        writeJson(res, 200, { ok: true, ...result });
    }

    #toInlineKeyboard(buttons: ChatButtonGrid): TelegramInlineKeyboard {
        return buttons.map((row) =>
            row.map((btn) => {
                if ("url" in btn) {
                    return { text: btn.text, url: btn.url };
                }
                return { text: btn.text, callbackData: this.#compactCallbackData(btn.callbackData) };
            }),
        );
    }

    #compactCallbackData(rawData: string): string {
        if (Buffer.byteLength(rawData, "utf8") <= MAX_CALLBACK_DATA_BYTES) {
            return rawData;
        }
        const colonIdx = rawData.indexOf(":");
        const prefix = colonIdx > 0 && colonIdx <= 8 ? rawData.slice(0, colonIdx) : "cb";
        const token = `${prefix}~${randomBytes(8).toString("base64url")}`;
        this.#callbackTokens.delete(token);
        this.#callbackTokens.set(token, rawData);
        if (this.#callbackTokens.size > MAX_CALLBACK_TOKENS) {
            const oldest = this.#callbackTokens.keys().next().value;
            if (oldest !== undefined) {
                this.#callbackTokens.delete(oldest);
            }
        }
        return token;
    }

    #expandCallbackData(rawData: string): string {
        const tildeIdx = rawData.indexOf("~");
        if (tildeIdx > 0 && tildeIdx <= 8) {
            const expanded = this.#callbackTokens.get(rawData);
            if (expanded !== undefined) {
                return expanded;
            }
            // Expired compacted token: preserve "<prefix>:" with empty value so ChatBridge reports expiry cleanly.
            return `${rawData.slice(0, tildeIdx)}:`;
        }
        return rawData;
    }

    #convertEvent(event: TelegramInboundEvent): ChatInboundEvent {
        switch (event.kind) {
            case "bot_group_joined":
                this.#roomDetailsCache.delete(event.group.chatId);
                if (event.botPermissions !== undefined) {
                    this.#botPermissionsHints.set(event.group.chatId, event.botPermissions);
                }
                return {
                    kind: "bot_room_joined",
                    room: toChatRoom(event.group),
                    actor: event.actor !== null ? toChatParticipant(event.actor) : null,
                    ...(event.botRole !== undefined ? { botRole: event.botRole } : {}),
                    ...(event.previousBotRole !== undefined
                        ? { previousBotRole: event.previousBotRole }
                        : {}),
                    ...(event.botPermissions !== undefined
                        ? { botPermissions: event.botPermissions }
                        : {}),
                };
            case "bot_group_left":
                this.#roomDetailsCache.delete(event.chatId);
                this.#botPermissionsHints.delete(event.chatId);
                return {
                    kind: "bot_room_left",
                    engine: TELEGRAM_ENGINE,
                    roomId: event.chatId,
                };
            case "member_updated":
                return {
                    kind: "member_updated",
                    room: toChatRoom(event.group),
                    member: toChatParticipant(event.member),
                    role: event.role,
                };
            case "group_migrated":
                this.#roomDetailsCache.delete(event.oldChatId);
                this.#botPermissionsHints.delete(event.oldChatId);
                return {
                    kind: "room_migrated",
                    engine: TELEGRAM_ENGINE,
                    oldRoomId: event.oldChatId,
                    newRoomId: event.newChatId,
                };
            case "chat_join_request":
                return {
                    kind: "join_request",
                    room: toChatRoom(event.group),
                    applicant: toChatParticipant(event.applicant),
                    dateSec: event.dateSec,
                    ...(event.bio !== undefined ? { bio: event.bio } : {}),
                    ...(event.inviteLinkName !== undefined
                        ? { inviteLinkName: event.inviteLinkName }
                        : {}),
                };
            case "topic_updated":
                return {
                    kind: "topic_updated",
                    room: toChatRoom(event.group),
                    threadId: String(event.threadId),
                    ...(event.title !== undefined ? { title: event.title } : {}),
                    ...(event.closed !== undefined ? { closed: event.closed } : {}),
                };
            case "group_message": {
                const media = toChatMedia(event.media);
                const replyToMedia = toChatMedia(event.replyToMedia);
                return {
                    kind: "room_message",
                    room: toChatRoom(event.group),
                    sender: toChatParticipant(event.sender),
                    messageId: event.messageId,
                    threadId: event.threadId !== null ? String(event.threadId) : null,
                    topicTitle: event.topicTitle,
                    replyToMessageId: event.replyToMessageId,
                    ...(event.replyToSender !== undefined
                        ? {
                              replyToSender:
                                  event.replyToSender !== null
                                      ? toChatParticipant(event.replyToSender)
                                      : null,
                          }
                        : {}),
                    ...(event.replyToText !== undefined
                        ? { replyToText: event.replyToText }
                        : {}),
                    dateSec: event.dateSec,
                    rawText: event.rawText,
                    isMention: event.isMention,
                    isReplyToBot: event.isReplyToBot,
                    isCommand: event.isCommand,
                    promptText: event.promptText,
                    ...(media !== undefined ? { media } : {}),
                    ...(replyToMedia !== undefined ? { replyToMedia } : {}),
                    ...(event.edited === true ? { edited: true } : {}),
                    ...(event.isAutomaticForward === true ? { isAutomaticForward: true } : {}),
                };
            }
            case "direct_message": {
                const media = toChatMedia(event.media);
                const replyToMedia = toChatMedia(event.replyToMedia);
                return {
                    kind: "direct_message",
                    engine: TELEGRAM_ENGINE,
                    roomId: event.chatId,
                    sender: toChatParticipant(event.sender),
                    messageId: event.messageId,
                    ...(event.replyToMessageId !== undefined
                        ? { replyToMessageId: event.replyToMessageId }
                        : {}),
                    ...(event.replyToSender !== undefined
                        ? {
                              replyToSender:
                                  event.replyToSender !== null
                                      ? toChatParticipant(event.replyToSender)
                                      : null,
                          }
                        : {}),
                    ...(event.replyToText !== undefined
                        ? { replyToText: event.replyToText }
                        : {}),
                    dateSec: event.dateSec,
                    text: event.text,
                    ...(media !== undefined ? { media } : {}),
                    ...(replyToMedia !== undefined ? { replyToMedia } : {}),
                };
            }
            case "callback_query": {
                const cleanHandle =
                    typeof event.chatUsername === "string" && event.chatUsername.trim().length > 0
                        ? event.chatUsername.trim().replace(/^@+/u, "")
                        : null;
                return {
                    kind: "interaction",
                    engine: TELEGRAM_ENGINE,
                    interactionId: event.callbackQueryId,
                    actor: toChatParticipant(event.from),
                    roomId: event.chatId,
                    isDirectMessage: event.chatId !== null && event.chatId === event.from.tgid,
                    roomHandle: cleanHandle,
                    isPublicRoom: cleanHandle !== null,
                    messageId: event.messageId,
                    ...(event.inlineMessageId !== undefined
                        ? { inlineMessageId: event.inlineMessageId }
                        : {}),
                    threadId: event.threadId !== null ? String(event.threadId) : null,
                    data: this.#expandCallbackData(event.data),
                };
            }
            case "inline_query":
                return {
                    kind: "inline_query",
                    engine: TELEGRAM_ENGINE,
                    queryId: event.inlineQueryId,
                    sender: toChatParticipant(event.from),
                    query: event.query,
                    offset: event.offset,
                    chatType: event.chatType,
                };
            case "chosen_inline_result":
                return {
                    kind: "inline_chosen",
                    engine: TELEGRAM_ENGINE,
                    resultId: event.resultId,
                    sender: toChatParticipant(event.from),
                    query: event.query,
                    inlineMessageId: event.inlineMessageId,
                };
        }
    }
}
