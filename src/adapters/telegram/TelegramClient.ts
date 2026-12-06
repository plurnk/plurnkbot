// {§plurnkbot-chat-bridge}
// Telegram Bot HTTP API client with HKDF-verified webhooks, getUpdates long-polling,
// full-chat message parsing (Privacy Mode OFF), mention/reply/command wake detection,
// reactions, inline keyboards, HTML formatting, and 4,096-char chunking.
import { AsyncLocalStorage } from "node:async_hooks";
import { hkdfSync, timingSafeEqual } from "node:crypto";
import {
    extensionForMimetype,
    mimetypeForExtension,
    stripMimetypeParameters,
} from "@plurnk/plurnk-contracts";
import { DEFAULT_MAX_MEDIA_BYTES } from "../../chat/ChatAdapter.ts";
import HttpError from "../../HttpError.ts";
import { fitMarkdownForTelegramHtml, markdownToTelegramHtml } from "./TelegramFormatting.ts";
import TelegramHttp2Pool, { type TelegramHttp2PoolOptions } from "./TelegramHttp2Pool.ts";
import TelegramRateLimiter, {
    type TelegramPriority,
    type TelegramRateLimitOptions,
} from "./TelegramRateLimiter.ts";

export const TELEGRAM_WEBHOOK_PATH = "/webhooks/telegram";
export const TELEGRAM_MAX_MESSAGE_LENGTH = 4096;
export const TELEGRAM_MAX_FILE_DOWNLOAD_BYTES = 20 * 1024 * 1024;
const TELEGRAM_MARKDOWN_CHUNK_LENGTH = 3400;

const TELEGRAM_ALLOWED_UPDATES = Object.freeze([
    "message",
    "my_chat_member",
    "chat_member",
    "callback_query",
    "inline_query",
    "chosen_inline_result",
]);

const ABSENT_MEMBER_DESCRIPTIONS = [
    "user not found",
    "participant_id_invalid",
    "user_id_invalid",
    "chat not found",
];

export type TelegramChatRole = "admin" | "member";

export type TelegramMediaKind =
    | "photo"
    | "voice"
    | "audio"
    | "image"
    | "pdf"
    | "document"
    | "sticker";

export interface TelegramMediaItem {
    readonly kind: TelegramMediaKind;
    readonly fileId: string;
    readonly fileUniqueId?: string;
    readonly mimeType: string;
    readonly fileName: string;
    readonly sizeBytes?: number;
    readonly durationSec?: number;
    readonly width?: number;
    readonly height?: number;
}

export interface TelegramDownloadedFile {
    readonly bytes: Uint8Array;
    readonly filePath: string;
    readonly sizeBytes: number;
}

export interface TelegramDownloadOptions {
    readonly maxBytes?: number;
    readonly signal?: AbortSignal;
}

export interface TelegramParticipant {
    readonly tgid: string;
    readonly username: string | null;
    readonly displayName: string;
    readonly isBot: boolean;
}

export interface TelegramGroupProfile {
    readonly chatId: string;
    readonly title: string;
    readonly username?: string | null;
}

export type TelegramInlineButton =
    | { readonly text: string; readonly callbackData: string }
    | { readonly text: string; readonly url: string };

export type TelegramInlineKeyboard = readonly (readonly TelegramInlineButton[])[];

export interface TelegramBotCommand {
    readonly command: string;
    readonly description: string;
}

export type TelegramCommandScope =
    | { readonly type: "default" }
    | { readonly type: "all_private_chats" }
    | { readonly type: "all_group_chats" };

export type TelegramInlineChatType = "sender" | "private" | "group" | "supergroup" | "channel";

export interface TelegramInlineQueryResultArticle {
    readonly id: string;
    readonly title: string;
    readonly description?: string;
    readonly messageText: string;
    readonly format?: "plain" | "html" | "markdown";
    readonly inlineKeyboard?: TelegramInlineKeyboard;
}

export interface TelegramInlineQueryAnswerOptions {
    readonly cacheTimeSec?: number;
    readonly isPersonal?: boolean;
    readonly button?: { readonly text: string; readonly startParameter: string };
}

export type TelegramInboundEvent =
    | {
          readonly kind: "bot_group_joined";
          readonly group: TelegramGroupProfile;
          readonly actor: TelegramParticipant | null;
          readonly botRole?: TelegramChatRole;
          readonly previousBotRole?: TelegramChatRole | null;
      }
    | {
          readonly kind: "bot_group_left";
          readonly chatId: string;
      }
    | {
          readonly kind: "member_updated";
          readonly group: TelegramGroupProfile;
          readonly member: TelegramParticipant;
          readonly role: TelegramChatRole | null;
      }
    | {
          readonly kind: "group_migrated";
          readonly oldChatId: string;
          readonly newChatId: string;
      }
    | {
          readonly kind: "topic_updated";
          readonly group: TelegramGroupProfile;
          readonly threadId: number;
          readonly title?: string;
          readonly closed?: boolean;
      }
    | {
          readonly kind: "group_message";
          readonly group: TelegramGroupProfile;
          readonly sender: TelegramParticipant;
          readonly messageId: string;
          readonly threadId: number | null;
          readonly topicTitle: string | null;
          readonly replyToMessageId: string | null;
          readonly replyToSender?: TelegramParticipant | null;
          readonly dateSec: number;
          readonly rawText: string;
          readonly isMention: boolean;
          readonly isReplyToBot: boolean;
          readonly isCommand: boolean;
          readonly promptText: string;
          readonly media?: readonly TelegramMediaItem[];
          readonly replyToMedia?: readonly TelegramMediaItem[];
      }
    | {
          readonly kind: "direct_message";
          readonly chatId: string;
          readonly sender: TelegramParticipant;
          readonly messageId: string;
          readonly replyToMessageId?: string | null;
          readonly replyToSender?: TelegramParticipant | null;
          readonly dateSec: number;
          readonly text: string;
          readonly media?: readonly TelegramMediaItem[];
          readonly replyToMedia?: readonly TelegramMediaItem[];
      }
    | {
          readonly kind: "callback_query";
          readonly callbackQueryId: string;
          readonly from: TelegramParticipant;
          readonly chatId: string | null;
          readonly chatUsername?: string | null;
          readonly messageId: string | null;
          readonly inlineMessageId?: string | null;
          readonly threadId: number | null;
          readonly data: string;
      }
    | {
          readonly kind: "inline_query";
          readonly inlineQueryId: string;
          readonly from: TelegramParticipant;
          readonly query: string;
          readonly offset: string;
          readonly chatType: TelegramInlineChatType | null;
      }
    | {
          readonly kind: "chosen_inline_result";
          readonly resultId: string;
          readonly from: TelegramParticipant;
          readonly inlineMessageId: string | null;
          readonly query: string;
      };

export interface TelegramSendOptions {
    readonly replyToMessageId?: string;
    readonly threadId?: number;
    readonly format?: "plain" | "html" | "markdown";
    readonly inlineKeyboard?: TelegramInlineKeyboard;
    readonly priority?: TelegramPriority;
}

export interface TelegramReactionOptions {
    readonly cosmetic?: boolean;
}

export interface TelegramEditOptions {
    readonly format?: "plain" | "html" | "markdown";
    readonly inlineKeyboard?: TelegramInlineKeyboard;
}

export interface TelegramChatActionOptions {
    readonly threadId?: number;
}

export interface TelegramCallbackAnswerOptions {
    readonly text?: string;
    readonly showAlert?: boolean;
}

export interface TelegramBotProfile {
    readonly id: string;
    readonly username: string;
    readonly firstName: string;
    readonly canReadAllGroupMessages?: boolean;
}

export interface TelegramGetUpdatesOptions {
    readonly offset?: number;
    readonly timeoutSec?: number;
    readonly limit?: number;
    readonly signal?: AbortSignal;
}

export interface TelegramTransport {
    verifyWebhookSecret(suppliedToken: string | undefined): void;
    registerWebhook(webhookUrl: string): Promise<void>;
    deleteWebhook?(dropPendingUpdates?: boolean): Promise<void>;
    getMe?(): Promise<TelegramBotProfile>;
    getUpdates?(options?: TelegramGetUpdatesOptions): Promise<readonly unknown[]>;
    registerCommands?(
        commands: readonly TelegramBotCommand[],
        scope?: TelegramCommandScope,
    ): Promise<void>;
    parseUpdate(payload: unknown): readonly TelegramInboundEvent[];
    getChatMember(chatId: string, tgid: string): Promise<TelegramChatRole | null>;
    listChatAdministrators(chatId: string): Promise<readonly TelegramParticipant[]>;
    sendMessage(
        chatId: string,
        text: string,
        options?: TelegramSendOptions,
    ): Promise<string | null>;
    editMessageText?(
        chatId: string,
        messageId: string,
        text: string,
        options?: TelegramEditOptions,
    ): Promise<void>;
    editInlineMessageText?(
        inlineMessageId: string,
        text: string,
        options?: TelegramEditOptions,
    ): Promise<void>;
    answerCallbackQuery?(
        callbackQueryId: string,
        options?: TelegramCallbackAnswerOptions,
    ): Promise<void>;
    answerInlineQuery?(
        inlineQueryId: string,
        results: readonly TelegramInlineQueryResultArticle[],
        options?: TelegramInlineQueryAnswerOptions,
    ): Promise<void>;
    sendChatAction(
        chatId: string,
        action: "typing",
        options?: TelegramChatActionOptions,
    ): Promise<void>;
    setMessageReaction(
        chatId: string,
        messageId: string,
        emoji: string,
        options?: TelegramReactionOptions,
    ): Promise<void>;
    deleteMessage?(chatId: string, messageId: string): Promise<void>;
    deleteMessages?(chatId: string, messageIds: readonly string[]): Promise<void>;
    downloadFile?(
        fileId: string,
        options?: TelegramDownloadOptions,
    ): Promise<TelegramDownloadedFile>;
    runWithWebhookReplySlot?<T>(
        fn: () => Promise<T>,
        waitMs?: number,
    ): Promise<{ readonly value: T; readonly webhookReply: Record<string, unknown> | null }>;
    close?(): Promise<void> | void;
}

export interface TelegramClientOptions {
    readonly apiOrigin: string;
    readonly botToken: string;
    readonly botHandle: string;
    readonly publicOrigin?: string | null;
    readonly fetchImpl?: typeof globalThis.fetch;
    readonly http2?: boolean;
    readonly http2Options?: TelegramHttp2PoolOptions;
    readonly deleteBatchMs?: number;
    readonly rateLimit?: TelegramRateLimitOptions;
}

interface TelegramUserWire {
    readonly id?: unknown;
    readonly is_bot?: unknown;
    readonly first_name?: unknown;
    readonly last_name?: unknown;
    readonly username?: unknown;
    readonly can_read_all_group_messages?: unknown;
}

interface TelegramChatWire {
    readonly id?: unknown;
    readonly type?: unknown;
    readonly title?: unknown;
    readonly username?: unknown;
}

interface TelegramEntityWire {
    readonly type?: unknown;
    readonly offset?: unknown;
    readonly length?: unknown;
}

interface TelegramChatMemberWire {
    readonly status?: unknown;
    readonly is_member?: unknown;
    readonly user?: TelegramUserWire;
}

interface TelegramChatMemberUpdatedWire {
    readonly chat?: TelegramChatWire;
    readonly from?: TelegramUserWire;
    readonly old_chat_member?: TelegramChatMemberWire;
    readonly new_chat_member?: TelegramChatMemberWire;
}

interface TelegramForumTopicWire {
    readonly name?: unknown;
}

interface TelegramPhotoSizeWire {
    readonly file_id?: unknown;
    readonly file_unique_id?: unknown;
    readonly width?: unknown;
    readonly height?: unknown;
    readonly file_size?: unknown;
}

interface TelegramVoiceWire {
    readonly file_id?: unknown;
    readonly file_unique_id?: unknown;
    readonly duration?: unknown;
    readonly mime_type?: unknown;
    readonly file_size?: unknown;
}

interface TelegramAudioWire {
    readonly file_id?: unknown;
    readonly file_unique_id?: unknown;
    readonly duration?: unknown;
    readonly performer?: unknown;
    readonly title?: unknown;
    readonly file_name?: unknown;
    readonly mime_type?: unknown;
    readonly file_size?: unknown;
}

interface TelegramDocumentWire {
    readonly file_id?: unknown;
    readonly file_unique_id?: unknown;
    readonly file_name?: unknown;
    readonly mime_type?: unknown;
    readonly file_size?: unknown;
}

interface TelegramStickerWire {
    readonly file_id?: unknown;
    readonly file_unique_id?: unknown;
    readonly width?: unknown;
    readonly height?: unknown;
    readonly is_animated?: unknown;
    readonly is_video?: unknown;
    readonly file_size?: unknown;
}

interface TelegramFileWire {
    readonly file_id?: unknown;
    readonly file_unique_id?: unknown;
    readonly file_size?: unknown;
    readonly file_path?: unknown;
}

interface TelegramMediaBearingWire {
    readonly photo?: unknown;
    readonly voice?: TelegramVoiceWire;
    readonly audio?: TelegramAudioWire;
    readonly document?: TelegramDocumentWire;
    readonly sticker?: TelegramStickerWire;
}

interface TelegramReplyWire extends TelegramMediaBearingWire {
    readonly message_id?: unknown;
    readonly from?: TelegramUserWire;
    readonly forum_topic_created?: TelegramForumTopicWire;
}

interface TelegramMessageWire extends TelegramMediaBearingWire {
    readonly message_id?: unknown;
    readonly message_thread_id?: unknown;
    readonly is_topic_message?: unknown;
    readonly date?: unknown;
    readonly from?: TelegramUserWire;
    readonly chat?: TelegramChatWire;
    readonly text?: unknown;
    readonly entities?: unknown;
    readonly caption?: unknown;
    readonly caption_entities?: unknown;
    readonly reply_to_message?: TelegramReplyWire;
    readonly migrate_to_chat_id?: unknown;
    readonly forum_topic_created?: TelegramForumTopicWire;
    readonly forum_topic_edited?: TelegramForumTopicWire;
    readonly forum_topic_closed?: unknown;
    readonly forum_topic_reopened?: unknown;
}

interface TelegramCallbackQueryWire {
    readonly id?: unknown;
    readonly from?: TelegramUserWire;
    readonly message?: TelegramMessageWire;
    readonly inline_message_id?: unknown;
    readonly data?: unknown;
}

interface TelegramInlineQueryWire {
    readonly id?: unknown;
    readonly from?: TelegramUserWire;
    readonly query?: unknown;
    readonly offset?: unknown;
    readonly chat_type?: unknown;
}

interface TelegramChosenInlineResultWire {
    readonly result_id?: unknown;
    readonly from?: TelegramUserWire;
    readonly inline_message_id?: unknown;
    readonly query?: unknown;
}

interface TelegramUpdateWire {
    readonly update_id?: unknown;
    readonly message?: TelegramMessageWire;
    readonly my_chat_member?: TelegramChatMemberUpdatedWire;
    readonly chat_member?: TelegramChatMemberUpdatedWire;
    readonly callback_query?: TelegramCallbackQueryWire;
    readonly inline_query?: TelegramInlineQueryWire;
    readonly chosen_inline_result?: TelegramChosenInlineResultWire;
}

interface TelegramApiEnvelope<T> {
    readonly ok?: unknown;
    readonly result?: T;
    readonly description?: unknown;
    readonly parameters?: {
        readonly retry_after?: unknown;
    };
}

const DEFAULT_DELETE_BATCH_MS = 250;
const MAX_DELETE_MESSAGES_PER_BATCH = 100;

const GLOBAL_PACED_TELEGRAM_METHODS = new Set([
    "sendMessage",
    "editMessageText",
    "deleteMessage",
    "deleteMessages",
    "sendChatAction",
    "setMessageReaction",
    "answerCallbackQuery",
    "answerInlineQuery",
    "restrictChatMember",
    "banChatMember",
    "unbanChatMember",
    "approveChatJoinRequest",
    "declineChatJoinRequest",
    "promoteChatMember",
]);

const CHAT_PACED_TELEGRAM_METHODS = new Set(["sendMessage", "editMessageText"]);

const P0_TELEGRAM_METHODS = new Set([
    "answerCallbackQuery",
    "answerInlineQuery",
    "deleteMessage",
    "deleteMessages",
    "restrictChatMember",
    "banChatMember",
    "unbanChatMember",
    "approveChatJoinRequest",
    "declineChatJoinRequest",
    "promoteChatMember",
]);

const P2_TELEGRAM_METHODS = new Set(["sendChatAction"]);

interface WebhookReplySlot {
    payload: Record<string, unknown> | null;
    closed: boolean;
    notify: (() => void) | null;
}

interface PendingDeleteBatch {
    readonly ids: Set<number>;
    readonly waiters: Array<{
        readonly resolve: () => void;
        readonly reject: (err: unknown) => void;
    }>;
    timer: NodeJS.Timeout | null;
}

export function extractTelegramUpdateId(payload: unknown): number | null {
    if (typeof payload !== "object" || payload === null || Array.isArray(payload)) {
        return null;
    }
    const candidate = (payload as TelegramUpdateWire).update_id;
    return isSafeInt(candidate) && candidate >= 0 ? candidate : null;
}

export function deriveTelegramWebhookSecret(botToken: string, publicOrigin: string): string {
    return Buffer.from(
        hkdfSync("sha256", botToken, publicOrigin, "plurnkbot-telegram-webhook-v1", 32),
    ).toString("base64url");
}

export function chunkTelegramMessage(
    text: string,
    maxLength: number = TELEGRAM_MAX_MESSAGE_LENGTH,
): readonly string[] {
    const trimmed = text.trim();
    if (trimmed.length === 0) {
        return [];
    }
    if (trimmed.length <= maxLength) {
        return [trimmed];
    }

    const chunks: string[] = [];
    let remaining = trimmed;
    while (remaining.length > maxLength) {
        const window = remaining.slice(0, maxLength);
        let splitAt = window.lastIndexOf("\n\n");
        if (splitAt < Math.floor(maxLength * 0.4)) {
            splitAt = window.lastIndexOf("\n");
        }
        if (splitAt < Math.floor(maxLength * 0.4)) {
            splitAt = window.lastIndexOf(" ");
        }
        if (splitAt <= 0) {
            splitAt = maxLength;
        }
        const piece = remaining.slice(0, splitAt).trim();
        if (piece.length > 0) {
            chunks.push(piece);
        }
        remaining = remaining.slice(splitAt).trim();
    }
    if (remaining.length > 0) {
        chunks.push(remaining);
    }
    return chunks;
}

function isSafeInt(value: unknown): value is number {
    return typeof value === "number" && Number.isSafeInteger(value);
}

const MIME_TYPE_PATTERN = /^[a-z0-9!#$&^_.+-]+\/[a-z0-9!#$&^_.+-]+$/u;

function normalizeMimeType(raw: unknown): string | null {
    if (typeof raw !== "string") return null;
    const essence = stripMimetypeParameters(raw);
    return MIME_TYPE_PATTERN.test(essence) ? essence : null;
}

function inferMimeTypeFromFileName(fileName: string | null): string | null {
    if (fileName === null) return null;
    return mimetypeForExtension(fileName);
}

function sanitizeMediaFileName(raw: unknown): string | null {
    if (typeof raw !== "string") return null;
    const stripped = raw
        .replaceAll("\\", "/")
        .split("/")
        .at(-1)
        ?.replace(/[\p{Cc}\p{Cf}]/gu, "")
        .trim();
    if (!stripped || stripped === "." || stripped === "..") return null;
    return stripped.slice(0, 180);
}

function defaultFileNameForMime(prefix: string, mimeType: string, fallbackExt: string): string {
    const ext = extensionForMimetype(mimeType) || fallbackExt;
    return `${prefix}${ext}`;
}

function extractMessageMedia(
    msg: TelegramMediaBearingWire | undefined,
): readonly TelegramMediaItem[] {
    if (!msg) return [];
    const items: TelegramMediaItem[] = [];

    if (Array.isArray(msg.photo) && msg.photo.length > 0) {
        const candidates: TelegramPhotoSizeWire[] = [];
        for (const item of msg.photo) {
            if (typeof item !== "object" || item === null) continue;
            const candidate = item as TelegramPhotoSizeWire;
            if (typeof candidate.file_id === "string" && candidate.file_id.trim().length > 0) {
                candidates.push(candidate);
            }
        }
        if (candidates.length > 0) {
            const withinLimit = candidates.filter(
                (c) =>
                    !isSafeInt(c.file_size) ||
                    (c.file_size > 0 && c.file_size <= TELEGRAM_MAX_FILE_DOWNLOAD_BYTES),
            );
            const chosen =
                withinLimit.length > 0 ? withinLimit[withinLimit.length - 1] : candidates[0];
            items.push({
                kind: "photo",
                fileId: (chosen.file_id as string).trim(),
                ...(typeof chosen.file_unique_id === "string" &&
                chosen.file_unique_id.trim().length > 0
                    ? { fileUniqueId: chosen.file_unique_id.trim() }
                    : {}),
                mimeType: "image/jpeg",
                fileName: "photo.jpg",
                ...(isSafeInt(chosen.file_size) && chosen.file_size >= 0
                    ? { sizeBytes: chosen.file_size }
                    : {}),
                ...(isSafeInt(chosen.width) && chosen.width > 0 ? { width: chosen.width } : {}),
                ...(isSafeInt(chosen.height) && chosen.height > 0 ? { height: chosen.height } : {}),
            });
        }
    }

    if (msg.voice && typeof msg.voice.file_id === "string" && msg.voice.file_id.trim().length > 0) {
        const mimeType = normalizeMimeType(msg.voice.mime_type) ?? "audio/ogg";
        items.push({
            kind: "voice",
            fileId: msg.voice.file_id.trim(),
            ...(typeof msg.voice.file_unique_id === "string" &&
            msg.voice.file_unique_id.trim().length > 0
                ? { fileUniqueId: msg.voice.file_unique_id.trim() }
                : {}),
            mimeType,
            fileName: defaultFileNameForMime("voice", mimeType, ".ogg"),
            ...(isSafeInt(msg.voice.file_size) && msg.voice.file_size >= 0
                ? { sizeBytes: msg.voice.file_size }
                : {}),
            ...(isSafeInt(msg.voice.duration) && msg.voice.duration >= 0
                ? { durationSec: msg.voice.duration }
                : {}),
        });
    }

    if (msg.audio && typeof msg.audio.file_id === "string" && msg.audio.file_id.trim().length > 0) {
        const sanitizedName = sanitizeMediaFileName(msg.audio.file_name);
        const mimeType =
            normalizeMimeType(msg.audio.mime_type) ??
            inferMimeTypeFromFileName(sanitizedName) ??
            "audio/mpeg";
        items.push({
            kind: "audio",
            fileId: msg.audio.file_id.trim(),
            ...(typeof msg.audio.file_unique_id === "string" &&
            msg.audio.file_unique_id.trim().length > 0
                ? { fileUniqueId: msg.audio.file_unique_id.trim() }
                : {}),
            mimeType,
            fileName: sanitizedName ?? defaultFileNameForMime("audio", mimeType, ".mp3"),
            ...(isSafeInt(msg.audio.file_size) && msg.audio.file_size >= 0
                ? { sizeBytes: msg.audio.file_size }
                : {}),
            ...(isSafeInt(msg.audio.duration) && msg.audio.duration >= 0
                ? { durationSec: msg.audio.duration }
                : {}),
        });
    }

    if (
        msg.document &&
        typeof msg.document.file_id === "string" &&
        msg.document.file_id.trim().length > 0
    ) {
        const sanitizedName = sanitizeMediaFileName(msg.document.file_name);
        const mimeType =
            normalizeMimeType(msg.document.mime_type) ??
            inferMimeTypeFromFileName(sanitizedName) ??
            "application/octet-stream";
        const kind: TelegramMediaKind = mimeType.startsWith("image/")
            ? "image"
            : mimeType.startsWith("audio/")
              ? "audio"
              : mimeType === "application/pdf"
                ? "pdf"
                : "document";
        items.push({
            kind,
            fileId: msg.document.file_id.trim(),
            ...(typeof msg.document.file_unique_id === "string" &&
            msg.document.file_unique_id.trim().length > 0
                ? { fileUniqueId: msg.document.file_unique_id.trim() }
                : {}),
            mimeType,
            fileName: sanitizedName ?? defaultFileNameForMime(kind, mimeType, ".bin"),
            ...(isSafeInt(msg.document.file_size) && msg.document.file_size >= 0
                ? { sizeBytes: msg.document.file_size }
                : {}),
        });
    }

    if (
        msg.sticker &&
        msg.sticker.is_animated !== true &&
        msg.sticker.is_video !== true &&
        typeof msg.sticker.file_id === "string" &&
        msg.sticker.file_id.trim().length > 0
    ) {
        items.push({
            kind: "sticker",
            fileId: msg.sticker.file_id.trim(),
            ...(typeof msg.sticker.file_unique_id === "string" &&
            msg.sticker.file_unique_id.trim().length > 0
                ? { fileUniqueId: msg.sticker.file_unique_id.trim() }
                : {}),
            mimeType: "image/webp",
            fileName: "sticker.webp",
            ...(isSafeInt(msg.sticker.file_size) && msg.sticker.file_size >= 0
                ? { sizeBytes: msg.sticker.file_size }
                : {}),
            ...(isSafeInt(msg.sticker.width) && msg.sticker.width > 0
                ? { width: msg.sticker.width }
                : {}),
            ...(isSafeInt(msg.sticker.height) && msg.sticker.height > 0
                ? { height: msg.sticker.height }
                : {}),
        });
    }

    return items;
}

function parseParticipant(user: TelegramUserWire | undefined): TelegramParticipant | null {
    if (!user || !isSafeInt(user.id) || user.id <= 0) {
        return null;
    }
    const first = typeof user.first_name === "string" ? user.first_name.trim() : "";
    const last = typeof user.last_name === "string" ? user.last_name.trim() : "";
    const combined = `${first} ${last}`.trim();
    const rawUsername = typeof user.username === "string" ? user.username.trim() : "";
    const username = rawUsername.length > 0 ? rawUsername.slice(0, 64) : null;
    const displayName = (combined || username || `Telegram User ${user.id}`).slice(0, 128);

    return {
        tgid: String(user.id),
        username,
        displayName,
        isBot: user.is_bot === true,
    };
}

function parseChatUsername(chat: TelegramChatWire | undefined): string | null {
    if (!chat || typeof chat.username !== "string") {
        return null;
    }
    const cleaned = chat.username.trim().replace(/^@+/u, "");
    return cleaned.length > 0 ? cleaned.slice(0, 64) : null;
}

function parseGroup(chat: TelegramChatWire | undefined): TelegramGroupProfile | null {
    if (!chat || !isSafeInt(chat.id)) {
        return null;
    }
    if (chat.type !== "group" && chat.type !== "supergroup") {
        return null;
    }
    const rawTitle = typeof chat.title === "string" ? chat.title.trim() : "";
    const title = (rawTitle || `Telegram Group ${chat.id}`).slice(0, 160);
    const username = parseChatUsername(chat);
    return {
        chatId: String(chat.id),
        title,
        ...(username !== null ? { username } : {}),
    };
}

function parseTopicThreadId(msg: TelegramMessageWire | undefined): number | null {
    if (!msg) return null;
    if (msg.is_topic_message === true && isSafeInt(msg.message_thread_id) && msg.message_thread_id > 0) {
        return msg.message_thread_id;
    }
    return null;
}

function normalizeTopicTitle(raw: unknown): string | null {
    if (typeof raw !== "string") return null;
    const trimmed = raw.trim();
    return trimmed.length > 0 ? trimmed.slice(0, 160) : null;
}

function serializeInlineKeyboard(
    keyboard: TelegramInlineKeyboard,
): Array<Array<Record<string, string>>> {
    return keyboard.map((row) =>
        row.map((button): Record<string, string> =>
            "url" in button
                ? { text: button.text, url: button.url }
                : { text: button.text, callback_data: button.callbackData },
        ),
    );
}

function isEntityParseError(status: number, description: string): boolean {
    const lower = description.toLowerCase();
    return status === 400 && (lower.includes("parse entities") || lower.includes("unsupported start tag"));
}

function mapMemberRole(member: TelegramChatMemberWire | undefined): TelegramChatRole | null {
    if (!member || typeof member.status !== "string") {
        return null;
    }
    switch (member.status) {
        case "creator":
        case "administrator":
            return "admin";
        case "member":
            return "member";
        case "restricted":
            return member.is_member === true ? "member" : null;
        default:
            return null;
    }
}

function analyzeGroupTriggers(
    rawText: string,
    rawEntities: unknown,
    botHandleLower: string,
): {
    readonly isMention: boolean;
    readonly isCommand: boolean;
    readonly strippedText: string;
} {
    if (!Array.isArray(rawEntities) || rawText.length === 0) {
        return { isMention: false, isCommand: false, strippedText: rawText.trim() };
    }

    const removalSpans: Array<{ readonly start: number; readonly end: number }> = [];
    const targetMention = `@${botHandleLower}`;
    let isMention = false;
    let isCommand = false;

    for (const item of rawEntities) {
        if (typeof item !== "object" || item === null) continue;
        const entity = item as TelegramEntityWire;
        if (
            !isSafeInt(entity.offset) ||
            !isSafeInt(entity.length) ||
            entity.offset < 0 ||
            entity.length <= 0 ||
            entity.offset + entity.length > rawText.length
        ) {
            continue;
        }
        const start = entity.offset;
        const end = entity.offset + entity.length;
        const tokenLower = rawText.slice(start, end).toLowerCase();

        if (entity.type === "mention" && tokenLower === targetMention) {
            isMention = true;
            removalSpans.push({ start, end });
        } else if (entity.type === "bot_command") {
            if (tokenLower.endsWith(targetMention)) {
                isMention = true;
                isCommand = true;
                removalSpans.push({ start: end - targetMention.length, end });
            } else if (start === 0 && !tokenLower.includes("@")) {
                isCommand = true;
            }
        }
    }

    if (removalSpans.length === 0) {
        return { isMention, isCommand, strippedText: rawText.trim() };
    }

    const sorted = removalSpans.toSorted((a, b) => a.start - b.start);
    let cursor = 0;
    let assembled = "";
    for (const span of sorted) {
        if (span.start < cursor) continue;
        assembled += rawText.slice(cursor, span.start);
        cursor = span.end;
    }
    assembled += rawText.slice(cursor);
    return {
        isMention,
        isCommand,
        strippedText: assembled.replace(/\s+/gu, " ").trim(),
    };
}

export async function fetchTelegramBotProfile(options: {
    readonly apiOrigin: string;
    readonly botToken: string;
    readonly fetchImpl?: typeof globalThis.fetch;
}): Promise<TelegramBotProfile> {
    const client = new TelegramClient({
        apiOrigin: options.apiOrigin,
        botToken: options.botToken,
        botHandle: "plurnkbot",
        ...(options.fetchImpl !== undefined ? { fetchImpl: options.fetchImpl } : {}),
    });
    return await client.getMe();
}

export default class TelegramClient implements TelegramTransport {
    readonly #apiOrigin: string;
    readonly #botToken: string;
    readonly #botHandleLower: string;
    readonly #webhookSecret: string | null;
    readonly #h2Pool: TelegramHttp2Pool | null;
    readonly #fetch: typeof globalThis.fetch;
    readonly #rateLimiter: TelegramRateLimiter;
    readonly #deleteBatchMs: number;
    readonly #deleteBatches = new Map<string, PendingDeleteBatch>();
    readonly #webhookReplyContext = new AsyncLocalStorage<WebhookReplySlot>();

    constructor(options: TelegramClientOptions) {
        this.#apiOrigin = options.apiOrigin.replace(/\/+$/u, "");
        this.#botToken = options.botToken;
        this.#botHandleLower = options.botHandle.toLowerCase();
        this.#webhookSecret =
            typeof options.publicOrigin === "string" && options.publicOrigin.length > 0
                ? deriveTelegramWebhookSecret(options.botToken, options.publicOrigin)
                : null;
        if (
            options.fetchImpl === undefined &&
            (options.http2 ?? true) &&
            this.#apiOrigin.startsWith("https://")
        ) {
            this.#h2Pool = new TelegramHttp2Pool(this.#apiOrigin, options.http2Options);
            this.#fetch = this.#h2Pool.fetch;
        } else {
            this.#h2Pool = null;
            this.#fetch = options.fetchImpl ?? globalThis.fetch;
        }
        this.#rateLimiter = new TelegramRateLimiter(options.rateLimit);
        this.#deleteBatchMs = Math.max(0, options.deleteBatchMs ?? DEFAULT_DELETE_BATCH_MS);
    }

    get http2SessionCount(): number {
        return this.#h2Pool?.sessionCount ?? 0;
    }

    get rateLimiter(): TelegramRateLimiter {
        return this.#rateLimiter;
    }

    async close(): Promise<void> {
        const pendingFlushes: Promise<void>[] = [];
        for (const chatId of [...this.#deleteBatches.keys()]) {
            pendingFlushes.push(this.#flushDeleteBatch(chatId));
        }
        if (pendingFlushes.length > 0) {
            await Promise.allSettled(pendingFlushes);
        }
        this.#h2Pool?.close();
    }

    async runWithWebhookReplySlot<T>(
        fn: () => Promise<T>,
        waitMs = 0,
    ): Promise<{ readonly value: T; readonly webhookReply: Record<string, unknown> | null }> {
        const slot: WebhookReplySlot = {
            payload: null,
            closed: false,
            notify: null,
        };
        try {
            const value = await this.#webhookReplyContext.run(slot, fn);
            if (slot.payload === null && waitMs > 0) {
                await new Promise<void>((resolve) => {
                    const timer = setTimeout(() => {
                        slot.notify = null;
                        resolve();
                    }, waitMs);
                    timer.unref();
                    slot.notify = () => {
                        clearTimeout(timer);
                        slot.notify = null;
                        resolve();
                    };
                });
            }
            slot.closed = true;
            return { value, webhookReply: slot.payload };
        } finally {
            slot.closed = true;
            slot.notify = null;
        }
    }

    #tryPiggybackWebhookCall(method: string, body: Record<string, unknown>): boolean {
        const slot = this.#webhookReplyContext.getStore();
        if (slot === undefined || slot.closed || slot.payload !== null) {
            return false;
        }
        slot.payload = { method, ...body };
        slot.notify?.();
        return true;
    }

    get webhookSecret(): string {
        if (this.#webhookSecret === null) {
            throw new Error(
                "Webhook secret is unavailable because publicOrigin was not configured.",
            );
        }
        return this.#webhookSecret;
    }

    verifyWebhookSecret(suppliedToken: string | undefined): void {
        if (this.#webhookSecret === null) {
            throw new HttpError(
                503,
                "webhook-unconfigured",
                "Service Unavailable",
                "Telegram webhook ingress is not configured on this instance.",
            );
        }
        const candidate = suppliedToken ?? "";
        const expectedBytes = Buffer.from(this.#webhookSecret, "utf8");
        const candidateBytes = Buffer.from(candidate, "utf8");
        if (
            expectedBytes.byteLength !== candidateBytes.byteLength ||
            !timingSafeEqual(expectedBytes, candidateBytes)
        ) {
            throw new HttpError(
                401,
                "unauthorized-webhook",
                "Unauthorized",
                "Missing or invalid Telegram webhook secret token.",
            );
        }
    }

    async registerWebhook(webhookUrl: string): Promise<void> {
        await this.#callApi<boolean>("setWebhook", {
            url: webhookUrl,
            secret_token: this.webhookSecret,
            allowed_updates: TELEGRAM_ALLOWED_UPDATES,
        });
    }

    async deleteWebhook(dropPendingUpdates = false): Promise<void> {
        await this.#callApi<boolean>("deleteWebhook", {
            drop_pending_updates: dropPendingUpdates,
        });
    }

    async getMe(): Promise<TelegramBotProfile> {
        const user = await this.#callApi<TelegramUserWire>("getMe", {});
        if (
            !user ||
            !isSafeInt(user.id) ||
            typeof user.username !== "string" ||
            user.username.trim().length === 0
        ) {
            throw new Error("Telegram Bot API getMe returned an incomplete bot profile.");
        }
        return {
            id: String(user.id),
            username: user.username.trim(),
            firstName:
                typeof user.first_name === "string" && user.first_name.trim().length > 0
                    ? user.first_name.trim()
                    : user.username.trim(),
            ...(typeof user.can_read_all_group_messages === "boolean"
                ? { canReadAllGroupMessages: user.can_read_all_group_messages }
                : {}),
        };
    }

    async getUpdates(options: TelegramGetUpdatesOptions = {}): Promise<readonly unknown[]> {
        const body: Record<string, unknown> = {
            timeout: options.timeoutSec ?? 30,
            allowed_updates: TELEGRAM_ALLOWED_UPDATES,
            ...(options.offset !== undefined ? { offset: options.offset } : {}),
            ...(options.limit !== undefined ? { limit: options.limit } : {}),
        };
        const result = await this.#callApi<readonly unknown[]>(
            "getUpdates",
            body,
            options.signal,
        );
        return Array.isArray(result) ? result : [];
    }

    async registerCommands(
        commands: readonly TelegramBotCommand[],
        scope: TelegramCommandScope = { type: "all_private_chats" },
    ): Promise<void> {
        await this.#callApi<boolean>("setMyCommands", {
            commands: commands.map((c) => ({ command: c.command, description: c.description })),
            scope,
        });
    }

    parseUpdate(payload: unknown): readonly TelegramInboundEvent[] {
        if (typeof payload !== "object" || payload === null || Array.isArray(payload)) {
            throw new HttpError(
                400,
                "invalid-webhook-payload",
                "Bad Request",
                "Telegram webhook body must be a JSON object.",
            );
        }

        const update = payload as TelegramUpdateWire;
        const events: TelegramInboundEvent[] = [];

        if (update.my_chat_member) {
            const group = parseGroup(update.my_chat_member.chat);
            if (group !== null) {
                const nextRole = mapMemberRole(update.my_chat_member.new_chat_member);
                if (nextRole !== null) {
                    const actor = parseParticipant(update.my_chat_member.from);
                    const prevRole =
                        update.my_chat_member.old_chat_member !== undefined
                            ? mapMemberRole(update.my_chat_member.old_chat_member)
                            : undefined;
                    events.push({
                        kind: "bot_group_joined",
                        group,
                        actor: actor !== null && !actor.isBot ? actor : null,
                        botRole: nextRole,
                        ...(prevRole !== undefined ? { previousBotRole: prevRole } : {}),
                    });
                } else {
                    events.push({
                        kind: "bot_group_left",
                        chatId: group.chatId,
                    });
                }
            }
        }

        if (update.chat_member) {
            const group = parseGroup(update.chat_member.chat);
            const target = parseParticipant(update.chat_member.new_chat_member?.user);
            if (group !== null && target !== null && !target.isBot) {
                events.push({
                    kind: "member_updated",
                    group,
                    member: target,
                    role: mapMemberRole(update.chat_member.new_chat_member),
                });
            }
        }

        if (update.callback_query) {
            const cq = update.callback_query;
            const from = parseParticipant(cq.from);
            if (
                typeof cq.id === "string" &&
                cq.id.length > 0 &&
                from !== null &&
                !from.isBot &&
                typeof cq.data === "string" &&
                cq.data.length > 0
            ) {
                const msg = cq.message;
                const chatId = msg?.chat && isSafeInt(msg.chat.id) ? String(msg.chat.id) : null;
                const chatUsername = parseChatUsername(msg?.chat);
                const messageId = msg && isSafeInt(msg.message_id) ? String(msg.message_id) : null;
                const inlineMessageId =
                    typeof cq.inline_message_id === "string" && cq.inline_message_id.length > 0
                        ? cq.inline_message_id
                        : null;
                events.push({
                    kind: "callback_query",
                    callbackQueryId: cq.id,
                    from,
                    chatId,
                    ...(chatUsername !== null ? { chatUsername } : {}),
                    messageId,
                    ...(inlineMessageId !== null ? { inlineMessageId } : {}),
                    threadId: parseTopicThreadId(msg),
                    data: cq.data,
                });
            }
        }

        if (update.inline_query) {
            const iq = update.inline_query;
            const from = parseParticipant(iq.from);
            if (typeof iq.id === "string" && iq.id.length > 0 && from !== null && !from.isBot) {
                const rawChatType = iq.chat_type;
                const chatType: TelegramInlineChatType | null =
                    rawChatType === "sender" ||
                    rawChatType === "private" ||
                    rawChatType === "group" ||
                    rawChatType === "supergroup" ||
                    rawChatType === "channel"
                        ? rawChatType
                        : null;
                events.push({
                    kind: "inline_query",
                    inlineQueryId: iq.id,
                    from,
                    query: typeof iq.query === "string" ? iq.query : "",
                    offset: typeof iq.offset === "string" ? iq.offset : "",
                    chatType,
                });
            }
        }

        if (update.chosen_inline_result) {
            const chosen = update.chosen_inline_result;
            const from = parseParticipant(chosen.from);
            if (
                typeof chosen.result_id === "string" &&
                chosen.result_id.length > 0 &&
                from !== null &&
                !from.isBot
            ) {
                const inlineMessageId =
                    typeof chosen.inline_message_id === "string" &&
                    chosen.inline_message_id.trim().length > 0
                        ? chosen.inline_message_id.trim()
                        : null;
                events.push({
                    kind: "chosen_inline_result",
                    resultId: chosen.result_id,
                    from,
                    inlineMessageId,
                    query: typeof chosen.query === "string" ? chosen.query : "",
                });
            }
        }

        if (update.message) {
            const msg = update.message;
            if (msg.chat && isSafeInt(msg.chat.id) && isSafeInt(msg.migrate_to_chat_id)) {
                events.push({
                    kind: "group_migrated",
                    oldChatId: String(msg.chat.id),
                    newChatId: String(msg.migrate_to_chat_id),
                });
                return events;
            }

            const groupForService = parseGroup(msg.chat);
            if (
                groupForService !== null &&
                isSafeInt(msg.message_thread_id) &&
                msg.message_thread_id > 0
            ) {
                const createdTitle = normalizeTopicTitle(msg.forum_topic_created?.name);
                const editedTitle = normalizeTopicTitle(msg.forum_topic_edited?.name);
                if (createdTitle !== null) {
                    events.push({
                        kind: "topic_updated",
                        group: groupForService,
                        threadId: msg.message_thread_id,
                        title: createdTitle,
                        closed: false,
                    });
                } else if (editedTitle !== null) {
                    events.push({
                        kind: "topic_updated",
                        group: groupForService,
                        threadId: msg.message_thread_id,
                        title: editedTitle,
                    });
                } else if (msg.forum_topic_closed !== undefined) {
                    events.push({
                        kind: "topic_updated",
                        group: groupForService,
                        threadId: msg.message_thread_id,
                        closed: true,
                    });
                } else if (msg.forum_topic_reopened !== undefined) {
                    events.push({
                        kind: "topic_updated",
                        group: groupForService,
                        threadId: msg.message_thread_id,
                        closed: false,
                    });
                }
            }

            const sender = parseParticipant(msg.from);
            const dateSec = isSafeInt(msg.date) ? msg.date : Math.floor(Date.now() / 1000);
            if (sender !== null && !sender.isBot && msg.chat && isSafeInt(msg.chat.id)) {
                const rawText =
                    typeof msg.text === "string"
                        ? msg.text
                        : typeof msg.caption === "string"
                          ? msg.caption
                          : "";

                const media = extractMessageMedia(msg);

                if (msg.chat.type === "private") {
                    if ((rawText.trim().length > 0 || media.length > 0) && isSafeInt(msg.message_id)) {
                        const replyToMessageId = isSafeInt(msg.reply_to_message?.message_id)
                            ? String(msg.reply_to_message.message_id)
                            : null;
                        const replyToSender = parseParticipant(msg.reply_to_message?.from);
                        const replyToMedia = extractMessageMedia(msg.reply_to_message);
                        events.push({
                            kind: "direct_message",
                            chatId: String(msg.chat.id),
                            sender,
                            messageId: String(msg.message_id),
                            ...(replyToMessageId !== null ? { replyToMessageId } : {}),
                            ...(replyToSender !== null ? { replyToSender } : {}),
                            dateSec,
                            text: rawText.trim(),
                            ...(media.length > 0 ? { media } : {}),
                            ...(replyToMedia.length > 0 ? { replyToMedia } : {}),
                        });
                    }
                } else {
                    const group = parseGroup(msg.chat);
                    if (
                        group !== null &&
                        isSafeInt(msg.message_id) &&
                        (rawText.trim().length > 0 || media.length > 0)
                    ) {
                        const rawEntities =
                            typeof msg.text === "string" ? msg.entities : msg.caption_entities;
                        const { isMention, isCommand, strippedText } = analyzeGroupTriggers(
                            rawText,
                            rawEntities,
                            this.#botHandleLower,
                        );
                        const threadId = parseTopicThreadId(msg);
                        const topicTitle = normalizeTopicTitle(
                            msg.reply_to_message?.forum_topic_created?.name,
                        );
                        // Telegram attaches an implicit reply_to_message pointing to the topic's root
                        // forum_topic_created message on every non-reply message inside a forum topic.
                        const isImplicitTopicRootReply =
                            msg.reply_to_message !== undefined &&
                            (msg.reply_to_message.forum_topic_created !== undefined ||
                                (threadId !== null && msg.reply_to_message.message_id === threadId));
                        const explicitReply = isImplicitTopicRootReply
                            ? undefined
                            : msg.reply_to_message;
                        const replyFrom = explicitReply?.from;
                        const replyUsername =
                            typeof replyFrom?.username === "string"
                                ? replyFrom.username.trim().toLowerCase()
                                : "";
                        const isReplyToBot =
                            replyFrom?.is_bot === true && replyUsername === this.#botHandleLower;
                        const replyToMessageId = isSafeInt(explicitReply?.message_id)
                            ? String(explicitReply.message_id)
                            : null;
                        const replyToSender = parseParticipant(replyFrom);
                        const replyToMedia = extractMessageMedia(explicitReply);

                        events.push({
                            kind: "group_message",
                            group,
                            sender,
                            messageId: String(msg.message_id),
                            threadId,
                            topicTitle,
                            replyToMessageId,
                            ...(replyToSender !== null ? { replyToSender } : {}),
                            dateSec,
                            rawText: rawText.trim(),
                            isMention,
                            isReplyToBot,
                            isCommand,
                            promptText: strippedText,
                            ...(media.length > 0 ? { media } : {}),
                            ...(replyToMedia.length > 0 ? { replyToMedia } : {}),
                        });
                    }
                }
            }
        }

        return events;
    }

    async getChatMember(chatId: string, tgid: string): Promise<TelegramChatRole | null> {
        if (!/^[1-9]\d{0,19}$/u.test(tgid)) {
            return null;
        }
        const userId = Number(tgid);
        if (!Number.isSafeInteger(userId) || userId <= 0) {
            return null;
        }
        const response = await this.#postRaw<TelegramChatMemberWire>("getChatMember", {
            chat_id: chatId,
            user_id: userId,
        });
        if (!response.ok) {
            const lower = response.description.toLowerCase();
            if (
                response.status === 400 &&
                ABSENT_MEMBER_DESCRIPTIONS.some((marker) => lower.includes(marker))
            ) {
                return null;
            }
            throw new Error(
                `Telegram Bot API getChatMember failed (HTTP ${response.status}): ${response.description}`,
            );
        }
        return mapMemberRole(response.result);
    }

    async listChatAdministrators(chatId: string): Promise<readonly TelegramParticipant[]> {
        const entries = await this.#callApi<readonly TelegramChatMemberWire[]>(
            "getChatAdministrators",
            { chat_id: chatId },
        );
        if (!Array.isArray(entries)) {
            return [];
        }
        const admins: TelegramParticipant[] = [];
        for (const entry of entries) {
            if (mapMemberRole(entry) !== "admin") continue;
            const participant = parseParticipant(entry.user);
            if (participant !== null && !participant.isBot) {
                admins.push(participant);
            }
        }
        return admins;
    }

    async sendMessage(
        chatId: string,
        text: string,
        options?: TelegramSendOptions,
    ): Promise<string | null> {
        const format = options?.format ?? "plain";
        const chunkBudget =
            format === "markdown" ? TELEGRAM_MARKDOWN_CHUNK_LENGTH : TELEGRAM_MAX_MESSAGE_LENGTH;
        const chunks = chunkTelegramMessage(text, chunkBudget);
        const replyMessageId =
            options?.replyToMessageId !== undefined && /^\d+$/u.test(options.replyToMessageId)
                ? Number(options.replyToMessageId)
                : null;
        const threadId =
            options?.threadId !== undefined && isSafeInt(options.threadId) && options.threadId > 0
                ? options.threadId
                : null;

        const priority = options?.priority;
        let firstMessageId: string | null = null;
        for (let i = 0; i < chunks.length; i += 1) {
            const rawChunk = chunks[i];
            const isLast = i === chunks.length - 1;
            const baseBody: Record<string, unknown> = {
                chat_id: chatId,
                link_preview_options: { is_disabled: true },
                ...(threadId !== null ? { message_thread_id: threadId } : {}),
                ...(i === 0 && replyMessageId !== null && Number.isSafeInteger(replyMessageId)
                    ? {
                          reply_parameters: {
                              message_id: replyMessageId,
                              allow_sending_without_reply: true,
                          },
                      }
                    : {}),
                ...(isLast && options?.inlineKeyboard !== undefined
                    ? {
                          reply_markup: {
                              inline_keyboard: serializeInlineKeyboard(options.inlineKeyboard),
                          },
                      }
                    : {}),
            };

            let sent: { readonly message_id?: unknown };
            if (format === "html" || format === "markdown") {
                const html = format === "markdown" ? markdownToTelegramHtml(rawChunk) : rawChunk;
                if (html.length <= TELEGRAM_MAX_MESSAGE_LENGTH) {
                    const attempt = await this.#postRaw<{ readonly message_id?: unknown }>(
                        "sendMessage",
                        { ...baseBody, text: html, parse_mode: "HTML" },
                        undefined,
                        priority,
                    );
                    if (attempt.ok) {
                        sent = attempt.result;
                    } else if (isEntityParseError(attempt.status, attempt.description)) {
                        sent = await this.#callApi<{ readonly message_id?: unknown }>(
                            "sendMessage",
                            { ...baseBody, text: rawChunk },
                            undefined,
                            priority,
                        );
                    } else {
                        throw new Error(
                            `Telegram Bot API sendMessage failed (HTTP ${attempt.status}): ${attempt.description}`,
                        );
                    }
                } else {
                    sent = await this.#callApi<{ readonly message_id?: unknown }>(
                        "sendMessage",
                        { ...baseBody, text: rawChunk },
                        undefined,
                        priority,
                    );
                }
            } else {
                sent = await this.#callApi<{ readonly message_id?: unknown }>(
                    "sendMessage",
                    { ...baseBody, text: rawChunk },
                    undefined,
                    priority,
                );
            }

            if (i === 0 && typeof sent === "object" && sent !== null && isSafeInt(sent.message_id)) {
                firstMessageId = String(sent.message_id);
            }
        }
        return firstMessageId;
    }

    async editMessageText(
        chatId: string,
        messageId: string,
        text: string,
        options?: TelegramEditOptions,
    ): Promise<void> {
        if (!/^\d+$/u.test(messageId)) {
            throw new HttpError(400, "invalid-message-id", "Bad Request", "Invalid Telegram messageId.");
        }
        const format = options?.format ?? "plain";
        const baseBody: Record<string, unknown> = {
            chat_id: chatId,
            message_id: Number(messageId),
            link_preview_options: { is_disabled: true },
            ...(options?.inlineKeyboard !== undefined
                ? {
                      reply_markup: {
                          inline_keyboard: serializeInlineKeyboard(options.inlineKeyboard),
                      },
                  }
                : {}),
        };
        if (format === "html" || format === "markdown") {
            const html = format === "markdown" ? markdownToTelegramHtml(text) : text;
            const attempt = await this.#postRaw<unknown>("editMessageText", {
                ...baseBody,
                text: html.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH),
                parse_mode: "HTML",
            });
            if (attempt.ok) return;
            if (attempt.status === 400 && attempt.description.toLowerCase().includes("message is not modified")) {
                return;
            }
            if (isEntityParseError(attempt.status, attempt.description)) {
                await this.#callApi<unknown>("editMessageText", {
                    ...baseBody,
                    text: text.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH),
                });
                return;
            }
            throw new Error(
                `Telegram Bot API editMessageText failed (HTTP ${attempt.status}): ${attempt.description}`,
            );
        }
        const outcome = await this.#postRaw<unknown>("editMessageText", {
            ...baseBody,
            text: text.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH),
        });
        if (
            !outcome.ok &&
            !(outcome.status === 400 && outcome.description.toLowerCase().includes("message is not modified"))
        ) {
            throw new Error(
                `Telegram Bot API editMessageText failed (HTTP ${outcome.status}): ${outcome.description}`,
            );
        }
    }

    async editInlineMessageText(
        inlineMessageId: string,
        text: string,
        options?: TelegramEditOptions,
    ): Promise<void> {
        const trimmedId = inlineMessageId.trim();
        if (trimmedId.length === 0) {
            throw new HttpError(
                400,
                "invalid-inline-message-id",
                "Bad Request",
                "Telegram inline_message_id is required.",
            );
        }
        const format = options?.format ?? "plain";
        const baseBody: Record<string, unknown> = {
            inline_message_id: trimmedId,
            link_preview_options: { is_disabled: true },
            ...(options?.inlineKeyboard !== undefined
                ? {
                      reply_markup: {
                          inline_keyboard: serializeInlineKeyboard(options.inlineKeyboard),
                      },
                  }
                : {}),
        };
        if (format === "html" || format === "markdown") {
            const html =
                format === "markdown"
                    ? fitMarkdownForTelegramHtml(text, TELEGRAM_MAX_MESSAGE_LENGTH).html
                    : text.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH);
            const attempt = await this.#postRaw<unknown>("editMessageText", {
                ...baseBody,
                text: html,
                parse_mode: "HTML",
            });
            if (attempt.ok) return;
            if (
                attempt.status === 400 &&
                attempt.description.toLowerCase().includes("message is not modified")
            ) {
                return;
            }
            if (isEntityParseError(attempt.status, attempt.description)) {
                await this.#callApi<unknown>("editMessageText", {
                    ...baseBody,
                    text: text.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH),
                });
                return;
            }
            throw new Error(
                `Telegram Bot API editMessageText failed (HTTP ${attempt.status}): ${attempt.description}`,
            );
        }
        const outcome = await this.#postRaw<unknown>("editMessageText", {
            ...baseBody,
            text: text.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH),
        });
        if (
            !outcome.ok &&
            !(
                outcome.status === 400 &&
                outcome.description.toLowerCase().includes("message is not modified")
            )
        ) {
            throw new Error(
                `Telegram Bot API editMessageText failed (HTTP ${outcome.status}): ${outcome.description}`,
            );
        }
    }

    async answerCallbackQuery(
        callbackQueryId: string,
        options?: TelegramCallbackAnswerOptions,
    ): Promise<void> {
        const body: Record<string, unknown> = {
            callback_query_id: callbackQueryId,
            ...(options?.text !== undefined ? { text: options.text.slice(0, 200) } : {}),
            ...(options?.showAlert === true ? { show_alert: true } : {}),
        };
        if (this.#tryPiggybackWebhookCall("answerCallbackQuery", body)) {
            return;
        }
        await this.#postRaw<boolean>("answerCallbackQuery", body);
    }

    async answerInlineQuery(
        inlineQueryId: string,
        results: readonly TelegramInlineQueryResultArticle[],
        options?: TelegramInlineQueryAnswerOptions,
    ): Promise<void> {
        const trimmedId = inlineQueryId.trim();
        if (trimmedId.length === 0) {
            return;
        }
        const serializedResults = results.map((item) => {
            const format = item.format ?? "plain";
            const inputContent: Record<string, unknown> =
                format === "markdown"
                    ? {
                          message_text: fitMarkdownForTelegramHtml(
                              item.messageText,
                              TELEGRAM_MAX_MESSAGE_LENGTH,
                          ).html,
                          parse_mode: "HTML",
                          link_preview_options: { is_disabled: true },
                      }
                    : format === "html"
                      ? {
                            message_text: item.messageText.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH),
                            parse_mode: "HTML",
                            link_preview_options: { is_disabled: true },
                        }
                      : {
                            message_text: item.messageText.slice(0, TELEGRAM_MAX_MESSAGE_LENGTH),
                            link_preview_options: { is_disabled: true },
                        };
            return {
                type: "article",
                id: item.id.slice(0, 64),
                title: item.title.slice(0, 128),
                ...(item.description !== undefined && item.description.length > 0
                    ? { description: item.description.slice(0, 256) }
                    : {}),
                input_message_content: inputContent,
                ...(item.inlineKeyboard !== undefined
                    ? {
                          reply_markup: {
                              inline_keyboard: serializeInlineKeyboard(item.inlineKeyboard),
                          },
                      }
                    : {}),
            };
        });
        const body: Record<string, unknown> = {
            inline_query_id: trimmedId,
            results: serializedResults,
            cache_time:
                options?.cacheTimeSec !== undefined &&
                Number.isSafeInteger(options.cacheTimeSec) &&
                options.cacheTimeSec >= 0
                    ? options.cacheTimeSec
                    : 0,
            is_personal: options?.isPersonal ?? true,
            ...(options?.button !== undefined
                ? {
                      button: {
                          text: options.button.text.slice(0, 64),
                          start_parameter: options.button.startParameter.slice(0, 64),
                      },
                  }
                : {}),
        };
        const outcome = await this.#postRaw<boolean>("answerInlineQuery", body);
        if (
            !outcome.ok &&
            !(
                outcome.status === 400 &&
                (outcome.description.toLowerCase().includes("query is too old") ||
                    outcome.description.toLowerCase().includes("query_id_invalid"))
            )
        ) {
            throw new Error(
                `Telegram Bot API answerInlineQuery failed (HTTP ${outcome.status}): ${outcome.description}`,
            );
        }
    }

    async sendChatAction(
        chatId: string,
        action: "typing",
        options?: TelegramChatActionOptions,
    ): Promise<void> {
        const threadId =
            options?.threadId !== undefined && isSafeInt(options.threadId) && options.threadId > 0
                ? options.threadId
                : null;
        const body: Record<string, unknown> = {
            chat_id: chatId,
            action,
            ...(threadId !== null ? { message_thread_id: threadId } : {}),
        };
        if (this.#tryPiggybackWebhookCall("sendChatAction", body)) {
            return;
        }
        await this.#postRaw<boolean>("sendChatAction", body);
    }

    async setMessageReaction(
        chatId: string,
        messageId: string,
        emoji: string,
        options?: TelegramReactionOptions,
    ): Promise<void> {
        if (!/^\d+$/u.test(messageId)) {
            throw new HttpError(400, "invalid-message-id", "Bad Request", "Invalid Telegram messageId.");
        }
        await this.#callApi<boolean>(
            "setMessageReaction",
            {
                chat_id: chatId,
                message_id: Number(messageId),
                reaction: [{ type: "emoji", emoji }],
            },
            undefined,
            options?.cosmetic === true ? "p2" : "p1",
        );
    }

    async deleteMessage(chatId: string, messageId: string): Promise<void> {
        if (!/^[1-9]\d*$/u.test(messageId)) {
            throw new HttpError(
                400,
                "invalid-message-id",
                "Bad Request",
                "Invalid Telegram messageId.",
            );
        }
        const numericId = Number(messageId);
        if (!Number.isSafeInteger(numericId) || numericId <= 0) {
            throw new HttpError(
                400,
                "invalid-message-id",
                "Bad Request",
                "Invalid Telegram messageId.",
            );
        }
        if (this.#deleteBatchMs <= 0) {
            await this.#callApi<boolean>("deleteMessage", {
                chat_id: chatId,
                message_id: numericId,
            });
            return;
        }

        let batch = this.#deleteBatches.get(chatId);
        if (batch === undefined) {
            batch = { ids: new Set(), waiters: [], timer: null };
            this.#deleteBatches.set(chatId, batch);
        }
        batch.ids.add(numericId);
        const promise = new Promise<void>((resolve, reject) => {
            batch.waiters.push({ resolve, reject });
        });
        if (batch.ids.size >= MAX_DELETE_MESSAGES_PER_BATCH) {
            void this.#flushDeleteBatch(chatId);
        } else if (batch.timer === null) {
            batch.timer = setTimeout(() => {
                void this.#flushDeleteBatch(chatId);
            }, this.#deleteBatchMs);
            batch.timer.unref();
        }
        await promise;
    }

    async deleteMessages(chatId: string, messageIds: readonly string[]): Promise<void> {
        const numericIds: number[] = [];
        const seen = new Set<number>();
        for (const rawId of messageIds) {
            const trimmed = rawId.trim();
            if (!/^[1-9]\d*$/u.test(trimmed)) {
                throw new HttpError(
                    400,
                    "invalid-message-id",
                    "Bad Request",
                    `Invalid Telegram messageId '${rawId}'.`,
                );
            }
            const parsed = Number(trimmed);
            if (!Number.isSafeInteger(parsed) || parsed <= 0) {
                throw new HttpError(
                    400,
                    "invalid-message-id",
                    "Bad Request",
                    `Invalid Telegram messageId '${rawId}'.`,
                );
            }
            if (!seen.has(parsed)) {
                seen.add(parsed);
                numericIds.push(parsed);
            }
        }
        if (numericIds.length === 0) return;
        if (numericIds.length === 1) {
            await this.#callApi<boolean>("deleteMessage", {
                chat_id: chatId,
                message_id: numericIds[0],
            });
            return;
        }
        for (let i = 0; i < numericIds.length; i += MAX_DELETE_MESSAGES_PER_BATCH) {
            const chunk = numericIds.slice(i, i + MAX_DELETE_MESSAGES_PER_BATCH);
            await this.#callApi<boolean>("deleteMessages", {
                chat_id: chatId,
                message_ids: chunk,
            });
        }
    }

    async #flushDeleteBatch(chatId: string): Promise<void> {
        const batch = this.#deleteBatches.get(chatId);
        if (batch === undefined) return;
        this.#deleteBatches.delete(chatId);
        if (batch.timer !== null) {
            clearTimeout(batch.timer);
            batch.timer = null;
        }
        const ids = [...batch.ids];
        if (ids.length === 0) {
            for (const w of batch.waiters) w.resolve();
            return;
        }
        try {
            if (ids.length === 1) {
                await this.#callApi<boolean>("deleteMessage", {
                    chat_id: chatId,
                    message_id: ids[0],
                });
            } else {
                await this.#callApi<boolean>("deleteMessages", {
                    chat_id: chatId,
                    message_ids: ids,
                });
            }
            for (const w of batch.waiters) {
                w.resolve();
            }
        } catch (error) {
            for (const w of batch.waiters) {
                w.reject(error);
            }
        }
    }

    async downloadFile(
        fileId: string,
        options?: TelegramDownloadOptions,
    ): Promise<TelegramDownloadedFile> {
        const trimmedId = fileId.trim();
        if (trimmedId.length === 0) {
            throw new HttpError(400, "invalid-file-id", "Bad Request", "Telegram file_id is required.");
        }
        const rawMax = options?.maxBytes ?? DEFAULT_MAX_MEDIA_BYTES;
        const maxBytes = Math.min(
            Math.max(1, Number.isSafeInteger(rawMax) ? rawMax : DEFAULT_MAX_MEDIA_BYTES),
            TELEGRAM_MAX_FILE_DOWNLOAD_BYTES,
        );
        const fileInfo = await this.#callApi<TelegramFileWire>(
            "getFile",
            { file_id: trimmedId },
            options?.signal,
        );
        if (
            !fileInfo ||
            typeof fileInfo.file_path !== "string" ||
            fileInfo.file_path.trim().length === 0
        ) {
            throw new Error("Telegram Bot API getFile returned no downloadable file_path.");
        }
        const filePath = fileInfo.file_path.trim();
        if (filePath.startsWith("/") || filePath.includes("://")) {
            throw new Error("Telegram Bot API getFile returned an invalid file_path.");
        }
        const segments = filePath.split("/");
        if (segments.some((seg) => seg.length === 0 || seg === "." || seg === "..")) {
            throw new Error("Telegram Bot API getFile returned an unsafe file_path.");
        }
        if (isSafeInt(fileInfo.file_size) && fileInfo.file_size > maxBytes) {
            throw new HttpError(
                413,
                "media-too-large",
                "Payload Too Large",
                `Telegram media (${fileInfo.file_size} bytes) exceeds limit of ${maxBytes} bytes.`,
            );
        }

        const encodedPath = segments.map((seg) => encodeURIComponent(seg)).join("/");
        const endpoint = `${this.#apiOrigin}/file/bot${this.#botToken}/${encodedPath}`;
        let response: Response;
        try {
            response = await this.#fetch(endpoint, {
                method: "GET",
                ...(options?.signal !== undefined ? { signal: options.signal } : {}),
            });
        } catch (error) {
            if (options?.signal?.aborted) {
                throw error;
            }
            const detail = error instanceof Error ? this.#redact(error.message) : "network failure";
            throw new Error(`Telegram file download failed: ${detail}`);
        }

        if (!response.ok) {
            throw new Error(`Telegram file download failed (HTTP ${response.status}).`);
        }

        const declaredLength = response.headers.get("content-length");
        if (declaredLength !== null && /^\d+$/u.test(declaredLength)) {
            const parsedLength = Number(declaredLength);
            if (Number.isSafeInteger(parsedLength) && parsedLength > maxBytes) {
                await response.body?.cancel().catch(() => undefined);
                throw new HttpError(
                    413,
                    "media-too-large",
                    "Payload Too Large",
                    `Telegram media (${parsedLength} bytes) exceeds limit of ${maxBytes} bytes.`,
                );
            }
        }

        let bytes: Uint8Array;
        if (response.body !== null) {
            const reader = response.body.getReader();
            const chunks: Uint8Array[] = [];
            let total = 0;
            try {
                while (true) {
                    const { done, value } = await reader.read();
                    if (done) break;
                    if (value === undefined || value.byteLength === 0) continue;
                    total += value.byteLength;
                    if (total > maxBytes) {
                        await reader.cancel().catch(() => undefined);
                        throw new HttpError(
                            413,
                            "media-too-large",
                            "Payload Too Large",
                            `Telegram media exceeds limit of ${maxBytes} bytes.`,
                        );
                    }
                    chunks.push(value);
                }
            } finally {
                reader.releaseLock();
            }
            const merged = Buffer.concat(chunks, total);
            bytes = new Uint8Array(merged.buffer, merged.byteOffset, merged.byteLength);
        } else {
            const raw = new Uint8Array(await response.arrayBuffer());
            if (raw.byteLength > maxBytes) {
                throw new HttpError(
                    413,
                    "media-too-large",
                    "Payload Too Large",
                    `Telegram media (${raw.byteLength} bytes) exceeds limit of ${maxBytes} bytes.`,
                );
            }
            bytes = raw;
        }

        return {
            bytes,
            filePath,
            sizeBytes: bytes.byteLength,
        };
    }

    #redact(message: string): string {
        return this.#botToken.length > 0
            ? message.replaceAll(this.#botToken, "[REDACTED]")
            : message;
    }

    async #postRaw<T>(
        method: string,
        body: Record<string, unknown>,
        signal?: AbortSignal,
        priorityOverride?: TelegramPriority,
    ): Promise<
        | { readonly ok: true; readonly result: T }
        | { readonly ok: false; readonly status: number; readonly description: string }
    > {
        const endpoint = `${this.#apiOrigin}/bot${this.#botToken}/${method}`;
        const rawChatId = body.chat_id;
        const chatId =
            typeof rawChatId === "string"
                ? rawChatId
                : typeof rawChatId === "number" && Number.isFinite(rawChatId)
                  ? String(rawChatId)
                  : null;
        const globalPaced = GLOBAL_PACED_TELEGRAM_METHODS.has(method);
        const chatPaced = CHAT_PACED_TELEGRAM_METHODS.has(method);
        const priority: TelegramPriority =
            priorityOverride ??
            (P0_TELEGRAM_METHODS.has(method)
                ? "p0"
                : P2_TELEGRAM_METHODS.has(method)
                  ? "p2"
                  : "p1");

        for (let attempt = 0; attempt < 2; attempt += 1) {
            if (globalPaced) {
                const admitted = await this.#rateLimiter.acquire({
                    chatId,
                    chatPaced,
                    priority,
                    ...(signal !== undefined ? { signal } : {}),
                });
                if (!admitted) {
                    return { ok: true, result: true as unknown as T };
                }
            }
            let response: Response;
            try {
                response = await this.#fetch(endpoint, {
                    method: "POST",
                    headers: {
                        Accept: "application/json",
                        "Content-Type": "application/json; charset=utf-8",
                    },
                    body: JSON.stringify(body),
                    ...(signal !== undefined ? { signal } : {}),
                });
            } catch (error) {
                if (signal?.aborted) {
                    throw error;
                }
                const detail =
                    error instanceof Error ? this.#redact(error.message) : "network failure";
                throw new Error(`Telegram Bot API ${method} request failed: ${detail}`);
            }

            let parsed: TelegramApiEnvelope<T> | null = null;
            try {
                parsed = (await response.json()) as TelegramApiEnvelope<T>;
            } catch {
                parsed = null;
            }

            if (response.ok && parsed && parsed.ok === true) {
                return { ok: true, result: parsed.result as T };
            }

            const retryAfterRaw = parsed?.parameters?.retry_after;
            if (
                attempt === 0 &&
                response.status === 429 &&
                typeof retryAfterRaw === "number" &&
                Number.isFinite(retryAfterRaw) &&
                retryAfterRaw > 0
            ) {
                const waited = await this.#rateLimiter.waitRetryAfter(
                    retryAfterRaw,
                    chatId,
                    signal,
                );
                if (waited) {
                    continue;
                }
            }

            const rawDesc =
                parsed && typeof parsed.description === "string"
                    ? parsed.description
                    : `HTTP ${response.status}`;
            return {
                ok: false,
                status: response.status,
                description: this.#redact(rawDesc),
            };
        }

        return {
            ok: false,
            status: 429,
            description: "Telegram Bot API rate limit exceeded.",
        };
    }

    async #callApi<T>(
        method: string,
        body: Record<string, unknown>,
        signal?: AbortSignal,
        priorityOverride?: TelegramPriority,
    ): Promise<T> {
        const outcome = await this.#postRaw<T>(method, body, signal, priorityOverride);
        if (!outcome.ok) {
            throw new Error(
                `Telegram Bot API ${method} failed (HTTP ${outcome.status}): ${outcome.description}`,
            );
        }
        return outcome.result;
    }
}
