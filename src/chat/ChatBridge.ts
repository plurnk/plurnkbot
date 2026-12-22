// {§plurnkbot-chat-bridge} {§plurnkbot-backend-seam} {§plurnkbot-model-perspective}
// Engine-neutral chat bridge coordinator: event deduplication and per-room/owner serialization,
// admin-verified room workspace binding (/bind), owner-demotion detach, thread sessions
// (#topic-<id>), inline owner-DM proposal approvals and elicitations, Passive Stream room
// transcripts (<engine>:///<session>.jsonl), DM workspace/session/storage commands, and ACP/Watch reply delivery.
import { createHash } from "node:crypto";
import {
    formatProblemSummary,
    formatStorageStatusReport,
    formatStorageUsageLine,
    parseStorageSummary,
} from "@plurnk/plurnk-client-kit";
import {
    buildMcpResourceUri,
    sanitizeActorDisplayName,
    sanitizeActorHandle,
    SESSION_NAME,
    validateWorkspaceName,
} from "@plurnk/plurnk-contracts";
import {
    isValidWorkspaceId,
    type GroupProposalPolicy,
    type GroupWakePolicy,
} from "../Config.ts";
import HttpError from "../HttpError.ts";
import { buildChatMediaResourceUri } from "../mcp/PlurnkbotMcpServer.ts";
import {
    classifyOutboundMediaKind,
    DEFAULT_MAX_MEDIA_BYTES,
    isSupportedMediaMimeType,
    type ChatAdapter,
    type ChatButtonGrid,
    type ChatCommand,
    type ChatEngine,
    type ChatInboundEvent,
    type ChatMediaItem,
    type ChatMemberRole,
    type ChatParticipant,
    type ChatRoomProfile,
    type ChatSendOptions,
} from "./ChatAdapter.ts";
import type { BoundWorkspace, ChatStateStore } from "./ChatStateStore.ts";
import {
    extractPlurnkProblem,
    type AcpBridgePort,
    type AcpProposalPolicy,
    type AgentElicitationRequest,
    type AgentLoopStateEvent,
    type AgentProposalRequest,
    type AgentReplyEvent,
    type ExteriorActorPayload,
    type PlurnkTargetCoords,
    type PromptAttachment,
    type RemoteWorkspaceSummary,
    type ReplyAttachment,
    type SessionExternalReference,
    type StorageChangedEvent,
    type WorkspaceDeletedEvent,
    type WorkspaceRenamedEvent,
} from "./PlurnkAcpBridge.ts";
import type { PlurnkBackend, ResolvedPlurnkService } from "./PlurnkBackend.ts";
import {
    formatTranscriptRecord,
    passiveStreamUri,
    type TranscriptMediaEntry,
} from "./TranscriptRecord.ts";

export const GROUP_SESSION_NAME = "chat";
export const DM_SESSION_NAME = "dm";
export const INLINE_SESSION_NAME = "inline";
export const INLINE_PENDING_CALLBACK_DATA = "plurnk:inline:pending";
export const INLINE_SESSION_SYSTEM_PROMPT =
    "Delivery surface: Telegram inline message (single message edited in place; 4,096-character hard limit including formatting; no follow-up messages). Keep replies direct, self-contained, and comfortably under 3,500 characters. Treat each prompt as standalone for its destination chat unless the user explicitly references earlier inline turns.";

export function formatTopicSessionPrompt(topicTitle: string): string {
    return `Forum topic: ${topicTitle.trim()}`;
}
export const DEFAULT_PERSONAL_WORKSPACE_ID = "personal";
export const DEFAULT_PRIVATE_BOT_COMMANDS: readonly ChatCommand[] = Object.freeze([
    { command: "workspaces", description: "List and switch active DM workspace" },
    { command: "sessions", description: "List and switch active DM session" },
    { command: "new", description: "Create a workspace (/new <id> [label])" },
    { command: "status", description: "Show active workspace and session" },
    { command: "help", description: "Show Plurnkbot commands and status" },
]);
export const DEFAULT_GROUP_BOT_COMMANDS: readonly ChatCommand[] = Object.freeze([
    { command: "bind", description: "Bind this room to a Plurnk workspace" },
    { command: "status", description: "Show bound workspace and thread session" },
    { command: "help", description: "Show Plurnkbot room commands" },
]);

const TOPIC_SESSION_PREFIX = "topic-";
const TOPIC_ENCODED_PREFIX = "topic-u_";
const SAFE_DIRECT_THREAD_PATTERN = /^[A-Za-z0-9_-]{1,57}$/u;
const DEFAULT_TYPING_INITIAL_DELAY_MS = 0;
const DEFAULT_TYPING_INTERVAL_MS = 4800;
const MAX_TYPING_DURATION_MS = 5 * 60 * 1000;
const MAX_DEDUP_EVENT_IDS = 10000;
const MAX_WORKSPACE_ID_LENGTH = 63;
const DEFAULT_OWNER_ADMIN_CHECK_TTL_MS = 60_000;
const MAX_ADMIN_CACHE_ENTRIES = 1024;
const MAX_MEDIA_RECORDS_PER_WORKSPACE = 2000;
const INLINE_PROGRESS_EDIT_INTERVAL_MS = 1500;
const MAX_PENDING_INLINE_TURNS = 512;
const PENDING_INLINE_TTL_MS = 15 * 60 * 1000;
const DEFAULT_STORAGE_WARNING_COOLDOWN_MS = 15 * 60 * 1000;
const DEFAULT_STREAM_BATCH_MAX_LINES = 25;

export interface ChatBridgeOptions {
    readonly botHandle: string;
    readonly store: ChatStateStore;
    readonly backend: PlurnkBackend;
    readonly adapter?: ChatAdapter | null;
    readonly adapters?: readonly ChatAdapter[];
    readonly acpBridge: AcpBridgePort;
    readonly typingInitialDelayMs?: number;
    readonly typingIntervalMs?: number;
    readonly wakeDebounceMs?: number;
    readonly streamBatchMs?: number;
    readonly streamBatchMaxLines?: number;
    readonly ownerAdminCheckTtlMs?: number;
    readonly storageWarningCooldownMs?: number;
    readonly mcpAlias?: string | null;
    readonly maxMediaBytes?: number;
    readonly allowPublicRooms?: boolean;
    readonly groupWake?: GroupWakePolicy;
    readonly groupProposals?: GroupProposalPolicy;
    readonly now?: () => number;
    readonly onError?: (stage: string, error: unknown) => void;
}

export interface IngestEventsResult {
    readonly processed: number;
    readonly duplicate: boolean;
}

export function workspaceIdForRoom(roomId: string, engine: ChatEngine = "chat"): string {
    const clean = slugifyWorkspaceSegment(roomId);
    if (clean.length === 0) {
        throw new RangeError(`Cannot derive workspace id from roomId ${JSON.stringify(roomId)}.`);
    }
    const prefix = slugifyWorkspaceSegment(engine) || "chat";
    return `${prefix.slice(0, 12)}-${clean.slice(0, 48)}`;
}

export function defaultDmWorkspaceId(botHandle: string): string {
    const cleaned = botHandle.trim().replace(/^@+/u, "").toLowerCase();
    if (cleaned.length > 0 && isValidWorkspaceId(cleaned)) {
        return cleaned;
    }
    return DEFAULT_PERSONAL_WORKSPACE_ID;
}

export function slugifyWorkspaceSegment(title: string): string {
    return title
        .normalize("NFKD")
        .replace(/\p{M}+/gu, "")
        .toLowerCase()
        .replace(/[^a-z0-9]+/gu, "_")
        .replace(/^_+|_+$/gu, "");
}

export function deriveGroupWorkspaceId(
    botHandle: string,
    groupTitle: string,
    roomId: string,
    existingIds: Iterable<string> = [],
): string {
    const prefix = defaultDmWorkspaceId(botHandle);
    const fallbackSlug = slugifyWorkspaceSegment(roomId);
    const slug = slugifyWorkspaceSegment(groupTitle);
    const rawBody = slug.length > 0 ? slug : fallbackSlug.length > 0 ? fallbackSlug : "room";
    const trimBody = (value: string, limit: number): string => {
        const sliced = value.slice(0, limit).replace(/_+$/u, "");
        return sliced.length > 0 ? sliced : value.slice(0, Math.max(1, limit));
    };
    const maxBodyLen = Math.max(1, MAX_WORKSPACE_ID_LENGTH - prefix.length - 1);
    const base = `${prefix}_${trimBody(rawBody, maxBodyLen)}`;

    const taken = new Set<string>();
    for (const id of existingIds) {
        taken.add(id.toLowerCase());
    }
    if (!taken.has(base.toLowerCase())) {
        return base;
    }
    for (let n = 2; n < 10_000; n += 1) {
        const suffix = `_${n}`;
        const bodyLimit = Math.max(1, MAX_WORKSPACE_ID_LENGTH - prefix.length - 1 - suffix.length);
        const candidate = `${prefix}_${trimBody(rawBody, bodyLimit)}${suffix}`;
        if (!taken.has(candidate.toLowerCase())) {
            return candidate;
        }
    }
    return workspaceIdForRoom(roomId);
}

export function sessionNameForThread(threadId: string | null): string {
    if (threadId === null) {
        return GROUP_SESSION_NAME;
    }
    const trimmed = threadId.trim();
    if (trimmed.length === 0) {
        throw new RangeError(`Invalid chat threadId: ${JSON.stringify(threadId)}.`);
    }
    if (SAFE_DIRECT_THREAD_PATTERN.test(trimmed) && !trimmed.startsWith("u_")) {
        return `${TOPIC_SESSION_PREFIX}${trimmed}`;
    }
    const encoded = Buffer.from(trimmed, "utf8").toString("base64url");
    const candidate = `${TOPIC_ENCODED_PREFIX}${encoded}`;
    if (candidate.length > 63) {
        throw new RangeError(`Chat threadId exceeds session name ceiling: ${JSON.stringify(threadId)}.`);
    }
    return candidate;
}

export function threadIdFromSessionName(sessionName: string): string | null {
    if (sessionName.startsWith(TOPIC_ENCODED_PREFIX)) {
        const payload = sessionName.slice(TOPIC_ENCODED_PREFIX.length);
        if (payload.length === 0) return null;
        try {
            const decoded = Buffer.from(payload, "base64url").toString("utf8").trim();
            return decoded.length > 0 ? decoded : null;
        } catch {
            return null;
        }
    }
    if (sessionName.startsWith(TOPIC_SESSION_PREFIX)) {
        const rest = sessionName.slice(TOPIC_SESSION_PREFIX.length);
        return SAFE_DIRECT_THREAD_PATTERN.test(rest) ? rest : null;
    }
    return null;
}

export function isGroupSessionName(sessionName: string): boolean {
    return sessionName === GROUP_SESSION_NAME || threadIdFromSessionName(sessionName) !== null;
}

function formatInlineCode(raw: string): string {
    const cleaned = raw.replace(/[\r\n`]+/gu, " ").trim();
    return `\`${cleaned.length > 0 ? cleaned : "(empty)"}\``;
}

function sanitizeMarkdownInline(raw: string): string {
    return raw.replace(/[\r\n]+/gu, " ").replace(/[*_~`]/gu, "").trim();
}

function longestBacktickRun(value: string): number {
    let max = 0;
    let current = 0;
    for (let i = 0; i < value.length; i += 1) {
        if (value.charCodeAt(i) === 0x60) {
            current += 1;
            if (current > max) max = current;
        } else {
            current = 0;
        }
    }
    return max;
}

export function fenceJsonCodeBlock(jsonText: string): string {
    const trimmed = jsonText.trim();
    const fence = "`".repeat(Math.max(3, longestBacktickRun(trimmed) + 1));
    return `${fence}json\n${trimmed}\n${fence}`;
}

export function isStandaloneJsonPayload(rawText: string): boolean {
    const trimmed = rawText.trim();
    const isObject = trimmed.startsWith("{") && trimmed.endsWith("}");
    const isArray = trimmed.startsWith("[") && trimmed.endsWith("]");
    if (!isObject && !isArray) {
        return false;
    }
    try {
        const parsed: unknown = JSON.parse(trimmed);
        return typeof parsed === "object" && parsed !== null;
    } catch {
        return false;
    }
}

export function formatAgentReplyMarkdown(
    reply: Pick<AgentReplyEvent, "text" | "data">,
): string {
    if (Object.hasOwn(reply, "data") && reply.data !== undefined) {
        const serialized = JSON.stringify(reply.data, null, 2);
        if (typeof serialized === "string" && serialized.length > 0) {
            return fenceJsonCodeBlock(serialized);
        }
    }
    if (isStandaloneJsonPayload(reply.text)) {
        return fenceJsonCodeBlock(reply.text);
    }
    return reply.text;
}

export function formatChatActor(participant: ChatParticipant): ExteriorActorPayload {
    const name = sanitizeActorDisplayName(participant.displayName);
    const handle = sanitizeActorHandle(participant.username);
    return {
        id: participant.userId,
        ...(handle !== undefined ? { handle } : {}),
        ...(name !== undefined ? { name } : {}),
    };
}

function formatReplyQuote(raw: string): string {
    return raw
        .replace(/\r\n?/gu, "\n")
        .split("\n")
        .map((line) => (line.length > 0 ? `> ${line}` : ">"))
        .join("\n");
}

function formatReplyProvenance(
    replyToMessageId: string,
    replyToSender: ChatParticipant | null,
    replyToText: string | null = null,
): string {
    let header: string;
    if (replyToSender === null) {
        header = `Replying to message ${replyToMessageId}`;
    } else if (replyToSender.isBot && replyToSender.username !== null) {
        header = `Replying to message ${replyToMessageId} by @${replyToSender.username}`;
    } else {
        const cleanName = sanitizeActorDisplayName(replyToSender.displayName) ?? replyToSender.userId;
        const label =
            replyToSender.username !== null
                ? `${cleanName} (@${replyToSender.username})`
                : `${cleanName} (${replyToSender.engine}:${replyToSender.userId})`;
        header = `Replying to message ${replyToMessageId} by ${label}`;
    }
    const trimmedText = typeof replyToText === "string" ? replyToText.trim() : "";
    if (trimmedText.length === 0) {
        return header;
    }
    return `${header}:\n${formatReplyQuote(trimmedText)}`;
}

function parseSlashCommand(
    rawText: string,
    botHandleLower: string,
): { readonly command: string; readonly args: string } | null {
    const trimmed = rawText.trim();
    if (!trimmed.startsWith("/")) return null;
    const match = /^\/([a-z0-9_]+)(?:@([a-z0-9_]+))?(?:\s+([\s\S]*))?$/iu.exec(trimmed);
    if (match === null) return null;
    const mentionedBot = match[2]?.toLowerCase();
    if (mentionedBot !== undefined && mentionedBot !== botHandleLower) {
        return null;
    }
    return {
        command: match[1].toLowerCase(),
        args: (match[3] ?? "").trim(),
    };
}

interface PendingProposalRecord {
    readonly ownerId: string;
    readonly ownerChatUserId: string;
    readonly engine: ChatEngine;
    readonly roomId: string;
    readonly messageId: string;
    readonly summaryMarkdown: string;
    readonly groupNotice?: { readonly roomId: string; readonly messageId: string };
    proposal: AgentProposalRequest;
    disconnected: boolean;
    settled: boolean;
}

interface PendingElicitationRecord {
    readonly ownerId: string;
    readonly ownerChatUserId: string;
    readonly engine: ChatEngine;
    readonly roomId: string;
    readonly messageId: string;
    readonly summaryMarkdown: string;
    elicitation: AgentElicitationRequest;
    readonly expectsFreeText: boolean;
    disconnected: boolean;
    settled: boolean;
}

interface TypingHandle {
    initialTimer: NodeJS.Timeout | null;
    intervalTimer: NodeJS.Timeout | null;
    readonly deadline: NodeJS.Timeout;
}

type RoomMessageEvent = Extract<ChatInboundEvent, { readonly kind: "room_message" }>;
type DirectMessageEvent = Extract<ChatInboundEvent, { readonly kind: "direct_message" }>;

interface PendingRoomWakeBatch {
    readonly roomSessionKey: string;
    readonly senderId: string;
    readonly events: RoomMessageEvent[];
    readonly startedAtMs: number;
    timer: NodeJS.Timeout;
}

interface PendingDmWakeBatch {
    readonly dmQueueKey: string;
    readonly events: DirectMessageEvent[];
    readonly startedAtMs: number;
    timer: NodeJS.Timeout;
}

interface PendingPassiveStreamBatch {
    workspace: BoundWorkspace;
    service: ResolvedPlurnkService;
    readonly sessionName: string;
    readonly lines: string[];
    timer: NodeJS.Timeout | null;
}

interface PendingInlineTurn {
    readonly messageId: string;
    readonly inlineMessageId: string;
    readonly ownerId: string;
    readonly engine: ChatEngine;
    readonly workspaceId: string;
    readonly query: string;
    readonly createdAtMs: number;
    lastEditedAtMs: number;
    lastText: string;
}

function mergeDirectMessageEvents(events: readonly DirectMessageEvent[]): DirectMessageEvent {
    if (events.length === 1) return events[0]!;
    const first = events[0]!;
    const last = events[events.length - 1]!;
    const texts: string[] = [];
    const media: ChatMediaItem[] = [];
    let replyToMessageId: string | null | undefined;
    let replyToSender: ChatParticipant | null | undefined;
    let replyToText: string | null | undefined;
    const replyToMedia: ChatMediaItem[] = [];

    for (const ev of events) {
        if (ev.text.trim().length > 0) {
            texts.push(ev.text.trim());
        }
        for (const m of ev.media ?? []) {
            media.push(m);
        }
        if (replyToMessageId === undefined && ev.replyToMessageId !== undefined && ev.replyToMessageId !== null) {
            replyToMessageId = ev.replyToMessageId;
            replyToSender = ev.replyToSender;
            replyToText = ev.replyToText;
        }
        for (const rm of ev.replyToMedia ?? []) {
            replyToMedia.push(rm);
        }
    }

    return {
        kind: "direct_message",
        engine: first.engine,
        roomId: first.roomId,
        sender: last.sender,
        messageId: last.messageId,
        ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
        ...(replyToSender !== undefined ? { replyToSender } : {}),
        ...(replyToText !== undefined ? { replyToText } : {}),
        dateSec: last.dateSec,
        text: texts.join("\n"),
        ...(media.length > 0 ? { media } : {}),
        ...(replyToMedia.length > 0 ? { replyToMedia } : {}),
    };
}

function mergeRoomMessageEvents(events: readonly RoomMessageEvent[]): RoomMessageEvent {
    if (events.length === 1) return events[0]!;
    const first = events[0]!;
    const last = events[events.length - 1]!;
    const rawTexts: string[] = [];
    const promptTexts: string[] = [];
    const media: ChatMediaItem[] = [];
    let topicTitle: string | null = null;
    let replyToMessageId: string | null = null;
    let replyToSender: ChatParticipant | null | undefined;
    let replyToText: string | null | undefined;
    const replyToMedia: ChatMediaItem[] = [];
    let isMention = false;
    let isReplyToBot = false;
    let isCommand = false;

    for (const ev of events) {
        if (ev.rawText.trim().length > 0) {
            rawTexts.push(ev.rawText.trim());
        }
        const body = ev.promptText.trim() || ev.rawText.trim();
        if (body.length > 0) {
            promptTexts.push(body);
        }
        if (topicTitle === null && ev.topicTitle !== null) {
            topicTitle = ev.topicTitle;
        }
        if (replyToMessageId === null && ev.replyToMessageId !== null) {
            replyToMessageId = ev.replyToMessageId;
            replyToSender = ev.replyToSender;
            replyToText = ev.replyToText;
        }
        for (const m of ev.media ?? []) {
            media.push(m);
        }
        for (const rm of ev.replyToMedia ?? []) {
            replyToMedia.push(rm);
        }
        isMention = isMention || ev.isMention;
        isReplyToBot = isReplyToBot || ev.isReplyToBot;
        isCommand = isCommand || ev.isCommand;
    }

    return {
        kind: "room_message",
        room: last.room,
        sender: last.sender,
        messageId: last.messageId,
        threadId: first.threadId,
        topicTitle,
        replyToMessageId,
        ...(replyToSender !== undefined ? { replyToSender } : {}),
        ...(replyToText !== undefined ? { replyToText } : {}),
        dateSec: last.dateSec,
        rawText: rawTexts.join("\n"),
        isMention,
        isReplyToBot,
        isCommand,
        promptText: promptTexts.join("\n"),
        ...(media.length > 0 ? { media } : {}),
        ...(replyToMedia.length > 0 ? { replyToMedia } : {}),
    };
}

function formatInlineQuote(query: string): string {
    const singleLine = query.replace(/\s+/gu, " ").trim();
    return `> 🐹 ${singleLine}`;
}

function formatInlinePlaceholder(query: string): string {
    return `${formatInlineQuote(query)}\n\n_Thinking…_`;
}

function hostnameLabelForHttpsUrl(rawUrl: string | null | undefined): string | null {
    if (typeof rawUrl !== "string" || !isSafeHttpsUrl(rawUrl)) {
        return null;
    }
    try {
        const host = new URL(rawUrl).hostname.trim();
        return host.length > 0 ? host : null;
    } catch {
        return null;
    }
}

interface WorkspaceChoice {
    readonly workspaceId: string;
    readonly label: string;
    readonly kind: "personal" | "group" | "remote";
    readonly active: boolean;
}

function isSafeHttpsUrl(raw: string): boolean {
    try {
        return new URL(raw).protocol === "https:";
    } catch {
        return false;
    }
}

export default class ChatBridge {
    readonly #botHandle: string;
    readonly #botHandleLower: string;
    readonly #store: ChatStateStore;
    readonly #backend: PlurnkBackend;
    readonly #adapters = new Map<ChatEngine, ChatAdapter>();
    readonly #defaultEngine: ChatEngine;
    readonly #acpBridge: AcpBridgePort;
    readonly #typingInitialDelayMs: number;
    readonly #typingIntervalMs: number;
    readonly #wakeDebounceMs: number;
    readonly #streamBatchMs: number;
    readonly #streamBatchMaxLines: number;
    readonly #ownerAdminCheckTtlMs: number;
    readonly #storageWarningCooldownMs: number;
    readonly #mcpAlias: string | null;
    readonly #maxMediaBytes: number;
    readonly #allowPublicRooms: boolean;
    readonly #groupWake: GroupWakePolicy;
    readonly #groupProposals: GroupProposalPolicy;
    readonly #now: () => number;
    readonly #onError: ((stage: string, error: unknown) => void) | undefined;
    readonly #queues = new Map<string, Promise<void>>();
    readonly #inFlightTasks = new Set<Promise<void>>();
    readonly #pendingProposals = new Map<string, PendingProposalRecord>();
    readonly #pendingElicitations = new Map<string, PendingElicitationRecord>();
    readonly #pendingInlineTurns = new Map<string, PendingInlineTurn>();
    readonly #activeTextElicitationByOwner = new Map<string, PendingElicitationRecord>();
    readonly #typingHandles = new Map<string, TypingHandle>();
    readonly #ownerAdminVerifiedAt = new Map<string, number>();
    readonly #lastDmEngineByOwner = new Map<string, ChatEngine>();
    readonly #lastDmRoomIdByOwner = new Map<string, string>();
    readonly #storageWarningSentAtByOwner = new Map<string, number>();
    readonly #pendingRoomWakes = new Map<string, PendingRoomWakeBatch>();
    readonly #pendingDmWakes = new Map<string, PendingDmWakeBatch>();
    readonly #passiveStreamBatches = new Map<string, PendingPassiveStreamBatch>();

    constructor(options: ChatBridgeOptions) {
        this.#botHandle = options.botHandle.trim().replace(/^@+/u, "");
        this.#botHandleLower = this.#botHandle.toLowerCase();
        this.#store = options.store;
        this.#backend = options.backend;
        if (options.adapter !== undefined && options.adapter !== null) {
            this.#adapters.set(options.adapter.engine, options.adapter);
        }
        for (const candidate of options.adapters ?? []) {
            this.#adapters.set(candidate.engine, candidate);
        }
        this.#defaultEngine =
            options.adapter?.engine ?? options.adapters?.[0]?.engine ?? "chat";
        this.#acpBridge = options.acpBridge;
        this.#typingInitialDelayMs = Math.max(
            0,
            options.typingInitialDelayMs ?? DEFAULT_TYPING_INITIAL_DELAY_MS,
        );
        this.#typingIntervalMs = options.typingIntervalMs ?? DEFAULT_TYPING_INTERVAL_MS;
        this.#wakeDebounceMs = Math.max(0, options.wakeDebounceMs ?? 0);
        this.#streamBatchMs = Math.max(0, options.streamBatchMs ?? 0);
        this.#streamBatchMaxLines = Math.max(
            1,
            options.streamBatchMaxLines ?? DEFAULT_STREAM_BATCH_MAX_LINES,
        );
        this.#ownerAdminCheckTtlMs =
            options.ownerAdminCheckTtlMs ?? DEFAULT_OWNER_ADMIN_CHECK_TTL_MS;
        this.#storageWarningCooldownMs =
            options.storageWarningCooldownMs ?? DEFAULT_STORAGE_WARNING_COOLDOWN_MS;
        this.#mcpAlias =
            typeof options.mcpAlias === "string" && options.mcpAlias.trim().length > 0
                ? options.mcpAlias.trim().toLowerCase()
                : null;
        this.#maxMediaBytes = options.maxMediaBytes ?? DEFAULT_MAX_MEDIA_BYTES;
        this.#allowPublicRooms = options.allowPublicRooms ?? false;
        this.#groupWake = options.groupWake ?? "all";
        this.#groupProposals = options.groupProposals ?? "review";
        this.#now = options.now ?? (() => Date.now());
        this.#onError = options.onError;
    }

    get botHandle(): string {
        return this.#botHandle;
    }

    getAdapter(engine: ChatEngine): ChatAdapter | null {
        return this.#adapters.get(engine) ?? null;
    }

    #adapterFor(engine: ChatEngine): ChatAdapter | null {
        return this.#adapters.get(engine) ?? this.#adapters.get(this.#defaultEngine) ?? null;
    }

    async #resolveOwnerChatUserId(ownerId: string, engine: ChatEngine): Promise<string | null> {
        if (this.#backend.resolveOwnerChatUserId !== undefined) {
            return await this.#backend.resolveOwnerChatUserId(ownerId, engine);
        }
        return ownerId;
    }

    async drain(timeoutMs = 5000): Promise<void> {
        this.#flushAllDebouncedWakes();
        this.#stopAllTyping();
        await this.#flushAllPassiveStreams();
        if (this.#inFlightTasks.size === 0) {
            return;
        }
        const waitTasks = async (): Promise<void> => {
            while (this.#inFlightTasks.size > 0 || this.#passiveStreamBatches.size > 0) {
                if (this.#inFlightTasks.size > 0) {
                    await Promise.allSettled([...this.#inFlightTasks]);
                }
                if (this.#passiveStreamBatches.size > 0) {
                    await this.#flushAllPassiveStreams();
                }
            }
        };
        const pending = waitTasks();
        if (timeoutMs <= 0) {
            await pending;
            return;
        }
        let timer: NodeJS.Timeout | undefined;
        try {
            await Promise.race([
                pending,
                new Promise<void>((resolveDelay) => {
                    timer = setTimeout(resolveDelay, timeoutMs);
                }),
            ]);
        } finally {
            if (timer !== undefined) {
                clearTimeout(timer);
            }
        }
    }

    async ingestEvents(
        engine: ChatEngine,
        eventId: string | null,
        events: readonly ChatInboundEvent[],
    ): Promise<IngestEventsResult> {
        if (eventId !== null && eventId.length > 0) {
            const admitted = await this.#store.recordChatEvent(
                engine,
                eventId,
                Date.now(),
                MAX_DEDUP_EVENT_IDS,
            );
            if (!admitted) {
                return { processed: 0, duplicate: true };
            }
        }
        for (const event of events) {
            await this.#admitEvent(event);
        }
        return { processed: events.length, duplicate: false };
    }

    hasPendingInteraction(ownerId: string): boolean {
        for (const record of this.#pendingProposals.values()) {
            if (!record.settled && record.ownerId === ownerId) {
                return true;
            }
        }
        for (const record of this.#pendingElicitations.values()) {
            if (!record.settled && record.ownerId === ownerId) {
                return true;
            }
        }
        return false;
    }

    async processEvent(event: ChatInboundEvent): Promise<void> {
        switch (event.kind) {
            case "bot_room_joined":
                await this.#onBotRoomJoined(event);
                return;
            case "bot_room_left":
                await this.#onBotRoomLeft(event.engine, event.roomId);
                return;
            case "member_updated":
                await this.#onMemberUpdated(event);
                return;
            case "room_migrated":
                await this.#onRoomMigrated(event.engine, event.oldRoomId, event.newRoomId);
                return;
            case "topic_updated":
                await this.#onTopicUpdated(event);
                return;
            case "room_message":
                await this.#onRoomMessage(event);
                return;
            case "join_request":
                await this.#onJoinRequest(event);
                return;
            case "direct_message":
                await this.#onDirectMessage(event);
                return;
            case "interaction":
                await this.#onInteraction(event);
                return;
            case "inline_query":
                await this.#onInlineQuery(event);
                return;
            case "inline_chosen":
                await this.#onInlineChosen(event);
                return;
        }
    }

    #runBackground(stage: string, task: () => Promise<void>): void {
        const tracked = Promise.resolve()
            .then(task)
            .catch((error: unknown) => {
                this.#onError?.(stage, error);
            })
            .finally(() => {
                this.#inFlightTasks.delete(tracked);
            });
        this.#inFlightTasks.add(tracked);
    }

    #enqueue(key: string, stage: string, task: () => Promise<void>): void {
        const previous = this.#queues.get(key) ?? Promise.resolve();
        const next = previous
            .catch(() => undefined)
            .then(task)
            .catch((error: unknown) => {
                this.#onError?.(stage, error);
            });
        const tracked = next.finally(() => {
            this.#inFlightTasks.delete(tracked);
            if (this.#queues.get(key) === tracked) {
                this.#queues.delete(key);
            }
        });
        this.#queues.set(key, tracked);
        this.#inFlightTasks.add(tracked);
    }

    async #admitEvent(event: ChatInboundEvent): Promise<void> {
        switch (event.kind) {
            case "bot_room_left":
                await this.#onBotRoomLeft(event.engine, event.roomId);
                return;
            case "room_migrated":
                await this.#onRoomMigrated(event.engine, event.oldRoomId, event.newRoomId);
                return;
            case "topic_updated":
                await this.#onTopicUpdated(event);
                return;
            case "bot_room_joined":
                this.#enqueue(`room:${event.room.engine}:${event.room.roomId}`, "bot-join", () =>
                    this.#onBotRoomJoined(event),
                );
                return;
            case "member_updated":
                this.#enqueue(`room:${event.room.engine}:${event.room.roomId}`, "member-update", () =>
                    this.#onMemberUpdated(event),
                );
                return;
            case "direct_message": {
                const dmKey = `dm:${event.engine}:${event.sender.userId}`;
                const slash = parseSlashCommand(event.text.trim(), this.#botHandleLower);
                const hasTextElicitation = this.#hasActiveTextElicitationForChatUser(
                    event.engine,
                    event.sender.userId,
                );
                if (this.#wakeDebounceMs <= 0 || slash !== null || hasTextElicitation) {
                    this.#flushDebouncedDmWake(dmKey);
                    this.#enqueue(dmKey, "direct-message", () => this.#onDirectMessage(event));
                    return;
                }
                this.#scheduleDebouncedDmWake(dmKey, event);
                return;
            }
            case "interaction":
                this.#enqueue(
                    `interaction:${event.engine}:${event.roomId ?? event.actor.userId}`,
                    "interaction",
                    () => this.#onInteraction(event),
                );
                return;
            case "inline_query":
                this.#runBackground("inline-query", () => this.#onInlineQuery(event));
                return;
            case "inline_chosen":
                this.#enqueue(
                    `inline:${event.engine}:${event.sender.userId}`,
                    "inline-chosen",
                    () => this.#onInlineChosen(event),
                );
                return;
            case "join_request": {
                const roomSessionKey = `room:${event.room.engine}:${event.room.roomId}:${GROUP_SESSION_NAME}`;
                this.#enqueue(roomSessionKey, "join-request", () => this.#onJoinRequest(event));
                return;
            }
            case "room_message": {
                const sessionKey = sessionNameForThread(event.threadId);
                const roomSessionKey = `room:${event.room.engine}:${event.room.roomId}:${sessionKey}`;
                const slash =
                    event.edited === true || event.isAutomaticForward === true
                        ? null
                        : parseSlashCommand(event.rawText, this.#botHandleLower);
                if (
                    slash !== null &&
                    event.room.roomType !== "channel" &&
                    (slash.command === "bind" ||
                        slash.command === "status" ||
                        slash.command === "help")
                ) {
                    this.#flushDebouncedRoomWakesForSession(roomSessionKey);
                    this.#enqueue(roomSessionKey, "room-command", () =>
                        this.#onRoomCommand(event, slash.command, slash.args),
                    );
                    return;
                }

                if (
                    this.#wakeDebounceMs > 0 &&
                    !event.isCommand &&
                    event.edited !== true &&
                    event.isAutomaticForward !== true
                ) {
                    const speakerWakeKey = `${roomSessionKey}:${event.sender.userId}`;
                    const isExplicitWake = event.isMention || event.isReplyToBot;
                    if (isExplicitWake || this.#pendingRoomWakes.has(speakerWakeKey)) {
                        if (isExplicitWake) {
                            this.#flushDebouncedRoomWakesForSession(
                                roomSessionKey,
                                speakerWakeKey,
                            );
                        }
                        this.#scheduleDebouncedRoomWake(speakerWakeKey, roomSessionKey, event);
                        return;
                    }
                } else if (event.isCommand) {
                    this.#flushDebouncedRoomWakesForSession(roomSessionKey);
                }

                this.#enqueue(roomSessionKey, "room-message", () => this.#onRoomMessage(event));
                return;
            }
        }
    }

    #hasActiveTextElicitationForChatUser(engine: ChatEngine, chatUserId: string): boolean {
        for (const record of this.#activeTextElicitationByOwner.values()) {
            if (!record.settled && record.engine === engine && record.ownerChatUserId === chatUserId) {
                return true;
            }
        }
        return false;
    }

    #scheduleDebouncedDmWake(dmKey: string, event: DirectMessageEvent): void {
        const now = this.#now();
        const existing = this.#pendingDmWakes.get(dmKey);
        if (existing !== undefined) {
            clearTimeout(existing.timer);
            existing.events.push(event);
            const elapsed = now - existing.startedAtMs;
            const remainingCap = Math.max(0, this.#wakeDebounceMs * 2 - elapsed);
            const delay = Math.min(this.#wakeDebounceMs, remainingCap);
            if (delay <= 0) {
                this.#flushDebouncedDmWake(dmKey);
                return;
            }
            const timer = setTimeout(() => {
                this.#flushDebouncedDmWake(dmKey);
            }, delay);
            timer.unref();
            existing.timer = timer;
            return;
        }
        const timer = setTimeout(() => {
            this.#flushDebouncedDmWake(dmKey);
        }, this.#wakeDebounceMs);
        timer.unref();
        this.#pendingDmWakes.set(dmKey, {
            dmQueueKey: dmKey,
            events: [event],
            startedAtMs: now,
            timer,
        });
    }

    #flushDebouncedDmWake(dmKey: string): void {
        const batch = this.#pendingDmWakes.get(dmKey);
        if (batch === undefined) return;
        this.#pendingDmWakes.delete(dmKey);
        clearTimeout(batch.timer);
        const merged = mergeDirectMessageEvents(batch.events);
        this.#enqueue(batch.dmQueueKey, "direct-message", () => this.#onDirectMessage(merged));
    }

    #scheduleDebouncedRoomWake(
        speakerWakeKey: string,
        roomSessionKey: string,
        event: RoomMessageEvent,
    ): void {
        const now = this.#now();
        const existing = this.#pendingRoomWakes.get(speakerWakeKey);
        if (existing !== undefined) {
            clearTimeout(existing.timer);
            existing.events.push(event);
            const elapsed = now - existing.startedAtMs;
            const remainingCap = Math.max(0, this.#wakeDebounceMs * 2 - elapsed);
            const delay = Math.min(this.#wakeDebounceMs, remainingCap);
            if (delay <= 0) {
                this.#flushDebouncedRoomWake(speakerWakeKey);
                return;
            }
            const timer = setTimeout(() => {
                this.#flushDebouncedRoomWake(speakerWakeKey);
            }, delay);
            timer.unref();
            existing.timer = timer;
            return;
        }
        const timer = setTimeout(() => {
            this.#flushDebouncedRoomWake(speakerWakeKey);
        }, this.#wakeDebounceMs);
        timer.unref();
        this.#pendingRoomWakes.set(speakerWakeKey, {
            roomSessionKey,
            senderId: event.sender.userId,
            events: [event],
            startedAtMs: now,
            timer,
        });
    }

    #flushDebouncedRoomWake(speakerWakeKey: string): void {
        const batch = this.#pendingRoomWakes.get(speakerWakeKey);
        if (batch === undefined) return;
        this.#pendingRoomWakes.delete(speakerWakeKey);
        clearTimeout(batch.timer);
        this.#enqueue(batch.roomSessionKey, "room-message", () =>
            this.#onCoalescedRoomMessages(batch.events),
        );
    }

    #flushDebouncedRoomWakesForSession(roomSessionKey: string, excludeKey?: string): void {
        for (const [key, batch] of [...this.#pendingRoomWakes]) {
            if (batch.roomSessionKey === roomSessionKey && key !== excludeKey) {
                this.#flushDebouncedRoomWake(key);
            }
        }
    }

    #flushAllDebouncedWakes(): void {
        for (const key of [...this.#pendingDmWakes.keys()]) {
            this.#flushDebouncedDmWake(key);
        }
        for (const key of [...this.#pendingRoomWakes.keys()]) {
            this.#flushDebouncedRoomWake(key);
        }
    }

    handleLoopState(event: AgentLoopStateEvent): void {
        const key = `${event.ownerId}:${event.workspaceId}:${event.sessionName}`;
        if (event.state === "terminated") {
            this.#stopTyping(key);
            if (event.phase === "idle") {
                this.#settleDisconnectedGatesForSession(
                    event.ownerId,
                    event.workspaceId,
                    event.sessionName,
                );
            }
            return;
        }
        void this.#resolveDeliveryTarget(event.ownerId, event.workspaceId, event.sessionName)
            .then((target) => {
                if (target !== null) {
                    this.#startTyping(key, target.engine, target.roomId, target.threadId);
                }
            })
            .catch(() => undefined);
    }

    async handleStorageChanged(event: StorageChangedEvent): Promise<void> {
        const summary = parseStorageSummary(event);
        if (summary === null) return;
        if (summary.state === "normal" || summary.state === "unlimited") {
            this.#storageWarningSentAtByOwner.delete(event.ownerId);
            return;
        }
        if (summary.state === "exceeded") {
            await this.#notifyOwnerStorageExceeded(
                event.ownerId,
                formatStorageUsageLine(summary),
            );
        }
    }

    async #notifyOwnerStorageExceeded(ownerId: string, usageSummary?: string): Promise<void> {
        const now = this.#now();
        const lastSentAt = this.#storageWarningSentAtByOwner.get(ownerId);
        if (
            lastSentAt !== undefined &&
            this.#storageWarningCooldownMs > 0 &&
            now - lastSentAt < this.#storageWarningCooldownMs
        ) {
            return;
        }
        const engine = this.#lastDmEngineByOwner.get(ownerId) ?? this.#defaultEngine;
        const adapter = this.#adapterFor(engine);
        if (adapter === null) return;
        const ownerChatUserId = await this.#resolveOwnerChatUserId(ownerId, adapter.engine).catch(
            () => null,
        );
        if (ownerChatUserId === null) return;
        this.#storageWarningSentAtByOwner.set(ownerId, now);
        const usagePart =
            usageSummary !== undefined && usageSummary.length > 0 ? ` (${usageSummary})` : "";
        await adapter
            .sendDirectMessage(
                ownerChatUserId,
                `⚠️ **Storage quota reached**${usagePart} — room stream recording and new workspace writes are paused until space is freed.`,
                { format: "markdown" },
            )
            .catch(() => undefined);
    }

    #settleDisconnectedGatesForSession(
        ownerId: string,
        workspaceId: string,
        sessionName: string,
    ): void {
        for (const [reqId, record] of [...this.#pendingProposals]) {
            if (
                !record.settled &&
                record.disconnected &&
                record.ownerId === ownerId &&
                record.proposal.workspaceId === workspaceId &&
                record.proposal.sessionName === sessionName
            ) {
                record.settled = true;
                this.#pendingProposals.delete(reqId);
                const adapter = this.#adapterFor(record.engine);
                void adapter
                    ?.editMessage?.(
                        record.roomId,
                        record.messageId,
                        `${record.summaryMarkdown}\n\n*Resolved elsewhere or expired.*`,
                        { format: "markdown", buttons: [] },
                    )
                    .catch(() => undefined);
                if (record.groupNotice !== undefined) {
                    void adapter
                        ?.editMessage?.(
                            record.groupNotice.roomId,
                            record.groupNotice.messageId,
                            "*Approval resolved elsewhere or expired.*",
                            { format: "markdown", buttons: [] },
                        )
                        .catch(() => undefined);
                }
            }
        }
        for (const [reqId, record] of [...this.#pendingElicitations]) {
            if (
                !record.settled &&
                record.disconnected &&
                record.ownerId === ownerId &&
                record.elicitation.workspaceId === workspaceId &&
                record.elicitation.sessionName === sessionName
            ) {
                record.settled = true;
                this.#pendingElicitations.delete(reqId);
                if (this.#activeTextElicitationByOwner.get(record.ownerId) === record) {
                    this.#activeTextElicitationByOwner.delete(record.ownerId);
                }
                const adapter = this.#adapterFor(record.engine);
                const statusNote =
                    record.elicitation.kind === "url"
                        ? "*Completed or dismissed.*"
                        : "*Resolved elsewhere or expired.*";
                void adapter
                    ?.editMessage?.(
                        record.roomId,
                        record.messageId,
                        `${record.summaryMarkdown}\n\n${statusNote}`,
                        { format: "markdown", buttons: [] },
                    )
                    .catch(() => undefined);
            }
        }
    }

    async handleWorkspaceDeleted(event: WorkspaceDeletedEvent): Promise<void> {
        const typingPrefix = `${event.ownerId}:${event.workspaceId}:`;
        for (const key of [...this.#typingHandles.keys()]) {
            if (key.startsWith(typingPrefix)) {
                this.#stopTyping(key);
            }
        }
        const deleted = await this.#store.deleteWorkspaceByOwnerAndId(
            event.ownerId,
            event.workspaceId,
            event.daemonWorkspaceId,
        );
        await this.#store.clearDmPreferenceForWorkspace(event.ownerId, event.workspaceId);
        if (deleted !== null && deleted.workspaceId !== event.workspaceId) {
            await this.#store.clearDmPreferenceForWorkspace(event.ownerId, deleted.workspaceId);
        }
        if (deleted !== null && deleted.kind === "group" && deleted.active && deleted.roomId !== null) {
            const adapter = this.#adapterFor(deleted.engine);
            await adapter
                ?.sendMessage(
                    deleted.roomId,
                    `Plurnk workspace "${deleted.workspaceId}" was deleted, so @${this.#botHandle} has unlinked this room. Run /bind to attach another workspace.`,
                )
                .catch(() => undefined);
        }
    }

    async handleWorkspaceRenamed(event: WorkspaceRenamedEvent): Promise<void> {
        if (event.previousName !== null) {
            const typingPrefix = `${event.ownerId}:${event.previousName}:`;
            for (const key of [...this.#typingHandles.keys()]) {
                if (key.startsWith(typingPrefix)) {
                    this.#stopTyping(key);
                }
            }
        }
        await this.#store.renameWorkspace?.(
            event.ownerId,
            event.daemonWorkspaceId,
            event.previousName,
            event.newName,
        );
    }

    async deliverProposal(proposal: AgentProposalRequest): Promise<void> {
        const workspace = await this.#store.getWorkspaceByOwnerAndId(
            proposal.ownerId,
            proposal.workspaceId,
        );
        const engine =
            workspace?.engine ??
            this.#lastDmEngineByOwner.get(proposal.ownerId) ??
            this.#defaultEngine;
        const adapter = this.#adapterFor(engine);
        if (adapter === null) {
            throw new Error(`Chat adapter '${engine}' is not configured for proposal delivery.`);
        }
        const target = await this.#resolveDeliveryTarget(
            proposal.ownerId,
            proposal.workspaceId,
            proposal.sessionName,
        );
        if (target === null) {
            throw new Error(
                `No active chat delivery target for ${proposal.ownerId}/${proposal.workspaceId}#${proposal.sessionName}.`,
            );
        }
        const ownerChatUserId = await this.#resolveOwnerChatUserId(proposal.ownerId, adapter.engine);
        if (ownerChatUserId === null) {
            throw new Error(
                `No ${adapter.engine} user identity resolved for owner ${proposal.ownerId}.`,
            );
        }

        for (const [reqId, existing] of this.#pendingProposals) {
            const sameIdentity =
                proposal.logEntryId !== null
                    ? existing.proposal.logEntryId === proposal.logEntryId
                    : existing.proposal.title === proposal.title &&
                      existing.proposal.target === proposal.target;
            if (
                !existing.settled &&
                existing.disconnected &&
                existing.ownerId === proposal.ownerId &&
                existing.proposal.workspaceId === proposal.workspaceId &&
                existing.proposal.sessionName === proposal.sessionName &&
                sameIdentity
            ) {
                existing.proposal = proposal;
                existing.disconnected = false;
                this.#attachProposalAbort(reqId, existing, adapter);
                return;
            }
        }

        const isGroupTarget = target.kind === "group";
        const header = isGroupTarget
            ? `**Approval requested** (*${sanitizeMarkdownInline(workspace?.label ?? proposal.workspaceId)}* · ${formatInlineCode(`#${proposal.sessionName}`)})`
            : "**Approval requested**";
        const lines = [header, formatInlineCode(proposal.title)];
        if (proposal.description !== undefined && proposal.description.length > 0) {
            lines.push(proposal.description.slice(0, 400));
        }
        const summaryMarkdown = lines.join("\n");

        const rawWebUrl =
            this.#backend.buildWebSessionUrl?.(proposal.workspaceId, proposal.sessionName) ?? null;
        const webUrl = rawWebUrl !== null && isSafeHttpsUrl(rawWebUrl) ? rawWebUrl : null;
        const actionRow =
            proposal.allowAlwaysAvailable === true
                ? [
                      { text: "✅ Approve", callbackData: `prop:a:${proposal.requestId}` },
                      { text: "🔓 Always", callbackData: `prop:aa:${proposal.requestId}` },
                      { text: "❌ Reject", callbackData: `prop:r:${proposal.requestId}` },
                  ]
                : [
                      { text: "✅ Approve", callbackData: `prop:a:${proposal.requestId}` },
                      { text: "❌ Reject", callbackData: `prop:r:${proposal.requestId}` },
                  ];
        const buttons: ChatButtonGrid =
            webUrl !== null ? [actionRow, [{ text: "🌐 Review in Web", url: webUrl }]] : [actionRow];

        // Approval cards and Approve/Reject buttons are sent exclusively to the owner's private DM.
        let dmSent: { readonly roomId: string; readonly messageId: string | null };
        try {
            dmSent = await adapter.sendDirectMessage(ownerChatUserId, summaryMarkdown, {
                format: "markdown",
                buttons,
                urgent: true,
                ...(!isGroupTarget && proposal.replyToMessageId !== undefined
                    ? { replyToMessageId: proposal.replyToMessageId }
                    : {}),
            });
        } catch (error) {
            if (!isGroupTarget) {
                throw error;
            }
            this.#onError?.("proposal-dm-delivery", error);
            const fallbackText =
                webUrl !== null
                    ? `⏳ Owner approval required — open a private DM with @${this.#botHandle} (/start) to receive approval cards, or review in Web.`
                    : `⏳ Owner approval required — open a private DM with @${this.#botHandle} (/start) to receive approval cards.`;
            const fallbackId = await adapter
                .sendMessage(target.roomId, fallbackText, {
                    ...(webUrl !== null
                        ? { buttons: [[{ text: "🌐 Review in Web", url: webUrl }]] }
                        : {}),
                    ...(target.threadId !== null ? { threadId: target.threadId } : {}),
                    ...(proposal.replyToMessageId !== undefined
                        ? { replyToMessageId: proposal.replyToMessageId }
                        : {}),
                })
                .catch(() => null);
            if (fallbackId !== null) {
                const onFallbackAbort = (): void => {
                    if (proposal.signal.reason === "disconnected") return;
                    void adapter
                        .editMessage?.(
                            target.roomId,
                            fallbackId,
                            "*Approval resolved elsewhere or expired.*",
                            { format: "markdown", buttons: [] },
                        )
                        .catch(() => undefined);
                };
                if (proposal.signal.aborted) {
                    onFallbackAbort();
                } else {
                    proposal.signal.addEventListener("abort", onFallbackAbort, { once: true });
                }
            }
            return;
        }
        if (dmSent.messageId === null) {
            throw new Error("Chat adapter did not return a messageId for proposal card.");
        }

        let groupNotice: PendingProposalRecord["groupNotice"];
        if (isGroupTarget) {
            const noticeId = await adapter
                .sendMessage(target.roomId, "⏳ Waiting for owner approval in private DM…", {
                    ...(target.threadId !== null ? { threadId: target.threadId } : {}),
                    ...(proposal.replyToMessageId !== undefined
                        ? { replyToMessageId: proposal.replyToMessageId }
                        : {}),
                })
                .catch(() => null);
            if (noticeId !== null) {
                groupNotice = { roomId: target.roomId, messageId: noticeId };
            }
        }

        const record: PendingProposalRecord = {
            ownerId: proposal.ownerId,
            ownerChatUserId,
            engine: adapter.engine,
            roomId: dmSent.roomId,
            messageId: dmSent.messageId,
            summaryMarkdown,
            ...(groupNotice !== undefined ? { groupNotice } : {}),
            proposal,
            disconnected: false,
            settled: false,
        };
        this.#pendingProposals.set(proposal.requestId, record);
        this.#attachProposalAbort(proposal.requestId, record, adapter);
    }

    #attachProposalAbort(
        requestId: string,
        record: PendingProposalRecord,
        adapter: ChatAdapter,
    ): void {
        const currentProposal = record.proposal;
        const onAbort = (): void => {
            if (record.settled || record.proposal !== currentProposal) return;
            if (currentProposal.signal.reason === "disconnected") {
                record.disconnected = true;
                return;
            }
            record.settled = true;
            this.#pendingProposals.delete(requestId);
            void adapter
                .editMessage?.(
                    record.roomId,
                    record.messageId,
                    `${record.summaryMarkdown}\n\n*Resolved elsewhere or expired.*`,
                    { format: "markdown", buttons: [] },
                )
                .catch(() => undefined);
            if (record.groupNotice !== undefined) {
                void adapter
                    .editMessage?.(
                        record.groupNotice.roomId,
                        record.groupNotice.messageId,
                        "*Approval resolved elsewhere or expired.*",
                        { format: "markdown", buttons: [] },
                    )
                    .catch(() => undefined);
            }
        };
        if (currentProposal.signal.aborted) {
            onAbort();
        } else {
            currentProposal.signal.addEventListener("abort", onAbort, { once: true });
        }
    }

    async deliverElicitation(elicitation: AgentElicitationRequest): Promise<void> {
        const engine =
            this.#lastDmEngineByOwner.get(elicitation.ownerId) ?? this.#defaultEngine;
        const adapter = this.#adapterFor(engine);
        if (adapter === null) {
            throw new Error(`Chat adapter '${engine}' is not configured for elicitation delivery.`);
        }
        const ownerChatUserId = await this.#resolveOwnerChatUserId(
            elicitation.ownerId,
            adapter.engine,
        );
        if (ownerChatUserId === null) {
            throw new Error(
                `No ${adapter.engine} user identity resolved for owner ${elicitation.ownerId}.`,
            );
        }

        for (const [reqId, existing] of this.#pendingElicitations) {
            const sameElicitation =
                elicitation.kind === "url" && existing.elicitation.kind === "url"
                    ? existing.elicitation.elicitationId === elicitation.elicitationId
                    : elicitation.kind === "form" && existing.elicitation.kind === "form"
                      ? existing.elicitation.fieldName === elicitation.fieldName &&
                        existing.elicitation.message === elicitation.message
                      : false;
            if (
                !existing.settled &&
                existing.disconnected &&
                existing.ownerId === elicitation.ownerId &&
                existing.elicitation.workspaceId === elicitation.workspaceId &&
                existing.elicitation.sessionName === elicitation.sessionName &&
                sameElicitation
            ) {
                existing.elicitation = elicitation;
                existing.disconnected = false;
                if (existing.expectsFreeText) {
                    this.#activeTextElicitationByOwner.set(existing.ownerId, existing);
                }
                this.#attachElicitationAbort(reqId, existing, adapter);
                return;
            }
        }

        const contextLabel = formatInlineCode(
            `${elicitation.workspaceId}#${elicitation.sessionName}`,
        );
        let summaryMarkdown: string;
        let buttons: ChatButtonGrid;
        let expectsFreeText = false;

        if (elicitation.kind === "url") {
            summaryMarkdown = [
                `**Action required** — ${contextLabel}`,
                elicitation.message.slice(0, 600),
            ].join("\n");
            buttons = [
                [{ text: "🔗 Open link", url: elicitation.url }],
                [{ text: "❌ Cancel", callbackData: `elic:x:${elicitation.requestId}` }],
            ];
        } else if (elicitation.choices !== undefined && elicitation.choices.length > 0) {
            const lines = [
                `**Question** — ${contextLabel}`,
                elicitation.message.slice(0, 600),
            ];
            const described = elicitation.choices.filter(
                (c) => c.description !== undefined && c.description.length > 0,
            );
            if (described.length > 0) {
                lines.push(
                    "",
                    ...described
                        .slice(0, 8)
                        .map(
                            (c) =>
                                `• **${sanitizeMarkdownInline(c.title)}** — ${c.description!}`,
                        ),
                );
            }
            summaryMarkdown = lines.join("\n");
            const rows: Array<Array<{ readonly text: string; readonly callbackData: string }>> = [];
            for (let i = 0; i < elicitation.choices.length; i += 2) {
                rows.push(
                    elicitation.choices.slice(i, i + 2).map((choice, offset) => ({
                        text: choice.title.slice(0, 48),
                        callbackData: `elic:c:${elicitation.requestId}:${i + offset}`,
                    })),
                );
            }
            rows.push([{ text: "❌ Cancel", callbackData: `elic:x:${elicitation.requestId}` }]);
            buttons = rows;
        } else {
            expectsFreeText = true;
            summaryMarkdown = [
                `**Question** — ${contextLabel}`,
                elicitation.message.slice(0, 600),
                "",
                "*Reply below to answer, or tap Cancel (/cancel).*",
            ].join("\n");
            buttons = [[{ text: "❌ Cancel", callbackData: `elic:x:${elicitation.requestId}` }]];
        }

        const replyToMessageId =
            !isGroupSessionName(elicitation.sessionName) &&
            elicitation.replyToMessageId !== undefined &&
            (adapter.isValidMessageId?.(elicitation.replyToMessageId) ?? true)
                ? elicitation.replyToMessageId
                : undefined;
        const dmSent = await adapter.sendDirectMessage(ownerChatUserId, summaryMarkdown, {
            format: "markdown",
            buttons,
            urgent: true,
            ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
        });
        if (dmSent.messageId === null) {
            throw new Error("Chat adapter did not return a messageId for elicitation card.");
        }

        const record: PendingElicitationRecord = {
            ownerId: elicitation.ownerId,
            ownerChatUserId,
            engine: adapter.engine,
            roomId: dmSent.roomId,
            messageId: dmSent.messageId,
            summaryMarkdown,
            elicitation,
            expectsFreeText,
            disconnected: false,
            settled: false,
        };
        this.#pendingElicitations.set(elicitation.requestId, record);
        if (expectsFreeText) {
            this.#activeTextElicitationByOwner.set(elicitation.ownerId, record);
        }
        this.#attachElicitationAbort(elicitation.requestId, record, adapter);
    }

    #attachElicitationAbort(
        requestId: string,
        record: PendingElicitationRecord,
        adapter: ChatAdapter,
    ): void {
        const currentElicitation = record.elicitation;
        const onAbort = (): void => {
            if (record.settled || record.elicitation !== currentElicitation) return;
            if (currentElicitation.signal.reason === "disconnected") {
                record.disconnected = true;
                return;
            }
            record.settled = true;
            this.#pendingElicitations.delete(requestId);
            if (this.#activeTextElicitationByOwner.get(record.ownerId) === record) {
                this.#activeTextElicitationByOwner.delete(record.ownerId);
            }
            const statusNote =
                currentElicitation.kind === "url"
                    ? "*Completed or dismissed.*"
                    : "*Resolved elsewhere or expired.*";
            void adapter
                .editMessage?.(
                    record.roomId,
                    record.messageId,
                    `${record.summaryMarkdown}\n\n${statusNote}`,
                    { format: "markdown", buttons: [] },
                )
                .catch(() => undefined);
        };
        if (currentElicitation.signal.aborted) {
            onAbort();
        } else {
            currentElicitation.signal.addEventListener("abort", onAbort, { once: true });
        }
    }

    async deliverAcpReply(reply: AgentReplyEvent): Promise<void> {
        const typingKey = `${reply.ownerId}:${reply.workspaceId}:${reply.sessionName}`;
        if (reply.targetActorId === undefined && (reply.op === "done" || reply.op === "fail")) {
            this.#stopTyping(typingKey);
        }

        const formattedText = formatAgentReplyMarkdown(reply);
        const attachments = reply.attachments ?? [];

        if (reply.targetActorId === undefined && reply.sessionName === INLINE_SESSION_NAME) {
            const pending = this.#findPendingInlineTurn(reply);
            if (pending !== null) {
                await this.#deliverInlineReply(pending, { ...reply, text: formattedText });
                return;
            }
        }

        const workspace = await this.#store.getWorkspaceByOwnerAndId(
            reply.ownerId,
            reply.workspaceId,
        );

        if (reply.targetActorId !== undefined) {
            const engine =
                this.#lastDmEngineByOwner.get(reply.ownerId) ??
                workspace?.engine ??
                this.#defaultEngine;
            const adapter = this.#adapterFor(engine);
            if (adapter === null) return;
            const ownerChatUserId = await this.#resolveOwnerChatUserId(
                reply.ownerId,
                adapter.engine,
            );
            const isOwnerTarget =
                reply.targetActorId === reply.ownerId ||
                (ownerChatUserId !== null && reply.targetActorId === ownerChatUserId);
            if (!isOwnerTarget || ownerChatUserId === null) {
                this.#onError?.(
                    "proactive-actor-refused",
                    new Error(
                        `Refused proactive acp://${reply.targetActorId} DM from workspace '${reply.workspaceId}': target is not the workspace owner.`,
                    ),
                );
                return;
            }
            await this.#deliverDirectReply(
                reply.ownerId,
                adapter,
                ownerChatUserId,
                reply,
                formattedText,
                attachments,
            );
            return;
        }

        if (
            workspace !== null &&
            workspace.kind === "group" &&
            isGroupSessionName(reply.sessionName)
        ) {
            if (!workspace.active || workspace.roomId === null) {
                return;
            }
            const adapter = this.#adapterFor(workspace.engine);
            if (adapter === null) return;
            const threadId = threadIdFromSessionName(reply.sessionName);
            await this.#deliverGroupReply(
                workspace,
                adapter,
                workspace.roomId,
                threadId,
                reply,
                formattedText,
                attachments,
            );
            return;
        }

        const dmPref = await this.#store.getDmPreference(reply.ownerId);
        const matchesActiveDmSession =
            dmPref !== null &&
            dmPref.activeWorkspaceId === reply.workspaceId &&
            dmPref.activeSessionName === reply.sessionName;
        if (reply.sessionName === DM_SESSION_NAME || matchesActiveDmSession) {
            const engine =
                this.#lastDmEngineByOwner.get(reply.ownerId) ??
                workspace?.engine ??
                this.#defaultEngine;
            const adapter = this.#adapterFor(engine);
            if (adapter === null) return;
            const ownerChatUserId = await this.#resolveOwnerChatUserId(
                reply.ownerId,
                adapter.engine,
            );
            if (ownerChatUserId === null) return;
            await this.#deliverDirectReply(
                reply.ownerId,
                adapter,
                ownerChatUserId,
                reply,
                formattedText,
                attachments,
            );
        }
    }

    #canInlineSingleMediaCaption(
        reply: Pick<AgentReplyEvent, "text" | "data">,
        formattedText: string,
    ): boolean {
        const trimmed = formattedText.trim();
        if (trimmed.length === 0) return false;
        if (trimmed.length > 900) return false;
        if (Object.hasOwn(reply, "data") && reply.data !== undefined) return false;
        return !isStandaloneJsonPayload(reply.text);
    }

    async #deliverGroupReply(
        workspace: BoundWorkspace,
        adapter: ChatAdapter,
        roomId: string,
        threadId: string | null,
        reply: AgentReplyEvent,
        formattedText: string,
        attachments: readonly ReplyAttachment[],
    ): Promise<void> {
        const hasText = formattedText.trim().length > 0;
        const baseSendOptions: ChatSendOptions = {
            format: "markdown",
            ...(threadId !== null ? { threadId } : {}),
            ...(reply.replyToMessageId !== undefined
                ? { replyToMessageId: reply.replyToMessageId }
                : {}),
        };

        if (attachments.length === 0) {
            if (!hasText) return;
            const sentMessageId = await adapter.sendMessage(roomId, formattedText, baseSendOptions);
            await this.recordOutboundGroupMessage(
                workspace,
                reply.text,
                sentMessageId,
                Math.floor(Date.now() / 1000),
                reply.replyToMessageId ?? null,
                reply.sessionName,
            );
            return;
        }

        if (adapter.sendMedia === undefined) {
            const notes = attachments.map(
                (att) => `[Attachment unsupported on ${adapter.engine}: ${att.name}]`,
            );
            const fallbackBody = [formattedText.trim(), ...notes]
                .filter((part) => part.length > 0)
                .join("\n");
            const sentMessageId = await adapter.sendMessage(roomId, fallbackBody, baseSendOptions);
            await this.recordOutboundGroupMessage(
                workspace,
                fallbackBody,
                sentMessageId,
                Math.floor(Date.now() / 1000),
                reply.replyToMessageId ?? null,
                reply.sessionName,
            );
            return;
        }

        if (
            attachments.length === 1 &&
            (!hasText || this.#canInlineSingleMediaCaption(reply, formattedText))
        ) {
            const att = attachments[0]!;
            const kind = classifyOutboundMediaKind(att.mimeType, att.name, att.bytes.byteLength);
            const sentId = await adapter.sendMedia(roomId, {
                kind,
                media: { bytes: att.bytes, fileName: att.name, mimeType: att.mimeType },
                ...(hasText ? { caption: formattedText, format: "markdown" } : {}),
                ...(threadId !== null ? { threadId } : {}),
                ...(reply.replyToMessageId !== undefined
                    ? { replyToMessageId: reply.replyToMessageId }
                    : {}),
            });
            await this.recordOutboundGroupMessage(
                workspace,
                hasText ? `${reply.text.trim()} [${kind}: ${att.name}]` : `[Sent ${kind}: ${att.name}]`,
                sentId,
                Math.floor(Date.now() / 1000),
                reply.replyToMessageId ?? null,
                reply.sessionName,
            );
            return;
        }

        if (hasText) {
            const sentMessageId = await adapter.sendMessage(roomId, formattedText, baseSendOptions);
            await this.recordOutboundGroupMessage(
                workspace,
                reply.text,
                sentMessageId,
                Math.floor(Date.now() / 1000),
                reply.replyToMessageId ?? null,
                reply.sessionName,
            );
        }

        for (const [idx, att] of attachments.entries()) {
            const kind = classifyOutboundMediaKind(att.mimeType, att.name, att.bytes.byteLength);
            const sentId = await adapter.sendMedia(roomId, {
                kind,
                media: { bytes: att.bytes, fileName: att.name, mimeType: att.mimeType },
                ...(threadId !== null ? { threadId } : {}),
                ...(!hasText && idx === 0 && reply.replyToMessageId !== undefined
                    ? { replyToMessageId: reply.replyToMessageId }
                    : {}),
            });
            await this.recordOutboundGroupMessage(
                workspace,
                `[Sent ${kind}: ${att.name}]`,
                sentId,
                Math.floor(Date.now() / 1000),
                !hasText && idx === 0 ? (reply.replyToMessageId ?? null) : null,
                reply.sessionName,
            );
        }
    }

    async #deliverDirectReply(
        ownerId: string,
        adapter: ChatAdapter,
        ownerChatUserId: string,
        reply: AgentReplyEvent,
        formattedText: string,
        attachments: readonly ReplyAttachment[],
    ): Promise<void> {
        const hasText = formattedText.trim().length > 0;
        const baseSendOptions: ChatSendOptions = {
            format: "markdown",
            ...(reply.replyToMessageId !== undefined
                ? { replyToMessageId: reply.replyToMessageId }
                : {}),
        };

        if (attachments.length === 0) {
            if (!hasText) return;
            const sent = await adapter.sendDirectMessage(
                ownerChatUserId,
                formattedText,
                baseSendOptions,
            );
            this.#lastDmRoomIdByOwner.set(ownerId, sent.roomId);
            return;
        }

        if (adapter.sendMedia === undefined) {
            const notes = attachments.map(
                (att) => `[Attachment unsupported on ${adapter.engine}: ${att.name}]`,
            );
            const fallbackBody = [formattedText.trim(), ...notes]
                .filter((part) => part.length > 0)
                .join("\n");
            const sent = await adapter.sendDirectMessage(
                ownerChatUserId,
                fallbackBody,
                baseSendOptions,
            );
            this.#lastDmRoomIdByOwner.set(ownerId, sent.roomId);
            return;
        }

        let mediaRoomId = this.#lastDmRoomIdByOwner.get(ownerId) ?? ownerChatUserId;
        if (
            attachments.length === 1 &&
            (!hasText || this.#canInlineSingleMediaCaption(reply, formattedText))
        ) {
            const att = attachments[0]!;
            const kind = classifyOutboundMediaKind(att.mimeType, att.name, att.bytes.byteLength);
            await adapter.sendMedia(mediaRoomId, {
                kind,
                media: { bytes: att.bytes, fileName: att.name, mimeType: att.mimeType },
                ...(hasText ? { caption: formattedText, format: "markdown" } : {}),
                ...(reply.replyToMessageId !== undefined
                    ? { replyToMessageId: reply.replyToMessageId }
                    : {}),
            });
            return;
        }

        if (hasText) {
            const sent = await adapter.sendDirectMessage(
                ownerChatUserId,
                formattedText,
                baseSendOptions,
            );
            mediaRoomId = sent.roomId;
            this.#lastDmRoomIdByOwner.set(ownerId, sent.roomId);
        }

        for (const [idx, att] of attachments.entries()) {
            const kind = classifyOutboundMediaKind(att.mimeType, att.name, att.bytes.byteLength);
            await adapter.sendMedia(mediaRoomId, {
                kind,
                media: { bytes: att.bytes, fileName: att.name, mimeType: att.mimeType },
                ...(!hasText && idx === 0 && reply.replyToMessageId !== undefined
                    ? { replyToMessageId: reply.replyToMessageId }
                    : {}),
            });
        }
    }

    async recordOutboundGroupMessage(
        workspace: BoundWorkspace,
        text: string,
        messageId: string | null,
        dateSec: number,
        replyToMessageId: string | null = null,
        sessionName: string = GROUP_SESSION_NAME,
    ): Promise<void> {
        const trimmed = text.trim();
        if (workspace.kind !== "group" || trimmed.length === 0) {
            return;
        }
        const resolvedSession = isGroupSessionName(sessionName) ? sessionName : GROUP_SESSION_NAME;
        const line = formatTranscriptRecord({
            messageId,
            replyToMessageId,
            dateSec,
            sender: {
                engine: workspace.engine,
                userId: "bot",
                username: this.#botHandle,
                displayName: `@${this.#botHandle}`,
                isBot: true,
            },
            text: trimmed,
        });

        try {
            const service = await this.#backend.ensureService(
                workspace.ownerId,
                workspace.workspaceId,
            );
            await this.#appendPassiveStreamLine(workspace, service, resolvedSession, line);
        } catch (error) {
            this.#onError?.("passive-stream-append", error);
        }
    }

    async #refreshWorkspaceMcpCatalog(workspace: BoundWorkspace): Promise<void> {
        if (this.#mcpAlias === null || this.#acpBridge.refreshWorkspaceMcpCatalog === undefined) {
            return;
        }
        try {
            const service = await this.#backend.ensureService(
                workspace.ownerId,
                workspace.workspaceId,
            );
            await this.#acpBridge.refreshWorkspaceMcpCatalog({
                ...this.#serviceTarget(workspace.ownerId, service),
                workspaceId: workspace.workspaceId,
                ...(workspace.daemonWorkspaceId !== null
                    ? { daemonWorkspaceId: workspace.daemonWorkspaceId }
                    : {}),
                alias: this.#mcpAlias,
            });
        } catch (error) {
            this.#onError?.("mcp-catalog-refresh", error);
        }
    }

    async #notifyOwnerOrRoom(
        ownerId: string | null,
        room: ChatRoomProfile,
        text: string,
    ): Promise<void> {
        const adapter = this.#adapterFor(room.engine);
        if (adapter === null) return;
        if (room.roomType === "channel") {
            if (ownerId === null) return;
            const ownerChatUserId = await this.#resolveOwnerChatUserId(
                ownerId,
                room.engine,
            ).catch(() => null);
            if (ownerChatUserId !== null) {
                await adapter.sendDirectMessage(ownerChatUserId, text).catch(() => undefined);
            }
            return;
        }
        await adapter.sendMessage(room.roomId, text).catch(() => undefined);
    }

    async #onBotRoomJoined(
        event: Extract<ChatInboundEvent, { readonly kind: "bot_room_joined" }>,
    ): Promise<void> {
        const adapter = this.#adapterFor(event.room.engine);
        if (adapter === null) return;
        adapter.invalidateRoomCache?.(event.room.roomId);

        const existingRoomRow = await this.#store.getWorkspaceByRoom(
            event.room.engine,
            event.room.roomId,
        );
        const isInPlaceBotRoleChange =
            (event.previousBotRole === "member" || event.previousBotRole === "admin") &&
            existingRoomRow !== null &&
            existingRoomRow.active;
        if (isInPlaceBotRoleChange) {
            if (this.#isDisallowedPublicRoom(event.room)) {
                await this.#pauseRoomForPublicVisibility(event.room);
                return;
            }
            await this.#refreshWorkspaceMcpCatalog(existingRoomRow);
            if (
                event.room.roomType !== "channel" &&
                event.botRole !== undefined &&
                event.botRole !== event.previousBotRole &&
                adapter.formatBotRoleChangeNotice !== undefined
            ) {
                const notice = adapter.formatBotRoleChangeNotice(
                    this.#botHandle,
                    event.previousBotRole,
                    event.botRole,
                );
                if (notice !== null && notice.length > 0) {
                    await adapter.sendMessage(event.room.roomId, notice);
                }
            }
            return;
        }

        let ownerId: string | null = null;
        if (event.actor !== null) {
            ownerId = await this.#backend.authorizeOwner(event.actor);
            if (ownerId === null) {
                if (this.#backend.announceRefusal !== false && event.room.roomType !== "channel") {
                    await adapter.sendMessage(
                        event.room.roomId,
                        `@${this.#botHandle} is a private instance and only its configured owner can link rooms.`,
                    );
                }
                return;
            }
            const role = await adapter.getMemberRole(event.room.roomId, event.actor.userId);
            if (role !== "admin") {
                if (event.room.roomType !== "channel") {
                    await adapter.sendMessage(
                        event.room.roomId,
                        `Only a room administrator can link @${this.#botHandle} to a Plurnk workspace.`,
                    );
                }
                return;
            }
        } else {
            // Broadcast channel / anonymous promotion fallback: verify via listRoomAdmins.
            const admins = await adapter.listRoomAdmins(event.room.roomId).catch(() => []);
            const matchedOwners = new Set<string>();
            for (const admin of admins) {
                const candidateOwner = await this.#backend.authorizeOwner(admin);
                if (candidateOwner !== null) {
                    matchedOwners.add(candidateOwner);
                }
            }
            if (matchedOwners.size !== 1) {
                return;
            }
            ownerId = matchedOwners.values().next().value ?? null;
            if (ownerId === null) return;
        }

        if (this.#isDisallowedPublicRoom(event.room)) {
            await this.#notifyOwnerOrRoom(
                ownerId,
                event.room,
                this.#publicRoomRefusalMessage(this.#publicRoomHandle(event.room)),
            );
            return;
        }

        let workspaceId: string;
        if (existingRoomRow !== null && existingRoomRow.ownerId === ownerId) {
            workspaceId = existingRoomRow.workspaceId;
        } else {
            if (existingRoomRow !== null) {
                await this.#store.detachRoomFromWorkspace(event.room.engine, event.room.roomId);
            }
            const existingIds = new Set<string>();
            for (const ws of await this.#store.listWorkspacesByOwner(ownerId)) {
                existingIds.add(ws.workspaceId);
            }
            for (const ws of await this.#discoverRemoteWorkspaces(ownerId)) {
                existingIds.add(ws.name);
            }
            workspaceId = deriveGroupWorkspaceId(
                this.#botHandle,
                event.room.title,
                event.room.roomId,
                existingIds,
            );
        }

        const boundWs = await this.#store.upsertWorkspace({
            ownerId,
            workspaceId,
            label: event.room.title,
            kind: "group",
            engine: event.room.engine,
            roomId: event.room.roomId,
            active: true,
        });
        this.#markOwnerAdminVerified(event.room.engine, event.room.roomId, ownerId);
        await this.#refreshWorkspaceMcpCatalog(boundWs);

        if (event.room.roomType === "channel") {
            const channelNotice =
                `📢 Broadcast channel "${event.room.title}" is now linked to Plurnk workspace "${workspaceId}". ` +
                "Channel posts stream into the workspace transcript; use /use " +
                `${workspaceId} here in DM to draft, publish, or manage the channel.`;
            await this.#notifyOwnerOrRoom(ownerId, event.room, channelNotice);
            return;
        }

        const disclosure =
            adapter.formatJoinDisclosure !== undefined
                ? adapter.formatJoinDisclosure({
                      botHandle: this.#botHandle,
                      workspaceId,
                      ...(event.botRole !== undefined ? { botRole: event.botRole } : {}),
                      groupWake: this.#groupWake,
                      discoverRemoteWorkspaces: this.#backend.discoverRemoteWorkspaces === true,
                      webHomeUrl: this.#backend.webHomeUrl ?? null,
                  })
                : this.#defaultJoinDisclosure();
        await adapter.sendMessage(event.room.roomId, disclosure);
    }

    #defaultJoinDisclosure(): string {
        const webHomeUrl = this.#backend.webHomeUrl?.trim() ?? "";
        const originClause = webHomeUrl.length > 0 ? `, from ${webHomeUrl}` : "";
        const intro = `Hello, I'm @${this.#botHandle}${originClause}`;
        const body =
            this.#groupWake === "owners"
                ? "I will remember everything in here and respond to tagged questions from the workspace owner unless removed."
                : "I will remember everything in here and respond to tagged questions unless removed.";
        return `${intro}\n\n${body}`;
    }

    async #onBotRoomLeft(engine: ChatEngine, roomId: string): Promise<void> {
        await this.#store.deactivateWorkspaceByRoom(engine, roomId);
        this.#clearOwnerAdminCacheForRoom(engine, roomId);
    }

    async #pauseRoomForOwnerDemotion(
        engine: ChatEngine,
        roomId: string,
        roomType?: ChatRoomProfile["roomType"],
    ): Promise<void> {
        const existing = await this.#store.getWorkspaceByRoom(engine, roomId);
        await this.#store.deactivateWorkspaceByRoom(engine, roomId);
        this.#clearOwnerAdminCacheForRoom(engine, roomId);
        if (existing !== null) {
            await this.#refreshWorkspaceMcpCatalog(existing);
        }

        const adapter = this.#adapterFor(engine);
        if (adapter !== null) {
            const text =
                `The deploying admin is no longer an administrator in "${existing?.label ?? roomId}", so @${this.#botHandle} ` +
                "has paused live delivery for this room (the previous workspace remains safely preserved). " +
                `Another room admin may remove and re-add @${this.#botHandle} to link a fresh workspace.`;
            if (roomType === "channel") {
                if (existing !== null) {
                    await this.#notifyOwnerOrRoom(
                        existing.ownerId,
                        { engine, roomId, title: existing.label, roomType: "channel" },
                        text,
                    );
                }
                return;
            }
            await adapter.sendMessage(roomId, text);
        }
    }

    async #onMemberUpdated(
        event: Extract<ChatInboundEvent, { readonly kind: "member_updated" }>,
    ): Promise<void> {
        const workspace = await this.#store.getWorkspaceByRoom(
            event.room.engine,
            event.room.roomId,
        );
        if (workspace === null || !workspace.active) return;

        const ownerChatUserId = await this.#resolveOwnerChatUserId(
            workspace.ownerId,
            event.room.engine,
        );
        if (ownerChatUserId === null || event.member.userId !== ownerChatUserId) return;

        if (event.role === "admin") {
            this.#markOwnerAdminVerified(event.room.engine, event.room.roomId, workspace.ownerId);
            return;
        }
        await this.#pauseRoomForOwnerDemotion(
            event.room.engine,
            event.room.roomId,
            event.room.roomType,
        );
    }

    #roomSessionReference(
        engine: ChatEngine,
        roomId: string,
        threadId: string | null,
    ): SessionExternalReference {
        return {
            namespace: engine,
            reference: threadId !== null ? `${roomId}#${threadId}` : roomId,
        };
    }

    async #unbindRoomReference(
        ownerId: string,
        workspaceId: string,
        engine: ChatEngine,
        roomId: string,
    ): Promise<void> {
        if (this.#acpBridge.unbindSessionReference === undefined) return;
        try {
            const service = await this.#backend.ensureService(ownerId, workspaceId);
            await this.#acpBridge.unbindSessionReference({
                ...this.#serviceTarget(ownerId, service),
                namespace: engine,
                reference: roomId,
            });
        } catch (error) {
            this.#onError?.("session-reference-unbind", error);
        }
    }

    async #onRoomMigrated(
        engine: ChatEngine,
        oldRoomId: string,
        newRoomId: string,
    ): Promise<void> {
        const existing = await this.#store.getWorkspaceByRoom(engine, oldRoomId);
        this.#clearOwnerAdminCacheForRoom(engine, oldRoomId);
        await this.#store.migrateWorkspaceRoom(engine, oldRoomId, newRoomId);
        if (existing !== null) {
            await this.#unbindRoomReference(
                existing.ownerId,
                existing.workspaceId,
                engine,
                oldRoomId,
            );
        }
    }

    async #onTopicUpdated(
        event: Extract<ChatInboundEvent, { readonly kind: "topic_updated" }>,
    ): Promise<void> {
        const workspace = await this.#store.getWorkspaceByRoom(
            event.room.engine,
            event.room.roomId,
        );
        if (workspace === null) return;
        const sessionName = sessionNameForThread(event.threadId);
        if (event.title !== undefined) {
            await this.#store.upsertTopic(workspace.id, event.threadId, event.title, event.closed);
            if (workspace.active && this.#acpBridge.setSessionTitle !== undefined) {
                try {
                    const service = await this.#backend.ensureService(
                        workspace.ownerId,
                        workspace.workspaceId,
                    );
                    await this.#acpBridge.setSessionTitle({
                        ...this.#serviceTarget(workspace.ownerId, service),
                        ...(service.workspacePath !== undefined
                            ? { workspacePath: service.workspacePath }
                            : {}),
                        workspaceId: workspace.workspaceId,
                        ...(workspace.daemonWorkspaceId !== null
                            ? { daemonWorkspaceId: workspace.daemonWorkspaceId }
                            : {}),
                        sessionName,
                        reference: this.#roomSessionReference(
                            event.room.engine,
                            event.room.roomId,
                            event.threadId,
                        ),
                        title: event.title,
                        systemPrompt: formatTopicSessionPrompt(event.title),
                    });
                } catch (error) {
                    this.#onError?.("session-title", error);
                }
            }
        } else if (event.closed !== undefined) {
            await this.#store.updateTopicClosed(workspace.id, event.threadId, event.closed);
        }
        if (
            event.closed === true &&
            workspace.active &&
            this.#acpBridge.closePassiveStream !== undefined
        ) {
            await this.#flushPassiveStreamForSession(
                workspace.ownerId,
                workspace.workspaceId,
                sessionName,
            ).catch((error: unknown) => {
                this.#onError?.("passive-stream-append", error);
            });
            try {
                const service = await this.#backend.ensureService(
                    workspace.ownerId,
                    workspace.workspaceId,
                );
                await this.#acpBridge.closePassiveStream({
                    ...this.#serviceTarget(workspace.ownerId, service),
                    workspaceId: workspace.workspaceId,
                    ...(workspace.daemonWorkspaceId !== null
                        ? { daemonWorkspaceId: workspace.daemonWorkspaceId }
                        : {}),
                    target: passiveStreamUri(event.room.engine, sessionName),
                });
            } catch (error) {
                if (extractPlurnkProblem(error)?.status !== 404) {
                    this.#onError?.("passive-stream-close", error);
                }
            }
        }
    }

    async #onRoomCommand(
        event: Extract<ChatInboundEvent, { readonly kind: "room_message" }>,
        command: string,
        args: string,
    ): Promise<void> {
        const adapter = this.#adapterFor(event.room.engine);
        if (adapter === null) return;
        const threadSendOpt = event.threadId !== null ? { threadId: event.threadId } : {};

        if (command === "help") {
            const ws = await this.#store.getWorkspaceByRoom(event.room.engine, event.room.roomId);
            const sessionName = sessionNameForThread(event.threadId);
            const boundSummary = ws
                ? `Linked workspace: ${ws.workspaceId} (${ws.active ? "active" : "paused"}) → session #${sessionName}`
                : "This room is not linked to a Plurnk workspace yet.";
            const bindLine =
                this.#backend.discoverRemoteWorkspaces === true
                    ? "/bind [workspaceId] — bind this room to an existing Plurnk workspace\n"
                    : "";
            const wakeHelpLine =
                this.#groupWake === "owners"
                    ? `Workspace owner: mention @${this.#botHandle} or reply to one of my messages to prompt Plurnk.`
                    : `Mention @${this.#botHandle} or reply to one of my messages to prompt Plurnk.`;
            await adapter.sendMessage(
                event.room.roomId,
                `${boundSummary}\n\n` +
                    "Room commands:\n" +
                    bindLine +
                    "/status — show current workspace and thread session\n" +
                    "/help — show this message\n\n" +
                    wakeHelpLine,
                { replyToMessageId: event.messageId, ...threadSendOpt },
            );
            return;
        }

        if (command === "status") {
            const ws = await this.#store.getWorkspaceByRoom(event.room.engine, event.room.roomId);
            const sessionName = sessionNameForThread(event.threadId);
            if (ws === null) {
                await adapter.sendMessage(
                    event.room.roomId,
                    "This room is not linked to a Plurnk workspace yet." +
                        (this.#backend.discoverRemoteWorkspaces === true
                            ? " An authorized room admin can run /bind to attach one."
                            : ""),
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
            const webUrl = this.#backend.buildWebSessionUrl?.(ws.workspaceId, sessionName) ?? null;
            await adapter.sendMessage(
                event.room.roomId,
                `Workspace: ${ws.workspaceId} (${ws.label})\n` +
                    `Session: #${sessionName}\n` +
                    `Status: ${ws.active ? "active" : "paused"}` +
                    (webUrl !== null ? `\nWeb: ${webUrl}` : ""),
                { replyToMessageId: event.messageId, ...threadSendOpt },
            );
            return;
        }

        if (command === "bind") {
            if (this.#backend.discoverRemoteWorkspaces !== true) {
                await adapter.sendMessage(
                    event.room.roomId,
                    "Room workspace rebinding via /bind is not enabled on this deployment.",
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }

            const ownerId = await this.#backend.authorizeOwner(event.sender);
            if (ownerId === null) {
                await adapter.sendMessage(
                    event.room.roomId,
                    `Only the configured owner of @${this.#botHandle} can bind a room workspace.`,
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
            const role = await adapter.getMemberRole(event.room.roomId, event.sender.userId);
            if (role !== "admin") {
                await adapter.sendMessage(
                    event.room.roomId,
                    "Only a room administrator can bind this room to a Plurnk workspace.",
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
            if (this.#isDisallowedPublicRoom(event.room)) {
                await adapter.sendMessage(
                    event.room.roomId,
                    this.#publicRoomRefusalMessage(this.#publicRoomHandle(event.room)),
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }

            if (args.length > 0) {
                const targetId = args.split(/\s+/u)[0] ?? "";
                const errorMessage = await this.#bindRoomToWorkspace(
                    ownerId,
                    event.room.engine,
                    event.room.roomId,
                    event.room.title,
                    targetId,
                );
                if (errorMessage !== null) {
                    await adapter.sendMessage(event.room.roomId, errorMessage, {
                        replyToMessageId: event.messageId,
                        ...threadSendOpt,
                    });
                    return;
                }
                await adapter.sendMessage(
                    event.room.roomId,
                    `Bound this room to Plurnk workspace "${targetId}" (session #${GROUP_SESSION_NAME}; threads map to #topic-<id>).`,
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }

            const remoteWorkspaces = await this.#discoverRemoteWorkspaces(ownerId);
            const current = await this.#store.getWorkspaceByRoom(
                event.room.engine,
                event.room.roomId,
            );
            if (remoteWorkspaces.length === 0) {
                await adapter.sendMessage(
                    event.room.roomId,
                    "No existing workspaces were found on Plurnk. Run `/bind <workspaceId>` to create and bind one.",
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
            const rows: Array<Array<{ readonly text: string; readonly callbackData: string }>> = [];
            const limited = remoteWorkspaces.slice(0, 20);
            for (let i = 0; i < limited.length; i += 2) {
                rows.push(
                    limited.slice(i, i + 2).map((ws) => {
                        const prefix = current?.workspaceId === ws.name ? "✓ " : "";
                        return {
                            text: `${prefix}${ws.name}`.slice(0, 32),
                            callbackData: `bind:${ws.name}`,
                        };
                    }),
                );
            }
            await adapter.sendMessage(
                event.room.roomId,
                "Choose a Plurnk workspace to bind to this room (or run /bind <workspaceId>):",
                {
                    replyToMessageId: event.messageId,
                    buttons: rows,
                    ...threadSendOpt,
                },
            );
        }
    }

    async #bindRoomToWorkspace(
        ownerId: string,
        engine: ChatEngine,
        roomId: string,
        roomTitle: string,
        workspaceId: string,
    ): Promise<string | null> {
        const validationError = this.#validateWorkspaceId(workspaceId);
        if (validationError !== null) {
            return validationError;
        }
        const existingTarget = await this.#store.getWorkspaceByOwnerAndId(ownerId, workspaceId);
        if (
            existingTarget !== null &&
            existingTarget.roomId !== null &&
            (existingTarget.engine !== engine || existingTarget.roomId !== roomId) &&
            existingTarget.active
        ) {
            return `Workspace "${workspaceId}" is already bound to another active chat room.`;
        }

        const currentRoom = await this.#store.getWorkspaceByRoom(engine, roomId);
        if (currentRoom !== null && currentRoom.workspaceId !== workspaceId) {
            await this.#store.detachRoomFromWorkspace(engine, roomId);
            await this.#unbindRoomReference(
                currentRoom.ownerId,
                currentRoom.workspaceId,
                engine,
                roomId,
            );
        }

        const remote = await this.#discoverRemoteWorkspaces(ownerId);
        const matchedRemote = remote.find((ws) => ws.name === workspaceId);

        const boundWs = await this.#store.upsertWorkspace({
            ownerId,
            workspaceId,
            ...(matchedRemote !== undefined ? { daemonWorkspaceId: matchedRemote.id } : {}),
            label: roomTitle,
            kind: "group",
            engine,
            roomId,
            active: true,
        });
        this.#markOwnerAdminVerified(engine, roomId, ownerId);
        await this.#refreshWorkspaceMcpCatalog(boundWs);
        return null;
    }

    async #indexMessageMedia(
        workspaceBindingId: number,
        sessionName: string,
        messageId: string,
        items: readonly ChatMediaItem[] | undefined,
    ): Promise<readonly TranscriptMediaEntry[]> {
        if (items === undefined || items.length === 0) {
            return [];
        }
        const entries: TranscriptMediaEntry[] = [];
        for (const item of items) {
            let indexed = false;
            if (this.#store.upsertChatMedia !== undefined) {
                await this.#store.upsertChatMedia({
                    workspaceBindingId,
                    messageId,
                    sessionName,
                    mediaRef: item.mediaRef,
                    kind: item.kind,
                    mimeType: item.mimeType,
                    fileName: item.fileName,
                    sizeBytes: item.sizeBytes ?? null,
                    durationSec: item.durationSec ?? null,
                });
                indexed = true;
            }
            const withinLimit =
                item.sizeBytes === undefined || item.sizeBytes <= this.#maxMediaBytes;
            const uri =
                indexed &&
                this.#mcpAlias !== null &&
                this.#store.getChatMedia !== undefined &&
                isSupportedMediaMimeType(item.mimeType) &&
                withinLimit
                    ? buildMcpResourceUri(
                          this.#mcpAlias,
                          buildChatMediaResourceUri(messageId, item.fileName),
                      )
                    : undefined;
            entries.push({
                kind: item.kind,
                mimeType: item.mimeType,
                fileName: item.fileName,
                ...(item.sizeBytes !== undefined ? { sizeBytes: item.sizeBytes } : {}),
                ...(item.durationSec !== undefined ? { durationSec: item.durationSec } : {}),
                ...(uri !== undefined ? { uri } : {}),
            });
        }
        if (this.#store.trimChatMedia !== undefined) {
            await this.#store.trimChatMedia(workspaceBindingId, MAX_MEDIA_RECORDS_PER_WORKSPACE);
        }
        return entries;
    }

    async #preparePromptAttachments(
        engine: ChatEngine,
        candidates: readonly {
            readonly messageId: string;
            readonly item: ChatMediaItem;
            readonly fromReply: boolean;
        }[],
    ): Promise<{
        readonly attachments: readonly PromptAttachment[];
        readonly notes: readonly string[];
    }> {
        if (candidates.length === 0) {
            return { attachments: [], notes: [] };
        }
        const adapter = this.#adapterFor(engine);
        const attachments: PromptAttachment[] = [];
        const notes: string[] = [];
        const seenRefs = new Set<string>();

        for (const { messageId, item, fromReply } of candidates) {
            if (seenRefs.has(item.mediaRef)) continue;
            seenRefs.add(item.mediaRef);

            const originPrefix = fromReply
                ? `Attached ${item.kind} from replied-to message #${messageId}`
                : `Attached ${item.kind}`;

            if (item.sizeBytes !== undefined && item.sizeBytes > this.#maxMediaBytes) {
                const sizeKb = Math.max(1, Math.round(item.sizeBytes / 1024));
                const limitKb = Math.max(1, Math.round(this.#maxMediaBytes / 1024));
                notes.push(
                    `[${originPrefix}: ${item.fileName} (${item.mimeType}, ${sizeKb}KB) — exceeds ${limitKb}KB attachment limit]`,
                );
                continue;
            }
            if (!isSupportedMediaMimeType(item.mimeType)) {
                notes.push(
                    `[${originPrefix}: ${item.fileName} (${item.mimeType}) — unsupported binary format]`,
                );
                continue;
            }
            if (adapter === null || adapter.downloadMedia === undefined) {
                notes.push(
                    `[${originPrefix}: ${item.fileName} (${item.mimeType}) — file download unavailable]`,
                );
                continue;
            }
            try {
                const downloaded = await adapter.downloadMedia(item.mediaRef, {
                    maxBytes: this.#maxMediaBytes,
                });
                const kind: PromptAttachment["kind"] = item.mimeType.startsWith("image/")
                    ? "image"
                    : item.mimeType.startsWith("audio/")
                      ? "audio"
                      : "resource";
                attachments.push({
                    kind,
                    name: item.fileName,
                    mimeType: item.mimeType,
                    bytes: downloaded.bytes,
                    uri: buildChatMediaResourceUri(messageId, item.fileName),
                });
            } catch (error) {
                this.#onError?.("media-download", error);
                notes.push(
                    `[${originPrefix}: ${item.fileName} (${item.mimeType}) could not be downloaded]`,
                );
            }
        }
        return { attachments, notes };
    }

    async #onJoinRequest(
        event: Extract<ChatInboundEvent, { readonly kind: "join_request" }>,
    ): Promise<void> {
        const workspace = await this.#store.getWorkspaceByRoom(
            event.room.engine,
            event.room.roomId,
        );
        if (workspace === null || !workspace.active) return;
        if (this.#isDisallowedPublicRoom(event.room)) {
            await this.#pauseRoomForPublicVisibility(event.room);
            return;
        }
        const parts = [`Join request from ${event.applicant.displayName}`];
        if (event.inviteLinkName !== undefined && event.inviteLinkName !== null) {
            parts.push(`via "${event.inviteLinkName}"`);
        }
        if (event.bio !== undefined && event.bio !== null) {
            parts.push(`— bio: ${event.bio}`);
        }
        const line = formatTranscriptRecord({
            messageId: null,
            dateSec: event.dateSec,
            sender: event.applicant,
            text: parts.join(" "),
            event: "join_request",
        });
        try {
            const service = await this.#backend.ensureService(
                workspace.ownerId,
                workspace.workspaceId,
            );
            await this.#appendPassiveStreamLine(workspace, service, GROUP_SESSION_NAME, line);
        } catch (error) {
            this.#onError?.("passive-stream-append", error);
        }
    }

    async #onRoomMessage(
        event: Extract<ChatInboundEvent, { readonly kind: "room_message" }>,
    ): Promise<void> {
        const slash =
            event.edited === true || event.isAutomaticForward === true
                ? null
                : parseSlashCommand(event.rawText, this.#botHandleLower);
        if (
            slash !== null &&
            event.room.roomType !== "channel" &&
            (slash.command === "bind" || slash.command === "status" || slash.command === "help")
        ) {
            await this.#onRoomCommand(event, slash.command, slash.args);
            return;
        }

        const workspace = await this.#store.getWorkspaceByRoom(
            event.room.engine,
            event.room.roomId,
        );
        if (workspace === null || !workspace.active) return;
        if (this.#isDisallowedPublicRoom(event.room)) {
            await this.#pauseRoomForPublicVisibility(event.room);
            return;
        }

        const sessionName = sessionNameForThread(event.threadId);
        if (event.threadId !== null && event.topicTitle !== null) {
            await this.#store.upsertTopic(workspace.id, event.threadId, event.topicTitle, false);
        }

        const transcriptMedia = await this.#indexMessageMedia(
            workspace.id,
            sessionName,
            event.messageId,
            event.media,
        );
        if (
            event.replyToMessageId !== null &&
            event.replyToMedia !== undefined &&
            event.replyToMedia.length > 0
        ) {
            await this.#indexMessageMedia(
                workspace.id,
                sessionName,
                event.replyToMessageId,
                event.replyToMedia,
            ).catch(() => undefined);
        }

        const line = formatTranscriptRecord({
            messageId: event.messageId,
            replyToMessageId: event.replyToMessageId,
            dateSec: event.dateSec,
            sender: event.sender,
            text: event.rawText,
            ...(transcriptMedia.length > 0 ? { media: transcriptMedia } : {}),
            ...(event.edited === true ? { edited: true } : {}),
            ...(event.isAutomaticForward === true ? { autoForward: true } : {}),
        });

        // Ordinary untagged chatter, edits, and linked-channel auto-forwards stream directly into
        // plurnk-service Passive Streams over ?passive=1 with zero LLM inference.
        const shouldWake =
            event.edited !== true &&
            event.isAutomaticForward !== true &&
            (event.isMention || event.isReplyToBot || event.isCommand) &&
            (await this.#canWakeRoom(workspace, event.sender));

        let cachedService: ResolvedPlurnkService | null = null;
        try {
            cachedService = await this.#backend.ensureService(
                workspace.ownerId,
                workspace.workspaceId,
            );
            await this.#appendPassiveStreamLine(workspace, cachedService, sessionName, line);
            if (shouldWake) {
                await this.#flushPassiveStreamForSession(
                    workspace.ownerId,
                    workspace.workspaceId,
                    sessionName,
                );
            }
        } catch (error) {
            this.#onError?.("passive-stream-append", error);
            if (!shouldWake) {
                return;
            }
        }

        if (!shouldWake) {
            return;
        }
        await this.#dispatchRoomWake(workspace, event, cachedService);
    }

    async #onCoalescedRoomMessages(events: readonly RoomMessageEvent[]): Promise<void> {
        if (events.length === 0) return;
        if (events.length === 1) {
            await this.#onRoomMessage(events[0]!);
            return;
        }

        const first = events[0]!;
        const workspace = await this.#store.getWorkspaceByRoom(
            first.room.engine,
            first.room.roomId,
        );
        if (workspace === null || !workspace.active) return;
        if (this.#isDisallowedPublicRoom(first.room)) {
            await this.#pauseRoomForPublicVisibility(first.room);
            return;
        }

        const sessionName = sessionNameForThread(first.threadId);
        let cachedService: ResolvedPlurnkService | null = null;
        try {
            cachedService = await this.#backend.ensureService(
                workspace.ownerId,
                workspace.workspaceId,
            );
        } catch (error) {
            this.#onError?.("passive-stream-append", error);
        }

        for (const ev of events) {
            if (ev.threadId !== null && ev.topicTitle !== null) {
                await this.#store.upsertTopic(workspace.id, ev.threadId, ev.topicTitle, false);
            }
            const transcriptMedia = await this.#indexMessageMedia(
                workspace.id,
                sessionName,
                ev.messageId,
                ev.media,
            );
            if (
                ev.replyToMessageId !== null &&
                ev.replyToMedia !== undefined &&
                ev.replyToMedia.length > 0
            ) {
                await this.#indexMessageMedia(
                    workspace.id,
                    sessionName,
                    ev.replyToMessageId,
                    ev.replyToMedia,
                ).catch(() => undefined);
            }
            const line = formatTranscriptRecord({
                messageId: ev.messageId,
                replyToMessageId: ev.replyToMessageId,
                dateSec: ev.dateSec,
                sender: ev.sender,
                text: ev.rawText,
                ...(transcriptMedia.length > 0 ? { media: transcriptMedia } : {}),
            });
            if (cachedService !== null) {
                try {
                    await this.#appendPassiveStreamLine(workspace, cachedService, sessionName, line);
                } catch (error) {
                    this.#onError?.("passive-stream-append", error);
                }
            }
        }

        const merged = mergeRoomMessageEvents(events);
        const shouldWake =
            (merged.isMention || merged.isReplyToBot || merged.isCommand) &&
            (await this.#canWakeRoom(workspace, merged.sender));
        if (!shouldWake) {
            return;
        }
        await this.#flushPassiveStreamForSession(
            workspace.ownerId,
            workspace.workspaceId,
            sessionName,
        ).catch((error: unknown) => {
            this.#onError?.("passive-stream-append", error);
        });
        await this.#dispatchRoomWake(workspace, merged, cachedService);
    }

    async #dispatchRoomWake(
        initialWorkspace: BoundWorkspace,
        event: Extract<ChatInboundEvent, { readonly kind: "room_message" }>,
        existingService: ResolvedPlurnkService | null = null,
    ): Promise<void> {
        const adapter = this.#adapterFor(event.room.engine);
        const latest = await this.#store.getWorkspaceByOwnerAndId(
            initialWorkspace.ownerId,
            initialWorkspace.workspaceId,
        );
        const workspace = latest ?? initialWorkspace;
        if (!workspace.active) {
            return;
        }
        if (!(await this.#canWakeRoom(workspace, event.sender))) {
            return;
        }

        if (
            !(await this.#verifyOwnerStillAdmin(
                event.room.engine,
                event.room.roomId,
                workspace.ownerId,
            ))
        ) {
            return;
        }

        const sessionName = sessionNameForThread(event.threadId);
        const threadSendOpt = event.threadId !== null ? { threadId: event.threadId } : {};

        if (this.#backend.checkQuota !== undefined) {
            const quota = await this.#backend.checkQuota(workspace.ownerId);
            if (quota.overQuota) {
                await adapter?.sendMessage(
                    event.room.roomId,
                    quota.message ??
                        "Storage quota reached. Free space before sending new prompts.",
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
        }

        const typingKey = `${workspace.ownerId}:${workspace.workspaceId}:${sessionName}`;
        this.#startTyping(typingKey, event.room.engine, event.room.roomId, event.threadId);
        if (adapter?.react !== undefined) {
            void adapter
                .react(event.room.roomId, event.messageId, "👀", { cosmetic: true })
                .catch(() => undefined);
        }

        let service: ResolvedPlurnkService;
        try {
            service =
                existingService ??
                (await this.#backend.ensureService(workspace.ownerId, workspace.workspaceId));
        } catch (error) {
            this.#stopTyping(typingKey);
            this.#onError?.("room-service", error);
            await adapter
                ?.sendMessage(
                    event.room.roomId,
                    this.#formatUserFailure(
                        error,
                        "Could not reach Plurnk right now. Try again shortly.",
                    ),
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                )
                .catch(() => undefined);
            return;
        }

        let topicTitle = event.topicTitle;
        if (event.threadId !== null && topicTitle === null) {
            const topicRow = await this.#store.getTopic(workspace.id, event.threadId);
            topicTitle = topicRow?.title ?? null;
        }

        const mediaCandidates: Array<{
            readonly messageId: string;
            readonly item: ChatMediaItem;
            readonly fromReply: boolean;
        }> = [];
        for (const item of event.media ?? []) {
            mediaCandidates.push({ messageId: event.messageId, item, fromReply: false });
        }
        for (const item of event.replyToMedia ?? []) {
            mediaCandidates.push({
                messageId: event.replyToMessageId ?? event.messageId,
                item,
                fromReply: true,
            });
        }
        const { attachments, notes } = await this.#preparePromptAttachments(
            event.room.engine,
            mediaCandidates,
        );

        const promptParts: string[] = [];
        if (event.replyToMessageId !== null) {
            promptParts.push(
                formatReplyProvenance(
                    event.replyToMessageId,
                    event.replyToSender ?? null,
                    event.replyToText ?? null,
                ),
            );
        }
        if (notes.length > 0) {
            if (promptParts.length > 0) promptParts.push("");
            promptParts.push(...notes);
        }
        const userBody = event.promptText.length > 0 ? event.promptText : event.rawText;
        if (userBody.length > 0) {
            if (promptParts.length > 0) promptParts.push("");
            promptParts.push(userBody);
        }

        const topicSystemPrompt =
            event.threadId !== null && topicTitle !== null && topicTitle.trim().length > 0
                ? formatTopicSessionPrompt(topicTitle)
                : undefined;
        const proposalPolicy = this.#resolveProposalPolicy(workspace);
        const roomReference = this.#roomSessionReference(
            event.room.engine,
            event.room.roomId,
            event.threadId,
        );
        try {
            const receipt = await this.#acpBridge.promptSession({
                ...this.#serviceTarget(workspace.ownerId, service),
                ...(service.workspacePath !== undefined
                    ? { workspacePath: service.workspacePath }
                    : {}),
                workspaceId: workspace.workspaceId,
                ...(workspace.daemonWorkspaceId !== null
                    ? { daemonWorkspaceId: workspace.daemonWorkspaceId }
                    : {}),
                sessionName,
                reference: roomReference,
                actor: formatChatActor(event.sender),
                text: promptParts.join("\n"),
                ...(attachments.length > 0 ? { attachments } : {}),
                ...(proposalPolicy !== undefined ? { proposalPolicy } : {}),
                ...(topicSystemPrompt !== undefined ? { systemPrompt: topicSystemPrompt } : {}),
                interactive: false,
                messageId: event.messageId,
            });
            if (
                receipt.daemonWorkspaceId > 0 &&
                workspace.daemonWorkspaceId !== receipt.daemonWorkspaceId
            ) {
                await this.#store
                    .setWorkspaceDaemonId?.(workspace.id, receipt.daemonWorkspaceId)
                    .catch(() => undefined);
            }
            if (
                event.threadId !== null &&
                topicTitle !== null &&
                this.#acpBridge.setSessionTitle !== undefined
            ) {
                await this.#acpBridge
                    .setSessionTitle({
                        ...this.#serviceTarget(workspace.ownerId, service),
                        ...(service.workspacePath !== undefined
                            ? { workspacePath: service.workspacePath }
                            : {}),
                        workspaceId: workspace.workspaceId,
                        daemonWorkspaceId: receipt.daemonWorkspaceId,
                        sessionName,
                        reference: roomReference,
                        title: topicTitle,
                    })
                    .catch(() => undefined);
            }
        } catch (error) {
            this.#stopTyping(typingKey);
            this.#onError?.("room-prompt", error);
            await adapter
                ?.sendMessage(
                    event.room.roomId,
                    this.#formatUserFailure(
                        error,
                        "Could not dispatch your message to Plurnk right now. Try again shortly.",
                        "room",
                    ),
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                )
                .catch(() => undefined);
        }
    }

    async #onInteraction(
        event: Extract<ChatInboundEvent, { readonly kind: "interaction" }>,
    ): Promise<void> {
        const adapter = this.#adapterFor(event.engine);
        if (adapter === null) return;

        if (event.data === INLINE_PENDING_CALLBACK_DATA) {
            await adapter.answerInteraction?.(event.interactionId, {
                text: "🐹 Plurnk is still thinking…",
            });
            return;
        }

        if (event.data.startsWith("prop:")) {
            const parts = event.data.split(":");
            const action = parts[1];
            const requestId = parts[2];
            if ((action !== "a" && action !== "aa" && action !== "r") || !requestId) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Invalid proposal action.",
                });
                return;
            }
            const record = this.#pendingProposals.get(requestId);
            if (record === undefined || record.settled) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "This proposal is no longer pending.",
                });
                return;
            }
            if (
                event.engine !== record.engine ||
                event.actor.userId !== record.ownerChatUserId ||
                event.roomId !== record.roomId
            ) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Only the workspace owner can approve or reject proposals from private DM.",
                    showAlert: true,
                });
                return;
            }
            if (record.disconnected) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Reconnecting to Plurnk — please tap again in a moment.",
                });
                return;
            }
            record.settled = true;
            this.#pendingProposals.delete(requestId);
            const decision =
                action === "aa" ? "allow_always" : action === "a" ? "allow" : "reject";
            const resolved = record.proposal.resolve(decision);
            if (!resolved) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "This proposal was already settled.",
                });
                return;
            }
            await adapter.answerInteraction?.(event.interactionId, {
                text:
                    decision === "allow_always"
                        ? "Always allowed."
                        : decision === "allow"
                          ? "Approved."
                          : "Rejected.",
            });
            const statusLine =
                decision === "allow_always"
                    ? "🔓 **Always allowed**"
                    : decision === "allow"
                      ? "✅ **Approved**"
                      : "❌ **Rejected**";
            await adapter
                .editMessage?.(
                    record.roomId,
                    record.messageId,
                    `${record.summaryMarkdown}\n\n${statusLine}`,
                    { format: "markdown", buttons: [] },
                )
                .catch(() => undefined);
            if (record.groupNotice !== undefined) {
                const groupStatus =
                    decision === "reject" ? "❌ Rejected by owner." : "✅ Approved by owner.";
                await adapter
                    .editMessage?.(
                        record.groupNotice.roomId,
                        record.groupNotice.messageId,
                        groupStatus,
                        { buttons: [] },
                    )
                    .catch(() => undefined);
            }
            return;
        }

        if (event.data.startsWith("elic:")) {
            const parts = event.data.split(":");
            const action = parts[1];
            const requestId = parts[2];
            if ((action !== "c" && action !== "x") || !requestId) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Invalid question action.",
                });
                return;
            }
            const record = this.#pendingElicitations.get(requestId);
            if (record === undefined || record.settled) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "This question is no longer pending.",
                });
                return;
            }
            if (
                event.engine !== record.engine ||
                event.actor.userId !== record.ownerChatUserId ||
                event.roomId !== record.roomId
            ) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Only the workspace owner can answer from private DM.",
                    showAlert: true,
                });
                return;
            }
            if (record.disconnected) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Reconnecting to Plurnk — please tap again in a moment.",
                });
                return;
            }
            if (action === "x") {
                record.settled = true;
                this.#pendingElicitations.delete(requestId);
                if (this.#activeTextElicitationByOwner.get(record.ownerId) === record) {
                    this.#activeTextElicitationByOwner.delete(record.ownerId);
                }
                const cancelled = record.elicitation.cancel();
                if (!cancelled) {
                    await adapter.answerInteraction?.(event.interactionId, {
                        text: "This question was already settled.",
                    });
                    return;
                }
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Cancelled.",
                });
                await adapter
                    .editMessage?.(
                        record.roomId,
                        record.messageId,
                        `${record.summaryMarkdown}\n\n❌ **Cancelled**`,
                        { format: "markdown", buttons: [] },
                    )
                    .catch(() => undefined);
                return;
            }

            if (record.elicitation.kind !== "form" || record.elicitation.choices === undefined) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Invalid choice selection.",
                });
                return;
            }
            const idx = Number(parts[3]);
            const choice =
                Number.isSafeInteger(idx) && idx >= 0 ? record.elicitation.choices[idx] : undefined;
            if (choice === undefined) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Invalid choice selection.",
                });
                return;
            }
            record.settled = true;
            this.#pendingElicitations.delete(requestId);
            if (this.#activeTextElicitationByOwner.get(record.ownerId) === record) {
                this.#activeTextElicitationByOwner.delete(record.ownerId);
            }
            const value =
                record.elicitation.valueType === "boolean" ? choice.value === "true" : choice.value;
            const accepted = record.elicitation.accept({ [record.elicitation.fieldName]: value });
            if (!accepted) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "This question was already settled.",
                });
                return;
            }
            await adapter.answerInteraction?.(event.interactionId, {
                text: `Selected: ${choice.title.slice(0, 80)}`,
            });
            await adapter
                .editMessage?.(
                    record.roomId,
                    record.messageId,
                    `${record.summaryMarkdown}\n\n✅ **Answered:** ${formatInlineCode(choice.title)}`,
                    { format: "markdown", buttons: [] },
                )
                .catch(() => undefined);
            return;
        }

        if (event.data.startsWith("bind:")) {
            if (event.roomId === null || event.isDirectMessage === true) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Room binding is only available in group rooms.",
                    showAlert: true,
                });
                return;
            }
            if (
                !this.#allowPublicRooms &&
                (event.isPublicRoom === true ||
                    this.#publicRoomHandle({ handle: event.roomHandle }) !== null)
            ) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: this.#publicRoomRefusalMessage(
                        this.#publicRoomHandle({ handle: event.roomHandle }),
                    ).slice(0, 180),
                    showAlert: true,
                });
                return;
            }
            if (this.#backend.discoverRemoteWorkspaces !== true) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Workspace binding is not enabled on this deployment.",
                    showAlert: true,
                });
                return;
            }
            const ownerId = await this.#backend.authorizeOwner(event.actor);
            if (ownerId === null) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Only the bot owner can bind this room.",
                    showAlert: true,
                });
                return;
            }
            const role = await adapter.getMemberRole(event.roomId, event.actor.userId);
            if (role !== "admin") {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Only a room administrator can bind this room.",
                    showAlert: true,
                });
                return;
            }
            const targetId = event.data.slice("bind:".length).trim();
            if (targetId.length === 0) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "This menu expired. Run /bind again.",
                    showAlert: true,
                });
                return;
            }
            const existing = await this.#store.getWorkspaceByRoom(event.engine, event.roomId);
            const label = existing?.label ?? targetId;
            const errorMessage = await this.#bindRoomToWorkspace(
                ownerId,
                event.engine,
                event.roomId,
                label,
                targetId,
            );
            if (errorMessage !== null) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: errorMessage.slice(0, 180),
                    showAlert: true,
                });
                return;
            }
            await adapter.answerInteraction?.(event.interactionId, {
                text: `Bound room to ${targetId}`,
            });
            if (event.messageId !== null) {
                await adapter
                    .editMessage?.(
                        event.roomId,
                        event.messageId,
                        `Bound this room to Plurnk workspace "${targetId}" (session #${GROUP_SESSION_NAME}; threads map to #topic-<id>).`,
                        { buttons: [] },
                    )
                    .catch(() => undefined);
            }
            return;
        }

        if (event.data.startsWith("ws:")) {
            const isDm =
                event.isDirectMessage !== undefined
                    ? event.isDirectMessage
                    : event.roomId !== null &&
                      (await this.#store.getWorkspaceByRoom(event.engine, event.roomId)) === null;
            if (event.roomId === null || !isDm) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Workspace switching is only available in private DM.",
                    showAlert: true,
                });
                return;
            }
            const ownerId = await this.#backend.authorizeOwner(event.actor);
            if (ownerId === null) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "You are not authorized to use this bot.",
                    showAlert: true,
                });
                return;
            }
            const targetId = event.data.slice("ws:".length).trim();
            if (targetId.length === 0) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "This menu expired. Run /workspaces again.",
                    showAlert: true,
                });
                return;
            }
            const target = await this.#selectDmWorkspace(ownerId, event.engine, targetId);
            if (target === null) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Workspace not found.",
                    showAlert: true,
                });
                return;
            }
            await adapter.answerInteraction?.(event.interactionId, {
                text: `Switched DM to ${target.label}`,
            });
            if (event.messageId !== null) {
                const list = await this.#listOwnerWorkspaceChoices(ownerId);
                const activeSession = await this.#resolveActiveDmSession(ownerId);
                const rendered = this.#renderWorkspacesMenu(list, target.workspaceId, activeSession);
                await adapter
                    .editMessage?.(event.roomId, event.messageId, rendered.text, {
                        buttons: rendered.buttons,
                    })
                    .catch(() => undefined);
            }
            return;
        }

        if (event.data.startsWith("sess:")) {
            const isDm =
                event.isDirectMessage !== undefined
                    ? event.isDirectMessage
                    : event.roomId !== null &&
                      (await this.#store.getWorkspaceByRoom(event.engine, event.roomId)) === null;
            if (event.roomId === null || !isDm) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Session switching is only available in private DM.",
                    showAlert: true,
                });
                return;
            }
            const ownerId = await this.#backend.authorizeOwner(event.actor);
            if (ownerId === null) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "You are not authorized to use this bot.",
                    showAlert: true,
                });
                return;
            }
            const sessionName = event.data.slice("sess:".length).trim();
            if (sessionName.length === 0) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "This menu expired. Run /sessions again.",
                    showAlert: true,
                });
                return;
            }
            if (!SESSION_NAME.test(sessionName)) {
                await adapter.answerInteraction?.(event.interactionId, {
                    text: "Invalid session name.",
                    showAlert: true,
                });
                return;
            }
            const activeWs = await this.#resolveActiveDmWorkspace(ownerId, event.engine);
            await this.#store.setDmActiveWorkspace(ownerId, activeWs.workspaceId);
            await this.#store.setDmActiveSession(ownerId, sessionName);
            await adapter.answerInteraction?.(event.interactionId, {
                text: `Switched DM session to #${sessionName}`,
            });
            if (event.messageId !== null) {
                const sessions = await this.#listDmSessions(ownerId, activeWs.workspaceId);
                const rendered = this.#renderSessionsMenu(
                    activeWs.workspaceId,
                    sessions,
                    sessionName,
                );
                await adapter
                    .editMessage?.(event.roomId, event.messageId, rendered.text, {
                        buttons: rendered.buttons,
                    })
                    .catch(() => undefined);
            }
            return;
        }

        await adapter.answerInteraction?.(event.interactionId);
    }

    async #onDirectMessage(
        event: Extract<ChatInboundEvent, { readonly kind: "direct_message" }>,
    ): Promise<void> {
        const adapter = this.#adapterFor(event.engine);
        const ownerId = await this.#backend.authorizeOwner(event.sender);
        if (ownerId === null) {
            if (this.#backend.announceRefusal !== false) {
                await adapter?.sendMessage(
                    event.roomId,
                    `@${this.#botHandle} is a private Plurnk instance. Your ${event.engine} account (${event.sender.userId}) is not authorized.`,
                    { replyToMessageId: event.messageId },
                );
            }
            return;
        }
        this.#lastDmEngineByOwner.set(ownerId, event.engine);
        this.#lastDmRoomIdByOwner.set(ownerId, event.roomId);

        const trimmed = event.text.trim();
        const slash = parseSlashCommand(trimmed, this.#botHandleLower);

        if (slash !== null && (slash.command === "start" || slash.command === "help")) {
            const active = await this.#resolveActiveDmWorkspace(ownerId, event.engine);
            const activeSession = await this.#resolveActiveDmSession(ownerId);
            const webLine = this.#backend.webHomeUrl
                ? `\n\nWeb UI: ${this.#backend.webHomeUrl}`
                : "";
            await adapter?.sendMessage(
                event.roomId,
                `Welcome to @${this.#botHandle}.\n` +
                    `Active DM workspace: ${active.workspaceId} (${active.label}) → session #${activeSession}\n\n` +
                    "Commands:\n" +
                    "/workspaces — list and switch workspaces\n" +
                    "/use <workspaceId> — switch which workspace this DM addresses\n" +
                    "/sessions — list and switch sessions on the active workspace\n" +
                    "/session <name> — target a specific session (default: dm)\n" +
                    "/new <workspaceId> [label] — create a workspace\n" +
                    "/status — show current DM target\n" +
                    `Inline: type @${this.#botHandle} <question> in any chat` +
                    webLine,
            );
            return;
        }

        if (slash !== null && slash.command === "status") {
            const active = await this.#resolveActiveDmWorkspace(ownerId, event.engine);
            const activeSession = await this.#resolveActiveDmSession(ownerId);
            const webUrl =
                this.#backend.buildWebSessionUrl?.(active.workspaceId, activeSession) ?? null;
            await adapter?.sendMessage(
                event.roomId,
                `Workspace: ${active.workspaceId} (${active.label})\n` +
                    `Session: #${activeSession}` +
                    (webUrl !== null ? `\nWeb: ${webUrl}` : ""),
                { replyToMessageId: event.messageId },
            );
            return;
        }

        if (slash !== null && slash.command === "storage") {
            await this.#handleDmStorageCommand(
                ownerId,
                event.engine,
                event.roomId,
                event.messageId,
                slash.args,
            );
            return;
        }

        if (slash !== null && slash.command === "workspaces") {
            const active = await this.#resolveActiveDmWorkspace(ownerId, event.engine);
            const activeSession = await this.#resolveActiveDmSession(ownerId);
            const list = await this.#listOwnerWorkspaceChoices(ownerId);
            const rendered = this.#renderWorkspacesMenu(list, active.workspaceId, activeSession);
            await adapter?.sendMessage(event.roomId, rendered.text, {
                buttons: rendered.buttons,
            });
            return;
        }

        if (slash !== null && slash.command === "sessions") {
            const active = await this.#resolveActiveDmWorkspace(ownerId, event.engine);
            const activeSession = await this.#resolveActiveDmSession(ownerId);
            const sessions = await this.#listDmSessions(ownerId, active.workspaceId);
            const rendered = this.#renderSessionsMenu(active.workspaceId, sessions, activeSession);
            await adapter?.sendMessage(event.roomId, rendered.text, {
                buttons: rendered.buttons,
            });
            return;
        }

        if (slash !== null && slash.command === "session") {
            const targetSession = slash.args.split(/\s+/u)[0] ?? "";
            if (!SESSION_NAME.test(targetSession)) {
                await adapter?.sendMessage(
                    event.roomId,
                    "Usage: /session <name> (starts with letter/digit; letters, digits, '_' or '-', max 63 chars).",
                    { replyToMessageId: event.messageId },
                );
                return;
            }
            const active = await this.#resolveActiveDmWorkspace(ownerId, event.engine);
            await this.#store.setDmActiveWorkspace(ownerId, active.workspaceId);
            await this.#store.setDmActiveSession(ownerId, targetSession);
            await adapter?.sendMessage(
                event.roomId,
                `Switched DM target to ${active.workspaceId}#${targetSession}.`,
                { replyToMessageId: event.messageId },
            );
            return;
        }

        if (slash !== null && slash.command === "use") {
            const targetId = slash.args.split(/\s+/u)[0] ?? "";
            if (targetId.length === 0) {
                await adapter?.sendMessage(
                    event.roomId,
                    "Usage: /use <workspaceId> — run /workspaces to see available workspaces.",
                    { replyToMessageId: event.messageId },
                );
                return;
            }
            const target = await this.#selectDmWorkspace(ownerId, event.engine, targetId);
            if (target === null) {
                await adapter?.sendMessage(
                    event.roomId,
                    `Workspace "${targetId}" was not found. Run /workspaces or /new ${targetId}.`,
                    { replyToMessageId: event.messageId },
                );
                return;
            }
            const activeSession = await this.#resolveActiveDmSession(ownerId);
            await adapter?.sendMessage(
                event.roomId,
                `Switched DM target to workspace "${target.workspaceId}" (${target.label}) → session #${activeSession}.`,
                { replyToMessageId: event.messageId },
            );
            return;
        }

        if (slash !== null && slash.command === "new") {
            const tokens = slash.args.split(/\s+/u).filter((t) => t.length > 0);
            const rawId = tokens[0] ?? "";
            const label = tokens.slice(1).join(" ").trim() || rawId;
            if (rawId.length === 0) {
                await adapter?.sendMessage(event.roomId, "Usage: /new <workspaceId> [label]", {
                    replyToMessageId: event.messageId,
                });
                return;
            }
            const validationError = this.#validateWorkspaceId(rawId);
            if (validationError !== null) {
                await adapter?.sendMessage(event.roomId, validationError, {
                    replyToMessageId: event.messageId,
                });
                return;
            }
            let createdDaemonWorkspaceId: number | null = null;
            if (
                this.#backend.discoverRemoteWorkspaces === true &&
                this.#acpBridge.createWorkspace !== undefined
            ) {
                try {
                    const service = await this.#backend.ensureService(ownerId, rawId);
                    const remote = await this.#acpBridge.createWorkspace({
                        ...this.#serviceTarget(ownerId, service),
                        name: rawId,
                        ...(service.workspacePath !== undefined
                            ? { projectRoot: service.workspacePath }
                            : {}),
                    });
                    createdDaemonWorkspaceId = remote.id;
                } catch (error) {
                    this.#onError?.("workspace-create", error);
                    await adapter?.sendMessage(
                        event.roomId,
                        this.#formatUserFailure(
                            error,
                            `Could not create workspace "${rawId}" on Plurnk right now.`,
                            "owner",
                        ),
                        { replyToMessageId: event.messageId },
                    );
                    return;
                }
            }
            const created = await this.#store.upsertWorkspace({
                ownerId,
                workspaceId: rawId,
                ...(createdDaemonWorkspaceId !== null
                    ? { daemonWorkspaceId: createdDaemonWorkspaceId }
                    : {}),
                label: label.slice(0, 160),
                kind: "personal",
                engine: event.engine,
                roomId: null,
                active: true,
            });
            await this.#store.setDmActiveWorkspace(ownerId, created.workspaceId);
            await adapter?.sendMessage(
                event.roomId,
                `Created and selected workspace "${created.workspaceId}" (${created.label}).`,
                { replyToMessageId: event.messageId },
            );
            return;
        }

        if (slash !== null && slash.command === "cancel") {
            const pendingText = this.#activeTextElicitationByOwner.get(ownerId);
            if (pendingText !== undefined && !pendingText.settled) {
                if (pendingText.disconnected) {
                    await adapter?.sendMessage(
                        event.roomId,
                        "Reconnecting to Plurnk — please run /cancel again in a moment.",
                        { replyToMessageId: event.messageId },
                    );
                    return;
                }
                pendingText.settled = true;
                this.#pendingElicitations.delete(pendingText.elicitation.requestId);
                this.#activeTextElicitationByOwner.delete(ownerId);
                const cancelled = pendingText.elicitation.cancel();
                if (cancelled) {
                    const targetAdapter = this.#adapterFor(pendingText.engine);
                    await targetAdapter
                        ?.editMessage?.(
                            pendingText.roomId,
                            pendingText.messageId,
                            `${pendingText.summaryMarkdown}\n\n❌ **Cancelled**`,
                            { format: "markdown", buttons: [] },
                        )
                        .catch(() => undefined);
                    await adapter?.sendMessage(event.roomId, "Cancelled the pending question.", {
                        replyToMessageId: event.messageId,
                    });
                    return;
                }
            }
            await adapter?.sendMessage(event.roomId, "No pending question to cancel.", {
                replyToMessageId: event.messageId,
            });
            return;
        }

        // Capture plain-text replies for an open free-text elicitation before normal prompt dispatch.
        if (slash === null && trimmed.length > 0 && (event.media?.length ?? 0) === 0) {
            const pendingText = this.#activeTextElicitationByOwner.get(ownerId);
            if (
                pendingText !== undefined &&
                !pendingText.settled &&
                !pendingText.disconnected &&
                pendingText.expectsFreeText &&
                pendingText.elicitation.kind === "form"
            ) {
                pendingText.settled = true;
                this.#pendingElicitations.delete(pendingText.elicitation.requestId);
                this.#activeTextElicitationByOwner.delete(ownerId);
                const accepted = pendingText.elicitation.accept({
                    [pendingText.elicitation.fieldName]: trimmed,
                });
                if (accepted) {
                    const targetAdapter = this.#adapterFor(pendingText.engine);
                    await targetAdapter
                        ?.editMessage?.(
                            pendingText.roomId,
                            pendingText.messageId,
                            `${pendingText.summaryMarkdown}\n\n✅ **Answered:** ${sanitizeMarkdownInline(trimmed.slice(0, 200))}`,
                            { format: "markdown", buttons: [] },
                        )
                        .catch(() => undefined);
                    return;
                }
            }
        }

        const active = await this.#resolveActiveDmWorkspace(ownerId, event.engine);
        const activeSession = await this.#resolveActiveDmSession(ownerId);

        if (this.#backend.checkQuota !== undefined) {
            const quota = await this.#backend.checkQuota(ownerId);
            if (quota.overQuota) {
                await adapter?.sendMessage(
                    event.roomId,
                    quota.message ?? "Storage quota reached. Free space before sending new prompts.",
                    { replyToMessageId: event.messageId },
                );
                return;
            }
        }

        const dmTypingKey = `${ownerId}:${active.workspaceId}:${activeSession}`;
        this.#startTyping(dmTypingKey, event.engine, event.roomId, null);
        let service;
        try {
            service = await this.#backend.ensureService(ownerId, active.workspaceId);
        } catch (error) {
            this.#stopTyping(dmTypingKey);
            this.#onError?.("dm-service", error);
            await adapter
                ?.sendMessage(
                    event.roomId,
                    this.#formatUserFailure(
                        error,
                        "Could not reach Plurnk right now. Try again shortly.",
                        "owner",
                    ),
                    { replyToMessageId: event.messageId },
                )
                .catch(() => undefined);
            return;
        }

        const dmMediaCandidates: Array<{
            readonly messageId: string;
            readonly item: ChatMediaItem;
            readonly fromReply: boolean;
        }> = [];
        for (const item of event.media ?? []) {
            dmMediaCandidates.push({ messageId: event.messageId, item, fromReply: false });
        }
        for (const item of event.replyToMedia ?? []) {
            dmMediaCandidates.push({
                messageId: event.replyToMessageId ?? event.messageId,
                item,
                fromReply: true,
            });
        }
        if (event.media !== undefined && event.media.length > 0) {
            await this.#indexMessageMedia(
                active.id,
                activeSession,
                event.messageId,
                event.media,
            ).catch(() => undefined);
        }
        const { attachments, notes } = await this.#preparePromptAttachments(
            event.engine,
            dmMediaCandidates,
        );
        const dmPromptParts: string[] = [];
        if (typeof event.replyToMessageId === "string" && event.replyToMessageId.length > 0) {
            dmPromptParts.push(
                formatReplyProvenance(
                    event.replyToMessageId,
                    event.replyToSender ?? null,
                    event.replyToText ?? null,
                ),
            );
        }
        if (notes.length > 0) {
            dmPromptParts.push(...notes);
        }
        if (trimmed.length > 0) {
            dmPromptParts.push(trimmed);
        }
        const dmPromptText = dmPromptParts.join("\n\n");
        if (dmPromptText.length === 0 && attachments.length === 0) {
            this.#stopTyping(dmTypingKey);
            return;
        }

        const proposalPolicy = this.#resolveProposalPolicy(active);
        try {
            const receipt = await this.#acpBridge.promptSession({
                ...this.#serviceTarget(ownerId, service),
                ...(service.workspacePath !== undefined
                    ? { workspacePath: service.workspacePath }
                    : {}),
                workspaceId: active.workspaceId,
                ...(active.daemonWorkspaceId !== null
                    ? { daemonWorkspaceId: active.daemonWorkspaceId }
                    : {}),
                sessionName: activeSession,
                actor: formatChatActor(event.sender),
                text: dmPromptText,
                ...(attachments.length > 0 ? { attachments } : {}),
                ...(proposalPolicy !== undefined ? { proposalPolicy } : {}),
                interactive: true,
                messageId: event.messageId,
            });
            if (
                receipt.daemonWorkspaceId > 0 &&
                active.daemonWorkspaceId !== receipt.daemonWorkspaceId
            ) {
                await this.#store
                    .setWorkspaceDaemonId?.(active.id, receipt.daemonWorkspaceId)
                    .catch(() => undefined);
            }
        } catch (error) {
            this.#stopTyping(dmTypingKey);
            this.#onError?.("dm-prompt", error);
            await adapter
                ?.sendMessage(
                    event.roomId,
                    this.#formatUserFailure(
                        error,
                        "Could not dispatch your message to Plurnk right now. Try again shortly.",
                        "owner",
                    ),
                    { replyToMessageId: event.messageId },
                )
                .catch(() => undefined);
        }
    }

    #serviceTarget(ownerId: string, service: ResolvedPlurnkService): PlurnkTargetCoords {
        return {
            ownerId,
            origin: service.origin,
            ...(service.socketPath !== undefined ? { socketPath: service.socketPath } : {}),
            ...(service.fetchImpl !== undefined ? { fetchImpl: service.fetchImpl } : {}),
            ...(service.getAuthToken !== undefined ? { getAuthToken: service.getAuthToken } : {}),
        };
    }

    #validateWorkspaceId(workspaceId: string): string | null {
        if (this.#backend.validateWorkspaceId !== undefined) {
            return this.#backend.validateWorkspaceId(workspaceId);
        }
        const validated = validateWorkspaceName(workspaceId, "workspace");
        if (!validated.ok) {
            return `${validated.detail} ${validated.recovery}`;
        }
        if (!isValidWorkspaceId(workspaceId)) {
            return "Workspace names must be at most 255 characters.";
        }
        return null;
    }

    async #discoverRemoteWorkspaces(ownerId: string): Promise<readonly RemoteWorkspaceSummary[]> {
        if (
            this.#backend.discoverRemoteWorkspaces !== true ||
            this.#acpBridge.listWorkspaces === undefined
        ) {
            return [];
        }
        try {
            const service = await this.#backend.ensureService(ownerId);
            return await this.#acpBridge.listWorkspaces(this.#serviceTarget(ownerId, service));
        } catch (error) {
            this.#onError?.("workspace-list", error);
            return [];
        }
    }

    async #listOwnerWorkspaceChoices(ownerId: string): Promise<readonly WorkspaceChoice[]> {
        const local = await this.#store.listWorkspacesByOwner(ownerId);
        const byId = new Map<string, WorkspaceChoice>();
        for (const ws of local) {
            byId.set(ws.workspaceId, {
                workspaceId: ws.workspaceId,
                label: ws.label,
                kind: ws.kind,
                active: ws.active,
            });
        }
        const remote = await this.#discoverRemoteWorkspaces(ownerId);
        for (const ws of remote) {
            if (!byId.has(ws.name)) {
                byId.set(ws.name, {
                    workspaceId: ws.name,
                    label: ws.projectLabel ?? ws.name,
                    kind: "remote",
                    active: true,
                });
            }
        }
        return [...byId.values()];
    }

    async #selectDmWorkspace(
        ownerId: string,
        engine: ChatEngine,
        workspaceId: string,
    ): Promise<BoundWorkspace | null> {
        const local = await this.#store.getWorkspaceByOwnerAndId(ownerId, workspaceId);
        if (local !== null) {
            await this.#store.setDmActiveWorkspace(ownerId, local.workspaceId);
            return local;
        }
        const remote = await this.#discoverRemoteWorkspaces(ownerId);
        const matched = remote.find((ws) => ws.name === workspaceId);
        if (matched === undefined) {
            return null;
        }
        const created = await this.#store.upsertWorkspace({
            ownerId,
            workspaceId: matched.name,
            daemonWorkspaceId: matched.id,
            label: (matched.projectLabel ?? matched.name).slice(0, 160),
            kind: "personal",
            engine,
            roomId: null,
            active: true,
        });
        await this.#store.setDmActiveWorkspace(ownerId, created.workspaceId);
        return created;
    }

    async #resolveActiveDmWorkspace(
        ownerId: string,
        engine: ChatEngine,
    ): Promise<BoundWorkspace> {
        const pref = await this.#store.getDmPreference(ownerId);
        if (pref !== null) {
            const ws = await this.#store.getWorkspaceByOwnerAndId(ownerId, pref.activeWorkspaceId);
            if (ws !== null) {
                return ws;
            }
        }

        const existing = await this.#store.listWorkspacesByOwner(ownerId);
        if (existing.length > 0) {
            await this.#store.setDmActiveWorkspace(ownerId, existing[0].workspaceId);
            return existing[0];
        }

        const remote = await this.#discoverRemoteWorkspaces(ownerId);
        if (remote.length > 0) {
            const first = remote[0];
            const bound = await this.#store.upsertWorkspace({
                ownerId,
                workspaceId: first.name,
                daemonWorkspaceId: first.id,
                label: (first.projectLabel ?? first.name).slice(0, 160),
                kind: "personal",
                engine,
                roomId: null,
                active: true,
            });
            await this.#store.setDmActiveWorkspace(ownerId, bound.workspaceId);
            return bound;
        }

        const created = await this.#store.upsertWorkspace({
            ownerId,
            workspaceId: defaultDmWorkspaceId(this.#botHandle),
            label: "Direct Messages",
            kind: "personal",
            engine,
            roomId: null,
            active: true,
        });
        await this.#store.setDmActiveWorkspace(ownerId, created.workspaceId);
        return created;
    }

    async #resolveActiveDmSession(ownerId: string): Promise<string> {
        const pref = await this.#store.getDmPreference(ownerId);
        return pref?.activeSessionName || DM_SESSION_NAME;
    }

    async #listDmSessions(ownerId: string, workspaceId: string): Promise<readonly string[]> {
        const names = new Set<string>([DM_SESSION_NAME]);
        if (this.#acpBridge.listSessions !== undefined) {
            try {
                const service = await this.#backend.ensureService(ownerId, workspaceId);
                const listed = await this.#acpBridge.listSessions({
                    ...this.#serviceTarget(ownerId, service),
                    workspaceId,
                });
                for (const item of listed) {
                    if (SESSION_NAME.test(item.name)) {
                        names.add(item.name);
                    }
                }
            } catch (error) {
                this.#onError?.("session-list", error);
            }
        }
        return [...names];
    }

    async #appendPassiveStreamLine(
        workspace: BoundWorkspace,
        service: ResolvedPlurnkService,
        sessionName: string,
        line: string,
    ): Promise<void> {
        if (this.#streamBatchMs <= 0) {
            await this.#sendPassiveStreamContent(workspace, service, sessionName, `${line}\n`);
            return;
        }
        const key = `${workspace.ownerId}:${workspace.workspaceId}:${sessionName}`;
        let batch = this.#passiveStreamBatches.get(key);
        if (batch === undefined) {
            batch = {
                workspace,
                service,
                sessionName,
                lines: [],
                timer: null,
            };
            this.#passiveStreamBatches.set(key, batch);
        } else {
            batch.workspace = workspace;
            batch.service = service;
        }
        batch.lines.push(line);
        if (batch.lines.length >= this.#streamBatchMaxLines) {
            await this.#flushPassiveStreamKey(key);
            return;
        }
        if (batch.timer === null) {
            const timer = setTimeout(() => {
                this.#runBackground("passive-stream-append", () =>
                    this.#flushPassiveStreamKey(key),
                );
            }, this.#streamBatchMs);
            timer.unref();
            batch.timer = timer;
        }
    }

    async #flushPassiveStreamForSession(
        ownerId: string,
        workspaceId: string,
        sessionName: string,
    ): Promise<void> {
        await this.#flushPassiveStreamKey(`${ownerId}:${workspaceId}:${sessionName}`);
    }

    async #flushAllPassiveStreams(): Promise<void> {
        const keys = [...this.#passiveStreamBatches.keys()];
        for (const key of keys) {
            await this.#flushPassiveStreamKey(key).catch((error: unknown) => {
                this.#onError?.("passive-stream-append", error);
            });
        }
    }

    async #flushPassiveStreamKey(key: string): Promise<void> {
        const batch = this.#passiveStreamBatches.get(key);
        if (batch === undefined) return;
        this.#passiveStreamBatches.delete(key);
        if (batch.timer !== null) {
            clearTimeout(batch.timer);
            batch.timer = null;
        }
        if (batch.lines.length === 0) return;
        const content = `${batch.lines.join("\n")}\n`;
        await this.#sendPassiveStreamContent(
            batch.workspace,
            batch.service,
            batch.sessionName,
            content,
        );
    }

    async #sendPassiveStreamContent(
        workspace: BoundWorkspace,
        service: ResolvedPlurnkService,
        sessionName: string,
        content: string,
    ): Promise<void> {
        try {
            await this.#acpBridge.appendPassiveStream({
                ...this.#serviceTarget(workspace.ownerId, service),
                ...(service.workspacePath !== undefined
                    ? { workspacePath: service.workspacePath }
                    : {}),
                workspaceId: workspace.workspaceId,
                ...(workspace.daemonWorkspaceId !== null
                    ? { daemonWorkspaceId: workspace.daemonWorkspaceId }
                    : {}),
                target: passiveStreamUri(workspace.engine, sessionName),
                content,
                mimetype: "application/jsonl",
                mode: "append",
            });
        } catch (error) {
            if (extractPlurnkProblem(error)?.status === 507) {
                void this.#notifyOwnerStorageExceeded(workspace.ownerId);
            }
            throw error;
        }
    }

    async #resolveDeliveryTarget(
        ownerId: string,
        workspaceId: string,
        sessionName: string,
    ): Promise<{
        readonly kind: "group" | "dm";
        readonly engine: ChatEngine;
        readonly roomId: string;
        readonly threadId: string | null;
    } | null> {
        const workspace = await this.#store.getWorkspaceByOwnerAndId(ownerId, workspaceId);
        if (
            workspace !== null &&
            workspace.kind === "group" &&
            isGroupSessionName(sessionName)
        ) {
            if (!workspace.active || workspace.roomId === null) {
                return null;
            }
            return {
                kind: "group",
                engine: workspace.engine,
                roomId: workspace.roomId,
                threadId: threadIdFromSessionName(sessionName),
            };
        }

        const engine =
            this.#lastDmEngineByOwner.get(ownerId) ?? workspace?.engine ?? this.#defaultEngine;
        const ownerChatUserId = await this.#resolveOwnerChatUserId(ownerId, engine);
        if (ownerChatUserId === null) {
            return null;
        }
        if (sessionName === DM_SESSION_NAME) {
            return { kind: "dm", engine, roomId: ownerChatUserId, threadId: null };
        }
        const pref = await this.#store.getDmPreference(ownerId);
        if (
            pref !== null &&
            pref.activeWorkspaceId === workspaceId &&
            pref.activeSessionName === sessionName
        ) {
            return { kind: "dm", engine, roomId: ownerChatUserId, threadId: null };
        }
        return null;
    }

    #renderWorkspacesMenu(
        list: readonly WorkspaceChoice[],
        activeWorkspaceId: string,
        activeSessionName: string,
    ): { readonly text: string; readonly buttons: ChatButtonGrid } {
        const lines = list.map(
            (ws) =>
                `${ws.workspaceId === activeWorkspaceId ? "* " : "  "}${ws.workspaceId} (${ws.kind}${ws.active ? "" : ", paused"}): ${ws.label}`,
        );
        const rows: Array<Array<{ readonly text: string; readonly callbackData: string }>> = [];
        const limited = list.slice(0, 20);
        for (let i = 0; i < limited.length; i += 2) {
            const pair = limited.slice(i, i + 2).map((ws) => {
                const prefix = ws.workspaceId === activeWorkspaceId ? "✓ " : "";
                const label = `${prefix}${ws.label}`.slice(0, 32);
                return { text: label, callbackData: `ws:${ws.workspaceId}` };
            });
            rows.push(pair);
        }
        return {
            text: `Your workspaces (DM targets #${activeSessionName}):\n${lines.join("\n")}\n\nTap a workspace below or use /use <workspaceId> to switch.`,
            buttons: rows,
        };
    }

    #renderSessionsMenu(
        workspaceId: string,
        sessions: readonly string[],
        activeSessionName: string,
    ): { readonly text: string; readonly buttons: ChatButtonGrid } {
        const lines = sessions.map(
            (name) => `${name === activeSessionName ? "* " : "  "}#${name}`,
        );
        const rows: Array<Array<{ readonly text: string; readonly callbackData: string }>> = [];
        const limited = sessions.slice(0, 20);
        for (let i = 0; i < limited.length; i += 2) {
            rows.push(
                limited.slice(i, i + 2).map((name) => ({
                    text: `${name === activeSessionName ? "✓ " : ""}#${name}`.slice(0, 32),
                    callbackData: `sess:${name}`,
                })),
            );
        }
        return {
            text: `Sessions on workspace "${workspaceId}":\n${lines.join("\n")}\n\nTap a session below or use /session <name> to switch.`,
            buttons: rows,
        };
    }

    #markOwnerAdminVerified(engine: ChatEngine, roomId: string, ownerId: string): void {
        const key = `${engine}:${roomId}:${ownerId}`;
        this.#ownerAdminVerifiedAt.delete(key);
        this.#ownerAdminVerifiedAt.set(key, this.#now());
        if (this.#ownerAdminVerifiedAt.size > MAX_ADMIN_CACHE_ENTRIES) {
            const oldest = this.#ownerAdminVerifiedAt.keys().next().value;
            if (oldest !== undefined) {
                this.#ownerAdminVerifiedAt.delete(oldest);
            }
        }
    }

    #clearOwnerAdminCacheForRoom(engine: ChatEngine, roomId: string): void {
        const prefix = `${engine}:${roomId}:`;
        for (const key of this.#ownerAdminVerifiedAt.keys()) {
            if (key.startsWith(prefix)) {
                this.#ownerAdminVerifiedAt.delete(key);
            }
        }
    }

    async #verifyOwnerStillAdmin(
        engine: ChatEngine,
        roomId: string,
        ownerId: string,
    ): Promise<boolean> {
        const adapter = this.#adapterFor(engine);
        if (adapter === null) return true;
        const key = `${engine}:${roomId}:${ownerId}`;
        const verifiedAt = this.#ownerAdminVerifiedAt.get(key);
        if (
            verifiedAt !== undefined &&
            this.#ownerAdminCheckTtlMs > 0 &&
            this.#now() - verifiedAt < this.#ownerAdminCheckTtlMs
        ) {
            return true;
        }
        const ownerChatUserId = await this.#resolveOwnerChatUserId(ownerId, engine);
        if (ownerChatUserId === null) {
            await this.#pauseRoomForOwnerDemotion(engine, roomId);
            return false;
        }
        let role: ChatMemberRole | null;
        try {
            role = await adapter.getMemberRole(roomId, ownerChatUserId);
        } catch (error) {
            // Fail-open on transient API / network blips so a brief outage never pauses a live room.
            this.#onError?.("owner-admin-check", error);
            return true;
        }
        if (role === "admin") {
            this.#markOwnerAdminVerified(engine, roomId, ownerId);
            return true;
        }
        await this.#pauseRoomForOwnerDemotion(engine, roomId);
        return false;
    }

    #publicRoomHandle(room: { readonly handle?: string | null }): string | null {
        if (typeof room.handle !== "string") {
            return null;
        }
        const cleaned = room.handle.trim().replace(/^@+/u, "");
        return cleaned.length > 0 ? cleaned : null;
    }

    #isDisallowedPublicRoom(room: {
        readonly handle?: string | null;
        readonly isPublic?: boolean;
    }): boolean {
        if (this.#allowPublicRooms) return false;
        return room.isPublic === true || this.#publicRoomHandle(room) !== null;
    }

    #publicRoomRefusalMessage(handle: string | null): string {
        const label = handle !== null ? ` (@${handle})` : "";
        return (
            `Public rooms${label} are disabled on @${this.#botHandle} ` +
            "(PLURNKBOT_ALLOW_PUBLIC_ROOMS=0). Use a private room instead, or opt in explicitly on a hardened daemon."
        );
    }

    async #pauseRoomForPublicVisibility(room: ChatRoomProfile): Promise<void> {
        const existing = await this.#store.getWorkspaceByRoom(room.engine, room.roomId);
        await this.#store.deactivateWorkspaceByRoom(room.engine, room.roomId);
        this.#clearOwnerAdminCacheForRoom(room.engine, room.roomId);
        if (existing !== null) {
            await this.#refreshWorkspaceMcpCatalog(existing);
        }
        const handle = this.#publicRoomHandle(room);
        const label = handle !== null ? ` (@${handle})` : "";
        const text =
            `This room now has a public handle${label}, so @${this.#botHandle} has paused live delivery ` +
            "(PLURNKBOT_ALLOW_PUBLIC_ROOMS=0). Remove the public handle or opt in explicitly on a hardened daemon to resume.";
        await this.#notifyOwnerOrRoom(existing?.ownerId ?? null, room, text);
    }

    async #canWakeRoom(workspace: BoundWorkspace, sender: ChatParticipant): Promise<boolean> {
        if (this.#groupWake === "all") {
            return true;
        }
        const senderOwnerId = await this.#backend.authorizeOwner(sender);
        return senderOwnerId === workspace.ownerId;
    }

    #resolveProposalPolicy(workspace: BoundWorkspace): AcpProposalPolicy | undefined {
        if (workspace.kind !== "group" && workspace.roomId === null) {
            return undefined;
        }
        return this.#groupProposals === "inherit" ? undefined : this.#groupProposals;
    }

    #formatUserFailure(
        error: unknown,
        fallback: string,
        audience: "owner" | "room" | "inline" = "room",
    ): string {
        if (
            error instanceof HttpError &&
            (error.status === 429 ||
                error.status === 502 ||
                error.status === 503 ||
                error.status === 504 ||
                error.status === 507) &&
            error.message.trim().length > 0
        ) {
            return error.message.trim();
        }
        const problem = extractPlurnkProblem(error);
        if (problem !== null) {
            if (problem.status === 507) {
                if (audience === "room") {
                    return "Storage quota reached for this workspace. Ask the workspace owner to free space.";
                }
                if (audience === "inline") {
                    return "Storage quota reached. Free space in your Plurnk workspace to continue.";
                }
                const summary = formatProblemSummary(problem);
                if (summary.length > 0) {
                    return summary;
                }
                return "Storage quota reached. Remove unneeded files or sessions in this workspace, or manage storage in Web Settings.";
            }
            if (problem.status === 401 || problem.status === 403) {
                if (audience === "room") {
                    return "Plurnk authorization failed for this workspace. Ask the workspace owner to check credentials or permissions.";
                }
                if (audience === "inline") {
                    return "Plurnk authorization failed. Check your Plurnk credentials or token permissions.";
                }
                const summary = formatProblemSummary(problem);
                if (summary.length > 0) {
                    return summary;
                }
            }
            const summary = formatProblemSummary(problem);
            if (summary.length > 0) {
                return summary;
            }
        }
        const text = error instanceof Error ? error.message : String(error);
        if (/quota-exceeded|insufficient storage|\b507\b/iu.test(text)) {
            if (audience === "room") {
                return "Storage quota reached for this workspace. Ask the workspace owner to free space.";
            }
            if (audience === "inline") {
                return "Storage quota reached. Free space in your Plurnk workspace to continue.";
            }
            return "Storage quota reached. Remove unneeded files or sessions in this workspace, or manage storage in Web Settings.";
        }
        return fallback;
    }

    async #handleDmStorageCommand(
        ownerId: string,
        engine: ChatEngine,
        roomId: string,
        replyToMessageId: string,
        rawArgs: string,
    ): Promise<void> {
        const adapter = this.#adapterFor(engine);
        const sub = rawArgs.trim().toLowerCase();
        if (sub !== "" && sub !== "status") {
            await adapter?.sendMessage(roomId, "Usage: /storage", {
                replyToMessageId,
            });
            return;
        }
        const active = await this.#resolveActiveDmWorkspace(ownerId, engine);
        let service;
        try {
            service = await this.#backend.ensureService(ownerId, active.workspaceId);
        } catch (error) {
            this.#onError?.("dm-storage", error);
            await adapter?.sendMessage(
                roomId,
                this.#formatUserFailure(
                    error,
                    "Could not reach your Plurnk service for storage telemetry.",
                    "owner",
                ),
                { replyToMessageId },
            );
            return;
        }
        if (this.#acpBridge.getStorageStatus === undefined) {
            await adapter?.sendMessage(
                roomId,
                "Storage telemetry is unavailable on this bridge.",
                { replyToMessageId },
            );
            return;
        }
        const target = this.#serviceTarget(ownerId, service);
        let status;
        try {
            status = await this.#acpBridge.getStorageStatus(target, { refresh: true });
        } catch (error) {
            this.#onError?.("dm-storage", error);
            await adapter?.sendMessage(
                roomId,
                this.#formatUserFailure(
                    error,
                    "Could not read storage status from Plurnk right now.",
                    "owner",
                ),
                { replyToMessageId },
            );
            return;
        }
        const report = formatStorageStatusReport(status, {
            reclaimCommand: null,
            includeWorkspace: false,
            includeLargest: false,
        });
        await adapter?.sendMessage(roomId, report, { replyToMessageId });
    }

    #startTyping(
        key: string,
        engine: ChatEngine,
        roomId: string,
        threadId: string | null,
    ): void {
        this.#stopTyping(key);
        const adapter = this.#adapterFor(engine);
        if (adapter === null || adapter.sendTyping === undefined) return;
        const sendTyping = (): void => {
            void adapter
                .sendTyping?.(roomId, threadId !== null ? { threadId } : undefined)
                .catch(() => undefined);
        };
        const deadline = setTimeout(() => {
            this.#stopTyping(key);
        }, MAX_TYPING_DURATION_MS);
        deadline.unref();
        const handle: TypingHandle = {
            initialTimer: null,
            intervalTimer: null,
            deadline,
        };
        this.#typingHandles.set(key, handle);

        const beginLoop = (): void => {
            handle.initialTimer = null;
            if (this.#typingHandles.get(key) !== handle) return;
            sendTyping();
            const interval = setInterval(sendTyping, this.#typingIntervalMs);
            interval.unref();
            handle.intervalTimer = interval;
        };

        if (this.#typingInitialDelayMs <= 0) {
            beginLoop();
        } else {
            const initial = setTimeout(beginLoop, this.#typingInitialDelayMs);
            initial.unref();
            handle.initialTimer = initial;
        }
    }

    #stopTyping(key: string): void {
        const handle = this.#typingHandles.get(key);
        if (handle === undefined) return;
        this.#typingHandles.delete(key);
        if (handle.initialTimer !== null) {
            clearTimeout(handle.initialTimer);
        }
        if (handle.intervalTimer !== null) {
            clearInterval(handle.intervalTimer);
        }
        clearTimeout(handle.deadline);
    }

    #stopAllTyping(): void {
        for (const handle of this.#typingHandles.values()) {
            if (handle.initialTimer !== null) {
                clearTimeout(handle.initialTimer);
            }
            if (handle.intervalTimer !== null) {
                clearInterval(handle.intervalTimer);
            }
            clearTimeout(handle.deadline);
        }
        this.#typingHandles.clear();
    }

    async #onInlineQuery(
        event: Extract<ChatInboundEvent, { readonly kind: "inline_query" }>,
    ): Promise<void> {
        // Inline typing fires on every pause: NEVER wake daemons, write DB rows, or burn tokens.
        const adapter = this.#adapterFor(event.engine);
        if (adapter === null || adapter.answerInlineQuery === undefined) return;

        if (event.chatType === "sender") {
            await adapter.answerInlineQuery(event.queryId, [], {
                cacheTimeSec: 0,
                isPersonal: true,
            });
            return;
        }

        const query = event.query.trim();
        if (query.length === 0) {
            await adapter.answerInlineQuery(event.queryId, [], {
                cacheTimeSec: 0,
                isPersonal: true,
                button: {
                    text: `🐹 Open @${this.#botHandle}`,
                    startParameter: "inline",
                },
            });
            return;
        }

        const resultId = `ask_${createHash("sha256").update(query).digest("base64url").slice(0, 16)}`;
        const isGroupChat = event.chatType === "group" || event.chatType === "supergroup";
        const title = isGroupChat
            ? "🐹 Quick inline answer (no group memory)"
            : "🐹 Ask Plurnk";
        await adapter.answerInlineQuery(
            event.queryId,
            [
                {
                    id: resultId,
                    title,
                    description: query.slice(0, 120),
                    messageText: formatInlinePlaceholder(query),
                    format: "markdown",
                    buttons: [
                        [{ text: "🐹 Thinking…", callbackData: INLINE_PENDING_CALLBACK_DATA }],
                    ],
                },
            ],
            {
                cacheTimeSec: 0,
                isPersonal: true,
            },
        );
    }

    async #onInlineChosen(
        event: Extract<ChatInboundEvent, { readonly kind: "inline_chosen" }>,
    ): Promise<void> {
        const adapter = this.#adapterFor(event.engine);
        if (adapter === null || adapter.editInlineMessage === undefined) return;

        const query = event.query.trim();
        const inlineMessageId = event.inlineMessageId?.trim() ?? "";
        if (inlineMessageId.length === 0) {
            this.#onError?.(
                "inline-missing-message-id",
                new Error(
                    "chosen_inline_result omitted inline_message_id; enable Inline Feedback (100%) in @BotFather.",
                ),
            );
            return;
        }
        if (query.length === 0) return;

        const ownerId = await this.#backend.authorizeOwner(event.sender);
        if (ownerId === null) {
            await adapter
                .editInlineMessage(
                    inlineMessageId,
                    `${formatInlineQuote(query)}\n\n🐹 @${this.#botHandle} is private to its owner.`,
                    { format: "markdown", buttons: [] },
                )
                .catch(() => undefined);
            return;
        }

        const defaultWorkspaceId = defaultDmWorkspaceId(this.#botHandle);
        if (this.#backend.checkQuota !== undefined) {
            const quota = await this.#backend.checkQuota(ownerId);
            if (quota.overQuota) {
                await adapter
                    .editInlineMessage(
                        inlineMessageId,
                        `${formatInlineQuote(query)}\n\n🐹 ${quota.message ?? "Usage quota reached."}`,
                        {
                            format: "markdown",
                            buttons: this.#websiteInlineButtons(defaultWorkspaceId, false),
                        },
                    )
                    .catch(() => undefined);
                return;
            }
        }

        const workspace = await this.#resolvePersonalInlineWorkspace(ownerId, event.engine);
        const messageId = `inline:${inlineMessageId}`;
        const turn: PendingInlineTurn = {
            messageId,
            inlineMessageId,
            ownerId,
            engine: event.engine,
            workspaceId: workspace.workspaceId,
            query,
            createdAtMs: this.#now(),
            lastEditedAtMs: 0,
            lastText: "",
        };
        this.#recordPendingInlineTurn(turn);

        try {
            const service = await this.#backend.ensureService(ownerId, workspace.workspaceId);
            const receipt = await this.#acpBridge.promptSession({
                ...this.#serviceTarget(ownerId, service),
                ...(service.workspacePath !== undefined
                    ? { workspacePath: service.workspacePath }
                    : {}),
                workspaceId: workspace.workspaceId,
                ...(workspace.daemonWorkspaceId !== null
                    ? { daemonWorkspaceId: workspace.daemonWorkspaceId }
                    : {}),
                sessionName: INLINE_SESSION_NAME,
                actor: formatChatActor(event.sender),
                text: query,
                proposalPolicy: "reject",
                interactive: false,
                messageId,
                systemPrompt: INLINE_SESSION_SYSTEM_PROMPT,
            });
            if (
                receipt.daemonWorkspaceId > 0 &&
                workspace.daemonWorkspaceId !== receipt.daemonWorkspaceId
            ) {
                await this.#store
                    .setWorkspaceDaemonId?.(workspace.id, receipt.daemonWorkspaceId)
                    .catch(() => undefined);
            }
        } catch (error) {
            this.#pendingInlineTurns.delete(messageId);
            this.#onError?.("inline-prompt", error);
            const failure = this.#formatUserFailure(
                error,
                "Could not reach Plurnk right now. Try again shortly.",
                "inline",
            );
            const raw = `${formatInlineQuote(query)}\n\n🐹 ${failure}`;
            const fitted = adapter.fitInlineMessage?.(raw, "markdown") ?? {
                text: raw,
                truncated: false,
            };
            await adapter
                .editInlineMessage(inlineMessageId, fitted.text, {
                    format: "markdown",
                    buttons: this.#websiteInlineButtons(workspace.workspaceId, false),
                })
                .catch(() => undefined);
        }
    }

    async #resolvePersonalInlineWorkspace(
        ownerId: string,
        engine: ChatEngine,
    ): Promise<BoundWorkspace> {
        const primaryId = defaultDmWorkspaceId(this.#botHandle);
        const primary = await this.#store.getWorkspaceByOwnerAndId(ownerId, primaryId);
        if (primary !== null && primary.kind === "personal") {
            return primary;
        }
        const targetId = primary === null ? primaryId : DEFAULT_PERSONAL_WORKSPACE_ID;
        const existingFallback =
            targetId === primaryId
                ? null
                : await this.#store.getWorkspaceByOwnerAndId(ownerId, targetId);
        if (existingFallback !== null && existingFallback.kind === "personal") {
            return existingFallback;
        }
        return await this.#store.upsertWorkspace({
            ownerId,
            workspaceId: targetId,
            label: "Direct Messages",
            kind: "personal",
            engine,
            roomId: null,
            active: true,
        });
    }

    #recordPendingInlineTurn(turn: PendingInlineTurn): void {
        const now = this.#now();
        for (const [key, entry] of this.#pendingInlineTurns.entries()) {
            if (now - entry.createdAtMs > PENDING_INLINE_TTL_MS) {
                this.#pendingInlineTurns.delete(key);
            }
        }
        this.#pendingInlineTurns.delete(turn.messageId);
        this.#pendingInlineTurns.set(turn.messageId, turn);
        while (this.#pendingInlineTurns.size > MAX_PENDING_INLINE_TURNS) {
            const oldest = this.#pendingInlineTurns.keys().next().value;
            if (oldest === undefined) break;
            this.#pendingInlineTurns.delete(oldest);
        }
    }

    #findPendingInlineTurn(reply: AgentReplyEvent): PendingInlineTurn | null {
        if (reply.replyToMessageId !== undefined) {
            const exact = this.#pendingInlineTurns.get(reply.replyToMessageId);
            if (exact !== undefined && exact.ownerId === reply.ownerId) {
                return exact;
            }
            return null;
        }
        let matched: PendingInlineTurn | null = null;
        for (const candidate of this.#pendingInlineTurns.values()) {
            if (
                candidate.ownerId === reply.ownerId &&
                candidate.workspaceId === reply.workspaceId
            ) {
                if (matched !== null) {
                    return null;
                }
                matched = candidate;
            }
        }
        return matched;
    }

    async #deliverInlineReply(pending: PendingInlineTurn, reply: AgentReplyEvent): Promise<void> {
        const adapter = this.#adapterFor(pending.engine);
        const trimmed = reply.text.trim();
        if (trimmed.length > 0) {
            pending.lastText = trimmed;
        }
        const effectiveBody = pending.lastText.length > 0 ? pending.lastText : "(No response)";
        const isTerminal = reply.op === "done" || reply.op === "fail";

        if (!isTerminal) {
            const now = this.#now();
            if (
                adapter === null ||
                adapter.editInlineMessage === undefined ||
                now - pending.lastEditedAtMs < INLINE_PROGRESS_EDIT_INTERVAL_MS
            ) {
                return;
            }
            pending.lastEditedAtMs = now;
            const raw = `${formatInlineQuote(pending.query)}\n\n${effectiveBody}`;
            const fitted = adapter.fitInlineMessage?.(raw, "markdown") ?? {
                text: raw,
                truncated: false,
            };
            await adapter
                .editInlineMessage(pending.inlineMessageId, fitted.text, {
                    format: "markdown",
                    buttons: [
                        [{ text: "🐹 Thinking…", callbackData: INLINE_PENDING_CALLBACK_DATA }],
                    ],
                })
                .catch(() => undefined);
            return;
        }

        this.#pendingInlineTurns.delete(pending.messageId);
        if (adapter === null || adapter.editInlineMessage === undefined) return;
        const raw = `${formatInlineQuote(pending.query)}\n\n${effectiveBody}`;
        const fitted = adapter.fitInlineMessage?.(raw, "markdown") ?? {
            text: raw,
            truncated: false,
        };
        const buttons = this.#websiteInlineButtons(pending.workspaceId, fitted.truncated);
        await adapter.editInlineMessage(pending.inlineMessageId, fitted.text, {
            format: "markdown",
            buttons,
        });
    }

    #websiteInlineButtons(workspaceId: string, truncated: boolean): ChatButtonGrid {
        if (truncated) {
            const sessionUrl =
                this.#backend.buildWebSessionUrl?.(workspaceId, INLINE_SESSION_NAME) ?? null;
            const sessionHost = hostnameLabelForHttpsUrl(sessionUrl);
            if (sessionUrl !== null && sessionHost !== null) {
                return [[{ text: `🐹 Full reply · ${sessionHost}`, url: sessionUrl }]];
            }
        }
        const homeUrl = this.#backend.webHomeUrl ?? null;
        const homeHost = hostnameLabelForHttpsUrl(homeUrl);
        if (homeUrl !== null && homeHost !== null) {
            return [[{ text: `🐹 ${homeHost}`, url: homeUrl }]];
        }
        return [];
    }
}
