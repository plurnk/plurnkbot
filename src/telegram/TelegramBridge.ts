// {§plurnkbot-telegram-bridge} {§plurnkbot-backend-seam}
// Telegram ingress coordinator: webhook and long-polling update ingestion, admin-verified group
// workspace binding (/bind), owner-demotion detach, forum topic sessions (#topic-<T>), inline
// proposal approvals, full-chat transcript hoovering, DM workspace/session switching, and replies.
import { randomBytes } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import {
    isValidWorkspaceId,
    type GroupProposalPolicy,
    type GroupWakePolicy,
} from "../Config.ts";
import HttpError from "../HttpError.ts";
import {
    buildPlurnkMcpResourceUri,
    buildTelegramMediaResourceUri,
} from "../mcp/PlurnkbotMcpServer.ts";
import type {
    AcpBridgePort,
    AcpProposalPolicy,
    AgentElicitationRequest,
    AgentLoopStateEvent,
    AgentProposalRequest,
    AgentReplyEvent,
    ExteriorActorPayload,
    PromptAttachment,
    RemoteWorkspaceSummary,
} from "./PlurnkAcpBridge.ts";
import type { PlurnkBackend } from "./PlurnkBackend.ts";
import {
    DEFAULT_MAX_MEDIA_BYTES,
    extractTelegramUpdateId,
    isSupportedMediaMimeType,
    type TelegramBotCommand,
    type TelegramChatRole,
    type TelegramGroupProfile,
    type TelegramInboundEvent,
    type TelegramInlineKeyboard,
    type TelegramMediaItem,
    type TelegramParticipant,
    type TelegramSendOptions,
    type TelegramTransport,
} from "./TelegramClient.ts";
import { escapeTelegramHtml } from "./TelegramFormatting.ts";
import type { BoundWorkspace, TelegramStateStore } from "./TelegramStateStore.ts";
import TranscriptStore, {
    type HooverReceipt,
    type TranscriptFlushSummary,
    type TranscriptMediaEntry,
} from "./TranscriptStore.ts";

export const GROUP_SESSION_NAME = "chat";
export const DM_SESSION_NAME = "dm";
export const DEFAULT_PERSONAL_WORKSPACE_ID = "personal";
export const DEFAULT_PRIVATE_BOT_COMMANDS: readonly TelegramBotCommand[] = Object.freeze([
    { command: "workspaces", description: "List and switch active DM workspace" },
    { command: "sessions", description: "List and switch active DM session" },
    { command: "new", description: "Create a workspace (/new <id> [label])" },
    { command: "status", description: "Show active workspace and session" },
    { command: "storage", description: "Inspect storage usage or reclaim space" },
    { command: "help", description: "Show Plurnkbot commands and status" },
]);
export const DEFAULT_GROUP_BOT_COMMANDS: readonly TelegramBotCommand[] = Object.freeze([
    { command: "bind", description: "Bind this group to a Plurnk workspace" },
    { command: "status", description: "Show bound workspace and topic session" },
    { command: "help", description: "Show Plurnkbot group commands" },
]);

const TOPIC_SESSION_PREFIX = "topic-";
const TOPIC_SESSION_PATTERN = /^topic-([1-9][0-9]{0,15})$/u;
const SESSION_NAME_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/u;
const DEFAULT_TYPING_INTERVAL_MS = 4000;
const MAX_TYPING_DURATION_MS = 5 * 60 * 1000;
const MAX_WEBHOOK_BODY_BYTES = 256 * 1024;
const MAX_DEDUP_UPDATE_IDS = 10000;
const MAX_WORKSPACE_ID_LENGTH = 63;
const MAX_CALLBACK_DATA_BYTES = 64;
const MAX_CALLBACK_TOKENS = 512;
const DEFAULT_OWNER_ADMIN_CHECK_TTL_MS = 60_000;
const MAX_ADMIN_CACHE_ENTRIES = 1024;
const MAX_MEDIA_RECORDS_PER_WORKSPACE = 2000;
const RESERVED_ACTORS = new Set(["_plurnk", ".", "..", "operator", "anonymous", "client", "owner"]);

export interface TelegramBridgeOptions {
    readonly botHandle: string;
    readonly store: TelegramStateStore;
    readonly backend: PlurnkBackend;
    readonly telegram: TelegramTransport | null;
    readonly acpBridge: AcpBridgePort;
    readonly transcripts?: TranscriptStore;
    readonly typingIntervalMs?: number;
    readonly canReadAllGroupMessages?: boolean;
    readonly ownerAdminCheckTtlMs?: number;
    readonly mcpAlias?: string | null;
    readonly maxMediaBytes?: number;
    readonly allowPublicGroups?: boolean;
    readonly groupWake?: GroupWakePolicy;
    readonly groupProposals?: GroupProposalPolicy;
    readonly now?: () => number;
    readonly onError?: (stage: string, error: unknown) => void;
}

export interface IngestUpdateResult {
    readonly processed: number;
    readonly duplicate: boolean;
}

export function workspaceIdForGroup(chatId: string): string {
    const digits = chatId.replace(/[^0-9]/gu, "");
    if (digits.length === 0) {
        throw new RangeError(`Cannot derive workspace id from chatId ${JSON.stringify(chatId)}.`);
    }
    return `tg-${digits.slice(0, 56)}`;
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
    chatId: string,
    existingIds: Iterable<string> = [],
): string {
    const prefix = defaultDmWorkspaceId(botHandle);
    const digits = chatId.replace(/[^0-9]/gu, "");
    const slug = slugifyWorkspaceSegment(groupTitle);
    const rawBody = slug.length > 0 ? slug : digits.length > 0 ? digits : "group";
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
    return workspaceIdForGroup(chatId);
}

export function sessionNameForThread(threadId: number | null): string {
    if (threadId === null) {
        return GROUP_SESSION_NAME;
    }
    if (!Number.isSafeInteger(threadId) || threadId <= 0) {
        throw new RangeError(`Invalid Telegram topic threadId: ${String(threadId)}.`);
    }
    return `${TOPIC_SESSION_PREFIX}${threadId}`;
}

export function threadIdFromSessionName(sessionName: string): number | null {
    const match = TOPIC_SESSION_PATTERN.exec(sessionName);
    if (match === null) {
        return null;
    }
    const parsed = Number(match[1]);
    return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : null;
}

export function isGroupSessionName(sessionName: string): boolean {
    return sessionName === GROUP_SESSION_NAME || threadIdFromSessionName(sessionName) !== null;
}

function sanitizeActorDisplayName(raw: string): string | undefined {
    let cleaned = "";
    for (let i = 0; i < raw.length; i += 1) {
        const code = raw.charCodeAt(i);
        cleaned += code <= 0x1f || code === 0x7f ? " " : raw[i];
    }
    const collapsed = cleaned.replace(/\s+/gu, " ").trim().slice(0, 256);
    return collapsed.length > 0 ? collapsed : undefined;
}

export function formatTelegramActor(participant: TelegramParticipant): ExteriorActorPayload {
    const name = sanitizeActorDisplayName(participant.displayName);
    let handle: string | undefined;
    if (participant.username !== null) {
        const cleaned = participant.username.trim().replace(/^@+/u, "");
        if (
            cleaned.length > 0 &&
            cleaned.length <= 64 &&
            !RESERVED_ACTORS.has(cleaned.toLowerCase()) &&
            /^[A-Za-z0-9_.-]+$/u.test(cleaned)
        ) {
            handle = cleaned;
        }
    }
    return {
        id: participant.tgid,
        ...(handle !== undefined ? { handle } : {}),
        ...(name !== undefined ? { name } : {}),
    };
}

function formatReplyProvenance(
    replyToMessageId: string,
    replyToSender: TelegramParticipant | null,
): string {
    if (replyToSender === null) {
        return `Replying to message ${replyToMessageId}`;
    }
    if (replyToSender.isBot && replyToSender.username !== null) {
        return `Replying to message ${replyToMessageId} by @${replyToSender.username}`;
    }
    const cleanName = sanitizeActorDisplayName(replyToSender.displayName) ?? replyToSender.tgid;
    const label =
        replyToSender.username !== null
            ? `${cleanName} (@${replyToSender.username})`
            : `${cleanName} (tg:${replyToSender.tgid})`;
    return `Replying to message ${replyToMessageId} by ${label}`;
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
                "Telegram webhook payload exceeds maximum size.",
            );
        }
        chunks.push(buf);
    }
    try {
        return JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
    } catch (cause) {
        throw new HttpError(
            400,
            "invalid-webhook-payload",
            "Bad Request",
            "Telegram webhook body must be valid JSON.",
            { cause },
        );
    }
}

interface PendingProposalRecord {
    readonly ownerTgid: string;
    readonly chatId: string;
    readonly messageId: string;
    readonly summaryHtml: string;
    readonly groupNotice?: {
        readonly chatId: string;
        readonly messageId: string;
    };
    readonly proposal: AgentProposalRequest;
    settled: boolean;
}

interface PendingElicitationRecord {
    readonly ownerTgid: string;
    readonly chatId: string;
    readonly messageId: string;
    readonly summaryHtml: string;
    readonly elicitation: AgentElicitationRequest;
    settled: boolean;
}

interface TypingHandle {
    readonly timer: ReturnType<typeof setInterval>;
    readonly deadline: ReturnType<typeof setTimeout>;
}

interface WorkspaceChoice {
    readonly workspaceId: string;
    readonly label: string;
    readonly kind: "personal" | "group" | "remote";
    readonly active: boolean;
}

export default class TelegramBridge {
    readonly #botHandle: string;
    readonly #botHandleLower: string;
    readonly #store: TelegramStateStore;
    readonly #backend: PlurnkBackend;
    readonly #telegram: TelegramTransport | null;
    readonly #acpBridge: AcpBridgePort;
    readonly #transcripts: TranscriptStore;
    readonly #typingIntervalMs: number;
    readonly #ownerAdminCheckTtlMs: number;
    readonly #mcpAlias: string | null;
    readonly #maxMediaBytes: number;
    readonly #allowPublicGroups: boolean;
    readonly #groupWake: GroupWakePolicy;
    readonly #groupProposals: GroupProposalPolicy;
    readonly #now: () => number;
    readonly #onError: TelegramBridgeOptions["onError"];
    readonly #pendingByKey = new Map<string, Promise<void>>();
    readonly #inFlight = new Set<Promise<void>>();
    readonly #pendingProposals = new Map<string, PendingProposalRecord>();
    readonly #pendingElicitations = new Map<string, PendingElicitationRecord>();
    readonly #activeTextElicitationByOwner = new Map<string, PendingElicitationRecord>();
    readonly #typingHandles = new Map<string, TypingHandle>();
    readonly #callbackTokens = new Map<string, string>();
    readonly #ownerAdminVerifiedAt = new Map<string, number>();
    #canReadAllGroupMessages: boolean;

    constructor(options: TelegramBridgeOptions) {
        this.#botHandle = options.botHandle;
        this.#botHandleLower = options.botHandle.toLowerCase();
        this.#store = options.store;
        this.#backend = options.backend;
        this.#telegram = options.telegram;
        this.#acpBridge = options.acpBridge;
        this.#transcripts = options.transcripts ?? new TranscriptStore({ store: options.store });
        this.#typingIntervalMs = options.typingIntervalMs ?? DEFAULT_TYPING_INTERVAL_MS;
        this.#canReadAllGroupMessages = options.canReadAllGroupMessages ?? true;
        this.#ownerAdminCheckTtlMs =
            options.ownerAdminCheckTtlMs ?? DEFAULT_OWNER_ADMIN_CHECK_TTL_MS;
        const normalizedAlias =
            typeof options.mcpAlias === "string" && options.mcpAlias.trim().length > 0
                ? options.mcpAlias.trim().toLowerCase()
                : null;
        this.#mcpAlias = normalizedAlias;
        this.#maxMediaBytes = options.maxMediaBytes ?? DEFAULT_MAX_MEDIA_BYTES;
        this.#allowPublicGroups = options.allowPublicGroups ?? false;
        this.#groupWake = options.groupWake ?? "all";
        this.#groupProposals = options.groupProposals ?? "review";
        this.#now = options.now ?? (() => Date.now());
        this.#onError = options.onError;
    }

    get configured(): boolean {
        return this.#telegram !== null;
    }

    setCanReadAllGroupMessages(canReadAll: boolean): void {
        this.#canReadAllGroupMessages = canReadAll;
    }

    get botHandle(): string {
        return this.#botHandle;
    }

    async drain(timeoutMs?: number): Promise<void> {
        this.#stopAllTyping();
        const waitAll = async (): Promise<void> => {
            while (this.#inFlight.size > 0) {
                await Promise.allSettled([...this.#inFlight]);
            }
        };
        if (timeoutMs === undefined) {
            await waitAll();
            return;
        }
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
            await Promise.race([
                waitAll(),
                new Promise<void>((resolve) => {
                    timer = setTimeout(resolve, timeoutMs);
                    timer.unref();
                }),
            ]);
        } finally {
            if (timer !== undefined) {
                clearTimeout(timer);
            }
        }
    }

    async ingestUpdate(payload: unknown): Promise<IngestUpdateResult> {
        if (this.#telegram === null) {
            throw new HttpError(
                503,
                "telegram-unconfigured",
                "Service Unavailable",
                "Telegram bot integration is not configured on this instance.",
                { retryable: false },
            );
        }

        const events = this.#telegram.parseUpdate(payload);
        const updateId = extractTelegramUpdateId(payload);

        if (updateId !== null) {
            const fresh = await this.#store.recordTelegramUpdate(
                updateId,
                Date.now(),
                MAX_DEDUP_UPDATE_IDS,
            );
            if (!fresh) {
                return { processed: 0, duplicate: true };
            }
        }

        for (const event of events) {
            await this.#admitEvent(event);
        }

        return { processed: events.length, duplicate: false };
    }

    hasPendingInteraction(ownerTgid: string): boolean {
        for (const record of this.#pendingProposals.values()) {
            if (!record.settled && record.ownerTgid === ownerTgid) {
                return true;
            }
        }
        for (const record of this.#pendingElicitations.values()) {
            if (!record.settled && record.ownerTgid === ownerTgid) {
                return true;
            }
        }
        return false;
    }

    async handleWebhook(req: IncomingMessage, res: ServerResponse): Promise<void> {
        if (this.#telegram === null) {
            throw new HttpError(
                503,
                "telegram-unconfigured",
                "Service Unavailable",
                "Telegram bot integration is not configured on this deployment.",
                { retryable: false },
            );
        }

        const header = req.headers["x-telegram-bot-api-secret-token"];
        const secretToken = typeof header === "string" ? header : undefined;
        this.#telegram.verifyWebhookSecret(secretToken);

        const payload = await readJsonBody(req);
        const result = await this.ingestUpdate(payload);
        this.#writeJson(res, 200, { ok: true, ...result });
    }

    async processEvent(event: TelegramInboundEvent): Promise<void> {
        switch (event.kind) {
            case "bot_group_joined":
                await this.#onBotGroupJoined(event);
                return;
            case "bot_group_left":
                await this.#onBotGroupLeft(event.chatId);
                return;
            case "member_updated":
                await this.#onMemberUpdated(event);
                return;
            case "group_migrated":
                await this.#onGroupMigrated(event.oldChatId, event.newChatId);
                return;
            case "topic_updated":
                await this.#onTopicUpdated(event);
                return;
            case "group_message":
                await this.#onGroupMessage(event);
                return;
            case "direct_message":
                await this.#onDirectMessage(event);
                return;
            case "callback_query":
                await this.#onCallbackQuery(event);
                return;
        }
    }

    #writeJson(res: ServerResponse, status: number, payload: unknown): void {
        const body = `${JSON.stringify(payload)}\n`;
        res.writeHead(status, {
            "Cache-Control": "no-store",
            "Content-Length": String(Buffer.byteLength(body, "utf8")),
            "Content-Type": "application/json; charset=utf-8",
            "X-Content-Type-Options": "nosniff",
        });
        res.end(body);
    }

    #enqueue(key: string, stage: string, task: () => Promise<void>): void {
        const previous = this.#pendingByKey.get(key) ?? Promise.resolve();
        const run = previous
            .catch(() => undefined)
            .then(async () => {
                try {
                    await task();
                } catch (error) {
                    this.#onError?.(stage, error);
                }
            });
        const tracked = run.finally(() => {
            this.#inFlight.delete(tracked);
            if (this.#pendingByKey.get(key) === tracked) {
                this.#pendingByKey.delete(key);
            }
        });
        this.#inFlight.add(tracked);
        this.#pendingByKey.set(key, tracked);
    }

    async #admitEvent(event: TelegramInboundEvent): Promise<void> {
        switch (event.kind) {
            case "bot_group_left":
                await this.#onBotGroupLeft(event.chatId);
                return;
            case "group_migrated":
                await this.#onGroupMigrated(event.oldChatId, event.newChatId);
                return;
            case "topic_updated":
                await this.#onTopicUpdated(event);
                return;
            case "bot_group_joined":
                this.#enqueue(`chat:${event.group.chatId}`, "group-join", () =>
                    this.#onBotGroupJoined(event),
                );
                return;
            case "member_updated":
                this.#enqueue(`chat:${event.group.chatId}`, "member-update", () =>
                    this.#onMemberUpdated(event),
                );
                return;
            case "direct_message":
                this.#enqueue(`dm:${event.sender.tgid}`, "direct-message", () =>
                    this.#onDirectMessage(event),
                );
                return;
            case "callback_query":
                this.#enqueue(`cb:${event.from.tgid}`, "callback-query", () =>
                    this.#onCallbackQuery(event),
                );
                return;
            case "group_message": {
                const slash = parseSlashCommand(event.rawText, this.#botHandleLower);
                if (
                    slash !== null &&
                    (slash.command === "bind" ||
                        slash.command === "status" ||
                        slash.command === "help")
                ) {
                    this.#enqueue(`chat:${event.group.chatId}`, "group-command", () =>
                        this.#onGroupCommand(event, slash.command, slash.args),
                    );
                    return;
                }

                const sessionName = sessionNameForThread(event.threadId);
                const chatKey = `chat:${event.group.chatId}`;
                const sessionKey = `${chatKey}:${sessionName}`;
                if (this.#pendingByKey.has(chatKey) || this.#pendingByKey.has(sessionKey)) {
                    this.#enqueue(sessionKey, "group-message", () => this.#onGroupMessage(event));
                    return;
                }
                const spooled = await this.#hooverGroupMessage(event);
                if (spooled === null) {
                    return;
                }
                if (
                    (event.isMention || event.isReplyToBot || event.isCommand) &&
                    this.#canWakeGroup(spooled.workspace, event.sender)
                ) {
                    this.#enqueue(sessionKey, "group-wake", () =>
                        this.#dispatchGroupWake(spooled.workspace, event, spooled.hoovered),
                    );
                }
                return;
            }
        }
    }

    handleLoopState(event: AgentLoopStateEvent): void {
        const key = `${event.ownerTgid}:${event.workspaceId}:${event.sessionName}`;
        if (event.state === "terminated") {
            this.#stopTyping(key);
            return;
        }
        void this.#resolveDeliveryTarget(event.ownerTgid, event.workspaceId, event.sessionName)
            .then((target) => {
                if (target !== null) {
                    this.#startTyping(key, target.chatId, target.threadId);
                }
            })
            .catch(() => undefined);
    }

    async deliverProposal(proposal: AgentProposalRequest): Promise<void> {
        if (this.#telegram === null) {
            throw new Error("Telegram transport is not configured.");
        }
        const target = await this.#resolveDeliveryTarget(
            proposal.ownerTgid,
            proposal.workspaceId,
            proposal.sessionName,
        );
        if (target === null) {
            throw new Error(
                `No active Telegram target for ${proposal.workspaceId}#${proposal.sessionName}.`,
            );
        }

        const isGroupTarget = target.chatId !== proposal.ownerTgid;
        const workspace = isGroupTarget
            ? await this.#store.getWorkspaceByOwnerAndId(proposal.ownerTgid, proposal.workspaceId)
            : null;
        const webUrl =
            this.#backend.buildWebSessionUrl?.(proposal.workspaceId, proposal.sessionName) ?? null;
        const header = isGroupTarget
            ? `<b>Approval requested</b> (<i>${escapeTelegramHtml(workspace?.label ?? proposal.workspaceId)}</i> · <code>#${escapeTelegramHtml(proposal.sessionName)}</code>)`
            : "<b>Approval requested</b>";
        const lines = [header, `<code>${escapeTelegramHtml(proposal.title)}</code>`];
        if (proposal.description.length > 0 && proposal.description !== proposal.title) {
            lines.push(escapeTelegramHtml(proposal.description.slice(0, 400)));
        }
        const summaryHtml = lines.join("\n");
        const inlineKeyboard: TelegramInlineKeyboard =
            webUrl !== null
                ? [
                      [
                          { text: "✅ Approve", callbackData: `prop:a:${proposal.requestId}` },
                          { text: "❌ Reject", callbackData: `prop:r:${proposal.requestId}` },
                      ],
                      [{ text: "🌐 Review in Web", url: webUrl }],
                  ]
                : [
                      [
                          { text: "✅ Approve", callbackData: `prop:a:${proposal.requestId}` },
                          { text: "❌ Reject", callbackData: `prop:r:${proposal.requestId}` },
                      ],
                  ];

        // Approval cards and Approve/Reject buttons are sent exclusively to the owner's private DM.
        let dmMessageId: string | null;
        try {
            dmMessageId = await this.#telegram.sendMessage(proposal.ownerTgid, summaryHtml, {
                format: "html",
                inlineKeyboard,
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
                    ? `⏳ Owner approval required — open a private DM with @${this.#botHandle} (/start) to receive Telegram approval cards, or review in Web.`
                    : `⏳ Owner approval required — open a private DM with @${this.#botHandle} (/start) to receive Telegram approval cards.`;
            const fallbackId = await this.#telegram
                .sendMessage(target.chatId, fallbackText, {
                    ...(webUrl !== null
                        ? { inlineKeyboard: [[{ text: "🌐 Review in Web", url: webUrl }]] }
                        : {}),
                    ...(target.threadId !== null ? { threadId: target.threadId } : {}),
                    ...(proposal.replyToMessageId !== undefined
                        ? { replyToMessageId: proposal.replyToMessageId }
                        : {}),
                })
                .catch(() => null);
            if (fallbackId !== null) {
                const onFallbackAbort = (): void => {
                    void this.#telegram
                        ?.editMessageText?.(
                            target.chatId,
                            fallbackId,
                            "<i>Approval resolved elsewhere or expired.</i>",
                            { format: "html", inlineKeyboard: [] },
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
        if (dmMessageId === null) {
            throw new Error("Telegram did not return a message_id for proposal card.");
        }

        let groupNotice: PendingProposalRecord["groupNotice"];
        if (isGroupTarget) {
            const noticeId = await this.#telegram
                .sendMessage(target.chatId, "⏳ Waiting for owner approval in private DM…", {
                    ...(target.threadId !== null ? { threadId: target.threadId } : {}),
                    ...(proposal.replyToMessageId !== undefined
                        ? { replyToMessageId: proposal.replyToMessageId }
                        : {}),
                })
                .catch(() => null);
            if (noticeId !== null) {
                groupNotice = { chatId: target.chatId, messageId: noticeId };
            }
        }

        const record: PendingProposalRecord = {
            ownerTgid: proposal.ownerTgid,
            chatId: proposal.ownerTgid,
            messageId: dmMessageId,
            summaryHtml,
            ...(groupNotice !== undefined ? { groupNotice } : {}),
            proposal,
            settled: false,
        };
        this.#pendingProposals.set(proposal.requestId, record);

        const onAbort = (): void => {
            if (record.settled) return;
            record.settled = true;
            this.#pendingProposals.delete(proposal.requestId);
            void this.#telegram
                ?.editMessageText?.(
                    record.chatId,
                    record.messageId,
                    `${record.summaryHtml}\n\n<i>Resolved elsewhere or expired.</i>`,
                    { format: "html", inlineKeyboard: [] },
                )
                .catch(() => undefined);
            if (record.groupNotice !== undefined) {
                void this.#telegram
                    ?.editMessageText?.(
                        record.groupNotice.chatId,
                        record.groupNotice.messageId,
                        "<i>Approval resolved elsewhere or expired.</i>",
                        { format: "html", inlineKeyboard: [] },
                    )
                    .catch(() => undefined);
            }
        };
        if (proposal.signal.aborted) {
            onAbort();
        } else {
            proposal.signal.addEventListener("abort", onAbort, { once: true });
        }
    }

    async deliverElicitation(elicitation: AgentElicitationRequest): Promise<void> {
        if (this.#telegram === null) {
            throw new Error("Telegram transport is not configured.");
        }

        const workspace = await this.#store.getWorkspaceByOwnerAndId(
            elicitation.ownerTgid,
            elicitation.workspaceId,
        );
        const isGroupSession =
            workspace !== null &&
            workspace.kind === "group" &&
            isGroupSessionName(elicitation.sessionName);
        const contextLabel = `<code>${escapeTelegramHtml(elicitation.workspaceId)}#${escapeTelegramHtml(elicitation.sessionName)}</code>`;

        const webUrl =
            this.#backend.buildWebSessionUrl?.(elicitation.workspaceId, elicitation.sessionName) ??
            null;
        let summaryHtml: string;
        let inlineKeyboard: TelegramInlineKeyboard;

        if (elicitation.kind === "url") {
            summaryHtml = [
                `<b>Action required</b> — ${contextLabel}`,
                escapeTelegramHtml(elicitation.message.slice(0, 600)),
            ].join("\n");
            inlineKeyboard = [
                [{ text: "🔗 Open link", url: elicitation.url }],
                [{ text: "❌ Dismiss", callbackData: `elic:x:${elicitation.requestId}` }],
            ];
        } else if (elicitation.choices !== undefined && elicitation.choices.length > 0) {
            const lines = [
                `<b>Question</b> — ${contextLabel}`,
                escapeTelegramHtml(elicitation.message.slice(0, 600)),
            ];
            const described = elicitation.choices.filter((c) => c.description !== undefined);
            if (described.length > 0) {
                lines.push(
                    "",
                    ...described.map(
                        (c) =>
                            `• <b>${escapeTelegramHtml(c.title)}</b> — ${escapeTelegramHtml(c.description!)}`,
                    ),
                );
            }
            summaryHtml = lines.join("\n");
            const perRow = elicitation.choices.some((c) => c.title.length > 22) ? 1 : 2;
            const rows: Array<
                Array<{ readonly text: string; readonly callbackData: string } | { readonly text: string; readonly url: string }>
            > = [];
            for (let i = 0; i < elicitation.choices.length; i += perRow) {
                rows.push(
                    elicitation.choices.slice(i, i + perRow).map((choice, offset) => ({
                        text: choice.title.slice(0, 48),
                        callbackData: `elic:c:${elicitation.requestId}:${i + offset}`,
                    })),
                );
            }
            rows.push([{ text: "❌ Cancel", callbackData: `elic:x:${elicitation.requestId}` }]);
            if (webUrl !== null) {
                rows.push([{ text: "🌐 Answer in Web", url: webUrl }]);
            }
            inlineKeyboard = rows;
        } else {
            summaryHtml = [
                `<b>Question</b> — ${contextLabel}`,
                escapeTelegramHtml(elicitation.message.slice(0, 600)),
                "",
                "<i>Reply below to answer, or tap Cancel (/cancel).</i>",
            ].join("\n");
            inlineKeyboard =
                webUrl !== null
                    ? [
                          [{ text: "❌ Cancel", callbackData: `elic:x:${elicitation.requestId}` }],
                          [{ text: "🌐 Answer in Web", url: webUrl }],
                      ]
                    : [[{ text: "❌ Cancel", callbackData: `elic:x:${elicitation.requestId}` }]];
        }

        const dmMessageId = await this.#telegram.sendMessage(elicitation.ownerTgid, summaryHtml, {
            format: "html",
            inlineKeyboard,
            ...(!isGroupSession &&
            elicitation.kind === "form" &&
            elicitation.replyToMessageId !== undefined
                ? { replyToMessageId: elicitation.replyToMessageId }
                : {}),
        });
        if (dmMessageId === null) {
            throw new Error("Telegram did not return a message_id for elicitation card.");
        }

        const record: PendingElicitationRecord = {
            ownerTgid: elicitation.ownerTgid,
            chatId: elicitation.ownerTgid,
            messageId: dmMessageId,
            summaryHtml,
            elicitation,
            settled: false,
        };
        this.#pendingElicitations.set(elicitation.requestId, record);
        if (
            elicitation.kind === "form" &&
            (elicitation.choices === undefined || elicitation.choices.length === 0)
        ) {
            this.#activeTextElicitationByOwner.set(elicitation.ownerTgid, record);
        }

        const onAbort = (): void => {
            if (record.settled) return;
            record.settled = true;
            this.#pendingElicitations.delete(elicitation.requestId);
            if (this.#activeTextElicitationByOwner.get(record.ownerTgid) === record) {
                this.#activeTextElicitationByOwner.delete(record.ownerTgid);
            }
            const statusHtml =
                elicitation.kind === "url"
                    ? "<i>Completed or dismissed.</i>"
                    : "<i>Resolved elsewhere or expired.</i>";
            void this.#telegram
                ?.editMessageText?.(
                    record.chatId,
                    record.messageId,
                    `${record.summaryHtml}\n\n${statusHtml}`,
                    { format: "html", inlineKeyboard: [] },
                )
                .catch(() => undefined);
        };
        if (elicitation.signal.aborted) {
            onAbort();
        } else {
            elicitation.signal.addEventListener("abort", onAbort, { once: true });
        }
    }

    async deliverAcpReply(reply: AgentReplyEvent): Promise<void> {
        if (reply.op === "done" || reply.op === "fail") {
            this.#stopTyping(`${reply.ownerTgid}:${reply.workspaceId}:${reply.sessionName}`);
        }
        if (this.#telegram === null) return;

        const workspace = await this.#store.getWorkspaceByOwnerAndId(
            reply.ownerTgid,
            reply.workspaceId,
        );

        if (
            workspace !== null &&
            workspace.kind === "group" &&
            isGroupSessionName(reply.sessionName)
        ) {
            if (!workspace.active || workspace.chatId === null) {
                return;
            }
            const threadId = threadIdFromSessionName(reply.sessionName);
            const sendOptions: TelegramSendOptions = {
                format: "markdown",
                ...(threadId !== null ? { threadId } : {}),
                ...(reply.replyToMessageId !== undefined
                    ? { replyToMessageId: reply.replyToMessageId }
                    : {}),
            };
            const sentMessageId = await this.#telegram.sendMessage(
                workspace.chatId,
                reply.text,
                sendOptions,
            );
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

        const pref = await this.#store.getDmPreference(reply.ownerTgid);
        const matchesDm =
            reply.sessionName === DM_SESSION_NAME ||
            (pref !== null &&
                pref.activeWorkspaceId === reply.workspaceId &&
                pref.activeSessionName === reply.sessionName);
        if (matchesDm) {
            const sendOptions: TelegramSendOptions = {
                format: "markdown",
                ...(reply.replyToMessageId !== undefined
                    ? { replyToMessageId: reply.replyToMessageId }
                    : {}),
            };
            await this.#telegram.sendMessage(reply.ownerTgid, reply.text, sendOptions);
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
        await this.#transcripts.recordOutbound(
            workspace.id,
            {
                messageId,
                replyToMessageId,
                dateSec,
                sender: {
                    tgid: "0",
                    username: this.#botHandle,
                    displayName: `@${this.#botHandle}`,
                    isBot: true,
                },
                text: trimmed,
            },
            resolvedSession,
        );
        await this.#store.touchWorkspaceHoovered(workspace.id, Date.now());

        try {
            const service = await this.#backend.ensureService(
                workspace.ownerTgid,
                workspace.workspaceId,
            );
            await this.#flushWorkspaceTranscript(workspace, service, resolvedSession);
        } catch (error) {
            this.#onError?.("transcript-flush", error);
        }
    }

    async #onBotGroupJoined(
        event: Extract<TelegramInboundEvent, { readonly kind: "bot_group_joined" }>,
    ): Promise<void> {
        if (this.#telegram === null) return;

        const existingChatRow = await this.#store.getWorkspaceByChatId(event.group.chatId);
        const isInPlaceBotRoleChange =
            (event.previousBotRole === "member" || event.previousBotRole === "admin") &&
            existingChatRow !== null &&
            existingChatRow.active;
        if (isInPlaceBotRoleChange) {
            if (this.#isDisallowedPublicGroup(event.group)) {
                await this.#pauseGroupForPublicVisibility(event.group);
                return;
            }
            if (
                !this.#canReadAllGroupMessages &&
                event.botRole !== undefined &&
                event.botRole !== event.previousBotRole
            ) {
                const notice =
                    event.botRole === "admin"
                        ? `@${this.#botHandle} now has full group message visibility (admin role) — room messages are remembered in the transcript and @${this.#botHandle} mentions work.`
                        : `@${this.#botHandle} is now a regular member with Telegram Privacy Mode enabled — I can only see /commands and direct replies to my messages (not untagged messages or plain @${this.#botHandle} mentions).`;
                await this.#telegram.sendMessage(event.group.chatId, notice);
            }
            return;
        }

        if (event.actor === null) return;

        const ownerTgid = await this.#backend.authorizeOwner(event.actor);
        if (ownerTgid === null) {
            if (this.#backend.announceRefusal !== false) {
                await this.#telegram.sendMessage(
                    event.group.chatId,
                    `@${this.#botHandle} is a private instance and only its configured owner can link groups.`,
                );
            }
            return;
        }

        const role = await this.#telegram.getChatMember(event.group.chatId, event.actor.tgid);
        if (role !== "admin") {
            await this.#telegram.sendMessage(
                event.group.chatId,
                `Only a group administrator can link @${this.#botHandle} to a Plurnk workspace.`,
            );
            return;
        }

        const publicUsername = this.#publicGroupUsername(event.group);
        if (!this.#allowPublicGroups && publicUsername !== null) {
            await this.#telegram.sendMessage(
                event.group.chatId,
                this.#publicGroupRefusalMessage(publicUsername),
            );
            return;
        }

        let workspaceId: string;
        if (existingChatRow !== null && existingChatRow.ownerTgid === ownerTgid) {
            workspaceId = existingChatRow.workspaceId;
        } else {
            if (existingChatRow !== null) {
                await this.#store.detachChatIdFromWorkspace(event.group.chatId);
            }
            const existingIds = new Set<string>();
            for (const ws of await this.#store.listWorkspacesByOwner(ownerTgid)) {
                existingIds.add(ws.workspaceId);
            }
            for (const ws of await this.#discoverRemoteWorkspaces(ownerTgid)) {
                existingIds.add(ws.name);
            }
            workspaceId = deriveGroupWorkspaceId(
                this.#botHandle,
                event.group.title,
                event.group.chatId,
                existingIds,
            );
        }

        await this.#store.upsertWorkspace({
            ownerTgid,
            workspaceId,
            label: event.group.title,
            kind: "group",
            chatId: event.group.chatId,
            active: true,
        });
        this.#markOwnerAdminVerified(event.group.chatId, ownerTgid);

        const webNote = this.#backend.webHomeUrl
            ? ` Configure in the web UI at ${this.#backend.webHomeUrl}.`
            : "";
        const bindHint =
            this.#backend.discoverRemoteWorkspaces === true
                ? " Tip: run /bind to link this group to an existing Plurnk workspace instead."
                : "";
        const hasFullVisibility = this.#canReadAllGroupMessages || event.botRole === "admin";
        const wakeClause =
            this.#groupWake === "owners"
                ? `wake only when the workspace owner mentions (@${this.#botHandle}) or replies to me`
                : `wake when mentioned (@${this.#botHandle}) or replied to`;
        const visibilityNote = hasFullVisibility
            ? `I remember group messages in the room's session transcript and ${wakeClause}.`
            : `Telegram Privacy Mode is enabled and I am a regular member, so I can only see /commands and direct replies to my messages (not untagged room messages or plain @${this.#botHandle} mentions). Promote me to admin (no moderation permissions needed) or disable Privacy Mode in @BotFather for full room memory and @mentions.`;
        await this.#telegram.sendMessage(
            event.group.chatId,
            `@${this.#botHandle} is linked to Plurnk workspace "${workspaceId}". ` +
                `${visibilityNote}${bindHint}${webNote}`,
        );
    }

    async #onBotGroupLeft(chatId: string): Promise<void> {
        await this.#store.deactivateWorkspaceByChatId(chatId);
        this.#clearOwnerAdminCacheForChat(chatId);
    }

    async #pauseGroupForOwnerDemotion(chatId: string): Promise<void> {
        await this.#store.deactivateWorkspaceByChatId(chatId);
        this.#clearOwnerAdminCacheForChat(chatId);

        if (this.#telegram !== null) {
            await this.#telegram.sendMessage(
                chatId,
                `The deploying admin is no longer an administrator here, so @${this.#botHandle} ` +
                    "has paused live delivery for this group (the previous workspace remains safely preserved). " +
                    `Another group admin may remove and re-add @${this.#botHandle} to link a fresh workspace.`,
            );
        }
    }

    async #onMemberUpdated(
        event: Extract<TelegramInboundEvent, { readonly kind: "member_updated" }>,
    ): Promise<void> {
        const workspace = await this.#store.getWorkspaceByChatId(event.group.chatId);
        if (workspace === null) return;
        if (!workspace.active || workspace.ownerTgid !== event.member.tgid) {
            return;
        }
        if (event.role === "admin") {
            this.#markOwnerAdminVerified(event.group.chatId, workspace.ownerTgid);
            return;
        }

        await this.#pauseGroupForOwnerDemotion(event.group.chatId);
    }

    async #onGroupMigrated(oldChatId: string, newChatId: string): Promise<void> {
        await this.#store.migrateWorkspaceChatId(oldChatId, newChatId);
        this.#clearOwnerAdminCacheForChat(oldChatId);
    }

    async #onTopicUpdated(
        event: Extract<TelegramInboundEvent, { readonly kind: "topic_updated" }>,
    ): Promise<void> {
        const workspace = await this.#store.getWorkspaceByChatId(event.group.chatId);
        if (workspace === null) return;
        if (event.title !== undefined) {
            await this.#store.upsertTopic(workspace.id, event.threadId, event.title, event.closed);
        } else if (event.closed !== undefined) {
            await this.#store.updateTopicClosed(workspace.id, event.threadId, event.closed);
        }
    }

    async #onGroupCommand(
        event: Extract<TelegramInboundEvent, { readonly kind: "group_message" }>,
        command: string,
        args: string,
    ): Promise<void> {
        if (this.#telegram === null) return;
        const threadSendOpt = event.threadId !== null ? { threadId: event.threadId } : {};

        if (command === "help") {
            const ws = await this.#store.getWorkspaceByChatId(event.group.chatId);
            const sessionName = sessionNameForThread(event.threadId);
            const boundSummary = ws
                ? `Linked workspace: ${ws.workspaceId} (${ws.active ? "active" : "paused"}) → session #${sessionName}`
                : "This group is not linked to a Plurnk workspace yet.";
            const bindLine =
                this.#backend.discoverRemoteWorkspaces === true
                    ? "/bind [workspaceId] — bind this group to an existing Plurnk workspace\n"
                    : "";
            const wakeHelpLine =
                this.#groupWake === "owners"
                    ? `Workspace owner: mention @${this.#botHandle} or reply to one of my messages to prompt Plurnk.`
                    : `Mention @${this.#botHandle} or reply to one of my messages to prompt Plurnk.`;
            await this.#telegram.sendMessage(
                event.group.chatId,
                `${boundSummary}\n\n` +
                    "Group commands:\n" +
                    bindLine +
                    "/status — show current workspace and topic session\n" +
                    "/help — show this message\n\n" +
                    wakeHelpLine,
                { replyToMessageId: event.messageId, ...threadSendOpt },
            );
            return;
        }

        if (command === "status") {
            const ws = await this.#store.getWorkspaceByChatId(event.group.chatId);
            const sessionName = sessionNameForThread(event.threadId);
            if (ws === null) {
                await this.#telegram.sendMessage(
                    event.group.chatId,
                    "This group is not linked to a Plurnk workspace yet." +
                        (this.#backend.discoverRemoteWorkspaces === true
                            ? " An authorized group admin can run /bind to attach one."
                            : ""),
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
            const webUrl = this.#backend.buildWebSessionUrl?.(ws.workspaceId, sessionName) ?? null;
            await this.#telegram.sendMessage(
                event.group.chatId,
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
                await this.#telegram.sendMessage(
                    event.group.chatId,
                    "Group workspace rebinding via /bind is not enabled on this deployment.",
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }

            const ownerTgid = await this.#backend.authorizeOwner(event.sender);
            if (ownerTgid === null) {
                await this.#telegram.sendMessage(
                    event.group.chatId,
                    `Only the configured owner of @${this.#botHandle} can bind a group workspace.`,
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
            const role = await this.#telegram.getChatMember(event.group.chatId, event.sender.tgid);
            if (role !== "admin") {
                await this.#telegram.sendMessage(
                    event.group.chatId,
                    "Only a group administrator can bind this group to a Plurnk workspace.",
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
            const publicUsername = this.#publicGroupUsername(event.group);
            if (!this.#allowPublicGroups && publicUsername !== null) {
                await this.#telegram.sendMessage(
                    event.group.chatId,
                    this.#publicGroupRefusalMessage(publicUsername),
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }

            if (args.length > 0) {
                const targetId = args.split(/\s+/u)[0] ?? "";
                const errorMessage = await this.#bindGroupToWorkspace(
                    ownerTgid,
                    event.group.chatId,
                    event.group.title,
                    targetId,
                );
                if (errorMessage !== null) {
                    await this.#telegram.sendMessage(event.group.chatId, errorMessage, {
                        replyToMessageId: event.messageId,
                        ...threadSendOpt,
                    });
                    return;
                }
                await this.#telegram.sendMessage(
                    event.group.chatId,
                    `Bound this group to Plurnk workspace "${targetId}" (session #${GROUP_SESSION_NAME}; forum topics map to #topic-<id>).`,
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }

            const remoteWorkspaces = await this.#discoverRemoteWorkspaces(ownerTgid);
            const current = await this.#store.getWorkspaceByChatId(event.group.chatId);
            if (remoteWorkspaces.length === 0) {
                await this.#telegram.sendMessage(
                    event.group.chatId,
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
                            callbackData: this.#encodeCallbackData("bind", ws.name),
                        };
                    }),
                );
            }
            await this.#telegram.sendMessage(
                event.group.chatId,
                "Choose a Plurnk workspace to bind to this group (or run /bind <workspaceId>):",
                {
                    replyToMessageId: event.messageId,
                    inlineKeyboard: rows,
                    ...threadSendOpt,
                },
            );
        }
    }

    async #bindGroupToWorkspace(
        ownerTgid: string,
        chatId: string,
        groupTitle: string,
        workspaceId: string,
    ): Promise<string | null> {
        const validationError = this.#validateWorkspaceId(workspaceId);
        if (validationError !== null) {
            return validationError;
        }
        const existingTarget = await this.#store.getWorkspaceByOwnerAndId(ownerTgid, workspaceId);
        if (
            existingTarget !== null &&
            existingTarget.chatId !== null &&
            existingTarget.chatId !== chatId &&
            existingTarget.active
        ) {
            return `Workspace "${workspaceId}" is already bound to another active Telegram group.`;
        }

        const currentChat = await this.#store.getWorkspaceByChatId(chatId);
        if (currentChat !== null && currentChat.workspaceId !== workspaceId) {
            await this.#store.detachChatIdFromWorkspace(chatId);
        }

        await this.#store.upsertWorkspace({
            ownerTgid,
            workspaceId,
            label: groupTitle,
            kind: "group",
            chatId,
            active: true,
        });
        this.#markOwnerAdminVerified(chatId, ownerTgid);
        return null;
    }

    async #indexMessageMedia(
        workspaceBindingId: number,
        sessionName: string,
        messageId: string,
        items: readonly TelegramMediaItem[] | undefined,
    ): Promise<readonly TranscriptMediaEntry[]> {
        if (items === undefined || items.length === 0) {
            return [];
        }
        const entries: TranscriptMediaEntry[] = [];
        for (const item of items) {
            let indexed = false;
            if (this.#store.upsertTelegramMedia !== undefined) {
                await this.#store.upsertTelegramMedia({
                    workspaceBindingId,
                    messageId,
                    sessionName,
                    fileId: item.fileId,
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
                this.#store.getTelegramMedia !== undefined &&
                isSupportedMediaMimeType(item.mimeType) &&
                withinLimit
                    ? buildPlurnkMcpResourceUri(
                          this.#mcpAlias,
                          buildTelegramMediaResourceUri(messageId, item.fileName),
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
        if (this.#store.trimTelegramMedia !== undefined) {
            await this.#store.trimTelegramMedia(
                workspaceBindingId,
                MAX_MEDIA_RECORDS_PER_WORKSPACE,
            );
        }
        return entries;
    }

    async #preparePromptAttachments(
        candidates: readonly {
            readonly messageId: string;
            readonly item: TelegramMediaItem;
            readonly fromReply: boolean;
        }[],
    ): Promise<{
        readonly attachments: readonly PromptAttachment[];
        readonly notes: readonly string[];
    }> {
        if (candidates.length === 0) {
            return { attachments: [], notes: [] };
        }
        const attachments: PromptAttachment[] = [];
        const notes: string[] = [];
        const seenFileIds = new Set<string>();

        for (const { messageId, item, fromReply } of candidates) {
            if (seenFileIds.has(item.fileId)) continue;
            seenFileIds.add(item.fileId);

            const originPrefix = fromReply
                ? `Attached ${item.kind} from replied-to message #${messageId}`
                : `Attached ${item.kind}`;

            if (!isSupportedMediaMimeType(item.mimeType)) {
                notes.push(`[${originPrefix}: ${item.fileName} (${item.mimeType}) — unsupported binary format]`);
                continue;
            }
            if (item.sizeBytes !== undefined && item.sizeBytes > this.#maxMediaBytes) {
                const sizeKb = Math.max(1, Math.round(item.sizeBytes / 1024));
                const limitKb = Math.max(1, Math.round(this.#maxMediaBytes / 1024));
                notes.push(
                    `[${originPrefix}: ${item.fileName} (${item.mimeType}, ${sizeKb}KB) — exceeds ${limitKb}KB attachment limit]`,
                );
                continue;
            }
            if (this.#telegram === null || this.#telegram.downloadFile === undefined) {
                notes.push(
                    `[${originPrefix}: ${item.fileName} (${item.mimeType}) — file download unavailable]`,
                );
                continue;
            }
            try {
                const downloaded = await this.#telegram.downloadFile(item.fileId, {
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
                    uri: buildTelegramMediaResourceUri(messageId, item.fileName),
                });
                if (fromReply) {
                    const durationPart =
                        item.durationSec !== undefined ? `, ${item.durationSec}s` : "";
                    notes.push(
                        `[${originPrefix}: ${item.fileName} (${item.mimeType}${durationPart})]`,
                    );
                }
            } catch (error) {
                this.#onError?.("media-download", error);
                notes.push(
                    `[${originPrefix}: ${item.fileName} (${item.mimeType}) could not be downloaded from Telegram]`,
                );
            }
        }
        return { attachments, notes };
    }

    async #hooverGroupMessage(
        event: Extract<TelegramInboundEvent, { readonly kind: "group_message" }>,
    ): Promise<{ readonly workspace: BoundWorkspace; readonly hoovered: HooverReceipt } | null> {
        const workspace = await this.#store.getWorkspaceByChatId(event.group.chatId);
        if (workspace === null || !workspace.active) return null;
        if (this.#isDisallowedPublicGroup(event.group)) {
            await this.#pauseGroupForPublicVisibility(event.group);
            return null;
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

        const hoovered = await this.#transcripts.hoover(
            workspace.id,
            {
                messageId: event.messageId,
                replyToMessageId: event.replyToMessageId,
                dateSec: event.dateSec,
                sender: event.sender,
                text: event.rawText,
                ...(transcriptMedia.length > 0 ? { media: transcriptMedia } : {}),
            },
            sessionName,
        );
        await this.#store.touchWorkspaceHoovered(workspace.id, Date.now());
        return { workspace, hoovered };
    }

    async #onGroupMessage(
        event: Extract<TelegramInboundEvent, { readonly kind: "group_message" }>,
    ): Promise<void> {
        const slash = parseSlashCommand(event.rawText, this.#botHandleLower);
        if (
            slash !== null &&
            (slash.command === "bind" || slash.command === "status" || slash.command === "help")
        ) {
            await this.#onGroupCommand(event, slash.command, slash.args);
            return;
        }

        const spooled = await this.#hooverGroupMessage(event);
        if (spooled === null) return;

        // Ordinary untagged chatter is spooled with zero daemon wakes or LLM inference.
        if (!event.isMention && !event.isReplyToBot && !event.isCommand) {
            return;
        }
        if (!this.#canWakeGroup(spooled.workspace, event.sender)) {
            return;
        }
        await this.#dispatchGroupWake(spooled.workspace, event, spooled.hoovered);
    }

    async #dispatchGroupWake(
        initialWorkspace: BoundWorkspace,
        event: Extract<TelegramInboundEvent, { readonly kind: "group_message" }>,
        hoovered: HooverReceipt,
    ): Promise<void> {
        const latest = await this.#store.getWorkspaceByOwnerAndId(
            initialWorkspace.ownerTgid,
            initialWorkspace.workspaceId,
        );
        const workspace = latest ?? initialWorkspace;
        if (!workspace.active) {
            return;
        }
        if (!this.#canWakeGroup(workspace, event.sender)) {
            return;
        }

        if (!(await this.#verifyOwnerStillAdmin(event.group.chatId, workspace.ownerTgid))) {
            return;
        }

        const sessionName = sessionNameForThread(event.threadId);
        const threadSendOpt = event.threadId !== null ? { threadId: event.threadId } : {};

        if (this.#backend.checkQuota !== undefined) {
            const quota = await this.#backend.checkQuota(workspace.ownerTgid);
            if (quota.overQuota) {
                await this.#telegram?.sendMessage(
                    event.group.chatId,
                    quota.message ??
                        "Storage quota reached. Free space before sending new prompts.",
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                );
                return;
            }
        }

        const typingKey = `${workspace.ownerTgid}:${workspace.workspaceId}:${sessionName}`;
        this.#startTyping(typingKey, event.group.chatId, event.threadId);
        void this.#telegram
            ?.setMessageReaction(event.group.chatId, event.messageId, "👀")
            .catch(() => undefined);

        let service;
        try {
            service = await this.#backend.ensureService(workspace.ownerTgid, workspace.workspaceId);
        } catch (error) {
            this.#stopTyping(typingKey);
            this.#onError?.("group-service", error);
            await this.#telegram
                ?.sendMessage(
                    event.group.chatId,
                    this.#formatUserFailure(
                        error,
                        "Could not reach Plurnk right now. Try again shortly.",
                    ),
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                )
                .catch(() => undefined);
            return;
        }

        let flushSummary: TranscriptFlushSummary = { flushedCount: 0, days: [] };
        try {
            flushSummary = await this.#flushWorkspaceTranscript(workspace, service, sessionName);
        } catch (error) {
            this.#onError?.("transcript-flush", error);
        }

        let topicTitle = event.topicTitle;
        if (event.threadId !== null && topicTitle === null) {
            const topicRow = await this.#store.getTopic(workspace.id, event.threadId);
            topicTitle = topicRow?.title ?? null;
        }

        const mediaCandidates: Array<{
            readonly messageId: string;
            readonly item: TelegramMediaItem;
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
        const { attachments, notes } = await this.#preparePromptAttachments(mediaCandidates);

        const promptParts: string[] = [];
        if (topicTitle !== null) {
            promptParts.push(`Topic: ${topicTitle}`);
        }
        if (event.replyToMessageId !== null) {
            promptParts.push(
                formatReplyProvenance(event.replyToMessageId, event.replyToSender ?? null),
            );
        }
        const untaggedCount = Math.max(0, flushSummary.flushedCount - 1);
        if (untaggedCount > 0 && flushSummary.days.length > 1) {
            const noun = untaggedCount === 1 ? "message" : "messages";
            const spans = flushSummary.days.map((d) => `${d.entryUri} (+${d.count})`).join(", ");
            promptParts.push(
                `Transcript: ${hoovered.entryUri} (${untaggedCount} new ${noun} since last turn across ${spans})`,
            );
        } else if (untaggedCount > 0) {
            const noun = untaggedCount === 1 ? "message" : "messages";
            promptParts.push(
                `Transcript: ${hoovered.entryUri} (${untaggedCount} new ${noun} since last turn; read tail with range "-${flushSummary.flushedCount},-1")`,
            );
        } else {
            promptParts.push(`Transcript: ${hoovered.entryUri}`);
        }
        if (notes.length > 0) {
            promptParts.push("", ...notes);
        }
        const userBody = event.promptText.length > 0 ? event.promptText : event.rawText;
        if (userBody.length > 0) {
            promptParts.push("", userBody);
        } else if (attachments.length > 0 && notes.length === 0) {
            promptParts.push("", `User attached ${attachments.map((a) => a.name).join(", ")}.`);
        }

        const proposalPolicy = this.#resolveProposalPolicy(workspace);
        try {
            await this.#acpBridge.promptSession({
                ownerTgid: workspace.ownerTgid,
                origin: service.origin,
                ...(service.getAuthToken !== undefined ? { getAuthToken: service.getAuthToken } : {}),
                ...(service.workspacePath !== undefined
                    ? { workspacePath: service.workspacePath }
                    : {}),
                workspaceId: workspace.workspaceId,
                sessionName,
                actor: formatTelegramActor(event.sender),
                text: promptParts.join("\n"),
                ...(attachments.length > 0 ? { attachments } : {}),
                ...(proposalPolicy !== undefined ? { proposalPolicy } : {}),
                interactive: false,
                messageId: `tg-${event.group.chatId}-${event.messageId}`,
                replyToMessageId: event.messageId,
            });
        } catch (error) {
            this.#stopTyping(typingKey);
            this.#onError?.("group-prompt", error);
            await this.#telegram
                ?.sendMessage(
                    event.group.chatId,
                    this.#formatUserFailure(
                        error,
                        "Could not dispatch your message to Plurnk right now. Try again shortly.",
                    ),
                    { replyToMessageId: event.messageId, ...threadSendOpt },
                )
                .catch(() => undefined);
        }
    }

    async #onCallbackQuery(
        event: Extract<TelegramInboundEvent, { readonly kind: "callback_query" }>,
    ): Promise<void> {
        if (this.#telegram === null) return;

        if (event.data.startsWith("prop:")) {
            const parts = event.data.split(":");
            const action = parts[1];
            const requestId = parts[2];
            if ((action !== "a" && action !== "r") || !requestId) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Invalid proposal action.",
                });
                return;
            }
            const record = this.#pendingProposals.get(requestId);
            if (record === undefined || record.settled) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "This proposal is no longer pending.",
                });
                return;
            }
            if (event.from.tgid !== record.ownerTgid || event.chatId !== record.ownerTgid) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Only the workspace owner can approve or reject proposals from private DM.",
                    showAlert: true,
                });
                return;
            }
            record.settled = true;
            this.#pendingProposals.delete(requestId);
            const decision = action === "a" ? "allow" : "reject";
            const resolved = record.proposal.resolve(decision);
            if (!resolved) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "This proposal was already settled.",
                });
                return;
            }
            await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                text: decision === "allow" ? "Approved." : "Rejected.",
            });
            const statusLine =
                decision === "allow" ? "✅ <b>Approved</b>" : "❌ <b>Rejected</b>";
            await this.#telegram
                .editMessageText?.(
                    record.chatId,
                    record.messageId,
                    `${record.summaryHtml}\n\n${statusLine}`,
                    { format: "html", inlineKeyboard: [] },
                )
                .catch(() => undefined);
            if (record.groupNotice !== undefined) {
                const groupStatus =
                    decision === "allow" ? "✅ Approved by owner." : "❌ Rejected by owner.";
                await this.#telegram
                    .editMessageText?.(
                        record.groupNotice.chatId,
                        record.groupNotice.messageId,
                        groupStatus,
                        { inlineKeyboard: [] },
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
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Invalid question action.",
                });
                return;
            }
            const record = this.#pendingElicitations.get(requestId);
            if (record === undefined || record.settled) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "This question is no longer pending.",
                });
                return;
            }
            if (event.from.tgid !== record.ownerTgid || event.chatId !== record.ownerTgid) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Only the workspace owner can answer from private DM.",
                    showAlert: true,
                });
                return;
            }
            if (action === "x") {
                record.settled = true;
                this.#pendingElicitations.delete(requestId);
                if (this.#activeTextElicitationByOwner.get(record.ownerTgid) === record) {
                    this.#activeTextElicitationByOwner.delete(record.ownerTgid);
                }
                const cancelled = record.elicitation.cancel();
                if (!cancelled) {
                    await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                        text: "This question was already settled.",
                    });
                    return;
                }
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Cancelled.",
                });
                await this.#telegram
                    .editMessageText?.(
                        record.chatId,
                        record.messageId,
                        `${record.summaryHtml}\n\n❌ <b>Cancelled</b>`,
                        { format: "html", inlineKeyboard: [] },
                    )
                    .catch(() => undefined);
                return;
            }

            if (record.elicitation.kind !== "form" || record.elicitation.choices === undefined) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Invalid choice selection.",
                });
                return;
            }
            const idx = Number(parts[3]);
            const choice =
                Number.isSafeInteger(idx) && idx >= 0 ? record.elicitation.choices[idx] : undefined;
            if (choice === undefined) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Invalid choice selection.",
                });
                return;
            }
            record.settled = true;
            this.#pendingElicitations.delete(requestId);
            if (this.#activeTextElicitationByOwner.get(record.ownerTgid) === record) {
                this.#activeTextElicitationByOwner.delete(record.ownerTgid);
            }
            const value =
                record.elicitation.valueType === "boolean" ? choice.value === "true" : choice.value;
            const accepted = record.elicitation.accept({ [record.elicitation.fieldName]: value });
            if (!accepted) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "This question was already settled.",
                });
                return;
            }
            await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                text: `Selected: ${choice.title.slice(0, 80)}`,
            });
            await this.#telegram
                .editMessageText?.(
                    record.chatId,
                    record.messageId,
                    `${record.summaryHtml}\n\n✅ <b>Answered:</b> <code>${escapeTelegramHtml(choice.title)}</code>`,
                    { format: "html", inlineKeyboard: [] },
                )
                .catch(() => undefined);
            return;
        }

        if (event.data.startsWith("bind:") || event.data.startsWith("bind~")) {
            if (event.chatId === null || event.chatId === event.from.tgid) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Group binding is only available in group chats.",
                    showAlert: true,
                });
                return;
            }
            const publicUsername = this.#publicGroupUsername({ username: event.chatUsername });
            if (!this.#allowPublicGroups && publicUsername !== null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: this.#publicGroupRefusalMessage(publicUsername).slice(0, 180),
                    showAlert: true,
                });
                return;
            }
            if (this.#backend.discoverRemoteWorkspaces !== true) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Workspace binding is not enabled on this deployment.",
                    showAlert: true,
                });
                return;
            }
            const ownerTgid = await this.#backend.authorizeOwner(event.from);
            if (ownerTgid === null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Only the bot owner can bind this group.",
                    showAlert: true,
                });
                return;
            }
            const role = await this.#telegram.getChatMember(event.chatId, event.from.tgid);
            if (role !== "admin") {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Only a group administrator can bind this group.",
                    showAlert: true,
                });
                return;
            }
            const targetId = this.#decodeCallbackData("bind", event.data);
            if (targetId === null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "This menu expired. Run /bind again.",
                    showAlert: true,
                });
                return;
            }
            const existing = await this.#store.getWorkspaceByChatId(event.chatId);
            const label = existing?.label ?? targetId;
            const errorMessage = await this.#bindGroupToWorkspace(
                ownerTgid,
                event.chatId,
                label,
                targetId,
            );
            if (errorMessage !== null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: errorMessage.slice(0, 180),
                    showAlert: true,
                });
                return;
            }
            await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                text: `Bound group to ${targetId}`,
            });
            if (event.messageId !== null) {
                await this.#telegram
                    .editMessageText?.(
                        event.chatId,
                        event.messageId,
                        `Bound this group to Plurnk workspace "${targetId}" (session #${GROUP_SESSION_NAME}; forum topics map to #topic-<id>).`,
                        { inlineKeyboard: [] },
                    )
                    .catch(() => undefined);
            }
            return;
        }

        if (event.data.startsWith("ws:") || event.data.startsWith("ws~")) {
            if (event.chatId === null || event.chatId !== event.from.tgid) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Workspace switching is only available in private DM.",
                    showAlert: true,
                });
                return;
            }
            const ownerTgid = await this.#backend.authorizeOwner(event.from);
            if (ownerTgid === null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "You are not authorized to use this bot.",
                    showAlert: true,
                });
                return;
            }
            const targetId = this.#decodeCallbackData("ws", event.data);
            if (targetId === null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "This menu expired. Run /workspaces again.",
                    showAlert: true,
                });
                return;
            }
            const target = await this.#selectDmWorkspace(ownerTgid, targetId);
            if (target === null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Workspace not found.",
                    showAlert: true,
                });
                return;
            }
            await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                text: `Switched DM to ${target.label}`,
            });
            if (event.messageId !== null) {
                const list = await this.#listOwnerWorkspaceChoices(ownerTgid);
                const activeSession = await this.#resolveActiveDmSession(ownerTgid);
                const rendered = this.#renderWorkspacesMenu(list, target.workspaceId, activeSession);
                await this.#telegram
                    .editMessageText?.(event.chatId, event.messageId, rendered.text, {
                        inlineKeyboard: rendered.inlineKeyboard,
                    })
                    .catch(() => undefined);
            }
            return;
        }

        if (event.data.startsWith("sess:") || event.data.startsWith("sess~")) {
            if (event.chatId === null || event.chatId !== event.from.tgid) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Session switching is only available in private DM.",
                    showAlert: true,
                });
                return;
            }
            const ownerTgid = await this.#backend.authorizeOwner(event.from);
            if (ownerTgid === null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "You are not authorized to use this bot.",
                    showAlert: true,
                });
                return;
            }
            const sessionName = this.#decodeCallbackData("sess", event.data);
            if (sessionName === null) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "This menu expired. Run /sessions again.",
                    showAlert: true,
                });
                return;
            }
            if (!SESSION_NAME_PATTERN.test(sessionName)) {
                await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                    text: "Invalid session name.",
                    showAlert: true,
                });
                return;
            }
            const activeWs = await this.#resolveActiveDmWorkspace(ownerTgid);
            await this.#store.setDmActiveWorkspace(ownerTgid, activeWs.workspaceId);
            await this.#store.setDmActiveSession(ownerTgid, sessionName);
            await this.#telegram.answerCallbackQuery?.(event.callbackQueryId, {
                text: `Switched DM session to #${sessionName}`,
            });
            if (event.messageId !== null) {
                const sessions = await this.#listDmSessions(ownerTgid, activeWs.workspaceId);
                const rendered = this.#renderSessionsMenu(
                    activeWs.workspaceId,
                    sessions,
                    sessionName,
                );
                await this.#telegram
                    .editMessageText?.(event.chatId, event.messageId, rendered.text, {
                        inlineKeyboard: rendered.inlineKeyboard,
                    })
                    .catch(() => undefined);
            }
            return;
        }

        await this.#telegram.answerCallbackQuery?.(event.callbackQueryId);
    }

    async #onDirectMessage(
        event: Extract<TelegramInboundEvent, { readonly kind: "direct_message" }>,
    ): Promise<void> {
        const ownerTgid = await this.#backend.authorizeOwner(event.sender);
        if (ownerTgid === null) {
            if (this.#backend.announceRefusal !== false) {
                await this.#telegram?.sendMessage(
                    event.chatId,
                    `@${this.#botHandle} is a private Plurnk instance. Your Telegram ID (${event.sender.tgid}) is not in PLURNKBOT_OWNER_TGIDS.`,
                    { replyToMessageId: event.messageId },
                );
            }
            return;
        }

        const trimmed = event.text.trim();
        const slash = parseSlashCommand(trimmed, this.#botHandleLower);

        if (slash !== null && (slash.command === "start" || slash.command === "help")) {
            const active = await this.#resolveActiveDmWorkspace(ownerTgid);
            const activeSession = await this.#resolveActiveDmSession(ownerTgid);
            const webLine = this.#backend.webHomeUrl
                ? `\n\nWeb UI: ${this.#backend.webHomeUrl}`
                : "";
            await this.#telegram?.sendMessage(
                event.chatId,
                `Welcome to @${this.#botHandle}.\n` +
                    `Active DM workspace: ${active.workspaceId} (${active.label}) → session #${activeSession}\n\n` +
                    "Commands:\n" +
                    "/workspaces — list and switch workspaces\n" +
                    "/use <workspaceId> — switch which workspace this DM addresses\n" +
                    "/sessions — list and switch sessions on the active workspace\n" +
                    "/session <name> — target a specific session (default: dm)\n" +
                    "/new <workspaceId> [label] — create a workspace\n" +
                    "/status — show current DM target\n" +
                    "/storage [reclaim] — inspect storage usage or reclaim free space" +
                    webLine,
            );
            return;
        }

        if (slash !== null && slash.command === "status") {
            const active = await this.#resolveActiveDmWorkspace(ownerTgid);
            const activeSession = await this.#resolveActiveDmSession(ownerTgid);
            const webUrl =
                this.#backend.buildWebSessionUrl?.(active.workspaceId, activeSession) ?? null;
            await this.#telegram?.sendMessage(
                event.chatId,
                `Workspace: ${active.workspaceId} (${active.label})\n` +
                    `Session: #${activeSession}` +
                    (webUrl !== null ? `\nWeb: ${webUrl}` : ""),
                { replyToMessageId: event.messageId },
            );
            return;
        }

        if (slash !== null && slash.command === "storage") {
            await this.#handleDmStorageCommand(ownerTgid, event.chatId, event.messageId, slash.args);
            return;
        }

        if (slash !== null && slash.command === "workspaces") {
            const active = await this.#resolveActiveDmWorkspace(ownerTgid);
            const activeSession = await this.#resolveActiveDmSession(ownerTgid);
            const list = await this.#listOwnerWorkspaceChoices(ownerTgid);
            const rendered = this.#renderWorkspacesMenu(list, active.workspaceId, activeSession);
            await this.#telegram?.sendMessage(event.chatId, rendered.text, {
                inlineKeyboard: rendered.inlineKeyboard,
            });
            return;
        }

        if (slash !== null && slash.command === "sessions") {
            const active = await this.#resolveActiveDmWorkspace(ownerTgid);
            const activeSession = await this.#resolveActiveDmSession(ownerTgid);
            const sessions = await this.#listDmSessions(ownerTgid, active.workspaceId);
            const rendered = this.#renderSessionsMenu(active.workspaceId, sessions, activeSession);
            await this.#telegram?.sendMessage(event.chatId, rendered.text, {
                inlineKeyboard: rendered.inlineKeyboard,
            });
            return;
        }

        if (slash !== null && slash.command === "session") {
            const targetSession = slash.args.split(/\s+/u)[0] ?? "";
            if (!SESSION_NAME_PATTERN.test(targetSession)) {
                await this.#telegram?.sendMessage(
                    event.chatId,
                    "Usage: /session <name> (letters, digits, '.', '_' or '-', max 64 chars).",
                    { replyToMessageId: event.messageId },
                );
                return;
            }
            const active = await this.#resolveActiveDmWorkspace(ownerTgid);
            await this.#store.setDmActiveWorkspace(ownerTgid, active.workspaceId);
            await this.#store.setDmActiveSession(ownerTgid, targetSession);
            await this.#telegram?.sendMessage(
                event.chatId,
                `Switched DM session to #${targetSession} on workspace ${active.workspaceId}.`,
                { replyToMessageId: event.messageId },
            );
            return;
        }

        if (slash !== null && slash.command === "use") {
            const targetId = slash.args.split(/\s+/u)[0] ?? "";
            if (targetId.length === 0) {
                await this.#telegram?.sendMessage(
                    event.chatId,
                    "Usage: /use <workspaceId>. Run /workspaces to see available workspaces.",
                    { replyToMessageId: event.messageId },
                );
                return;
            }
            const target = await this.#selectDmWorkspace(ownerTgid, targetId);
            if (target === null) {
                await this.#telegram?.sendMessage(
                    event.chatId,
                    `Unknown workspace "${targetId}". Run /workspaces to list available workspaces.`,
                    { replyToMessageId: event.messageId },
                );
                return;
            }
            const activeSession = await this.#resolveActiveDmSession(ownerTgid);
            await this.#telegram?.sendMessage(
                event.chatId,
                `Switched DM workspace to ${target.workspaceId} (${target.label}) — session #${activeSession}.`,
                { replyToMessageId: event.messageId },
            );
            return;
        }

        if (slash !== null && slash.command === "new") {
            const [rawId, ...labelParts] = slash.args.split(/\s+/u);
            const workspaceId = rawId ?? "";
            const validationError = this.#validateWorkspaceId(workspaceId);
            if (validationError !== null) {
                await this.#telegram?.sendMessage(event.chatId, validationError, {
                    replyToMessageId: event.messageId,
                });
                return;
            }
            const label = (labelParts.join(" ").trim() || workspaceId).slice(0, 160);

            if (
                this.#backend.discoverRemoteWorkspaces === true &&
                this.#acpBridge.createWorkspace !== undefined
            ) {
                try {
                    const service = await this.#backend.ensureService(ownerTgid, workspaceId);
                    await this.#acpBridge.createWorkspace({
                        ownerTgid,
                        origin: service.origin,
                        ...(service.getAuthToken !== undefined
                            ? { getAuthToken: service.getAuthToken }
                            : {}),
                        name: workspaceId,
                        ...(service.workspacePath !== undefined
                            ? { projectRoot: service.workspacePath }
                            : {}),
                    });
                } catch (error) {
                    this.#onError?.("workspace-create", error);
                }
            }

            await this.#store.upsertWorkspace({
                ownerTgid,
                workspaceId,
                label,
                kind: "personal",
                chatId: null,
                active: true,
            });
            await this.#store.setDmActiveWorkspace(ownerTgid, workspaceId);
            await this.#store.setDmActiveSession(ownerTgid, DM_SESSION_NAME);
            await this.#telegram?.sendMessage(
                event.chatId,
                `Created and selected workspace ${workspaceId} (${label}) — session #${DM_SESSION_NAME}.`,
                { replyToMessageId: event.messageId },
            );
            return;
        }

        if (slash !== null && slash.command === "cancel") {
            const pendingText = this.#activeTextElicitationByOwner.get(ownerTgid);
            if (pendingText !== undefined && !pendingText.settled) {
                pendingText.settled = true;
                this.#pendingElicitations.delete(pendingText.elicitation.requestId);
                this.#activeTextElicitationByOwner.delete(ownerTgid);
                pendingText.elicitation.cancel();
                await this.#telegram
                    ?.editMessageText?.(
                        pendingText.chatId,
                        pendingText.messageId,
                        `${pendingText.summaryHtml}\n\n❌ <b>Cancelled</b>`,
                        { format: "html", inlineKeyboard: [] },
                    )
                    .catch(() => undefined);
                await this.#telegram?.sendMessage(event.chatId, "Cancelled pending question.", {
                    replyToMessageId: event.messageId,
                });
            } else {
                await this.#telegram?.sendMessage(event.chatId, "No pending question to cancel.", {
                    replyToMessageId: event.messageId,
                });
            }
            return;
        }

        if (slash === null && trimmed.length > 0) {
            const pendingText = this.#activeTextElicitationByOwner.get(ownerTgid);
            if (
                pendingText !== undefined &&
                !pendingText.settled &&
                pendingText.elicitation.kind === "form"
            ) {
                pendingText.settled = true;
                this.#pendingElicitations.delete(pendingText.elicitation.requestId);
                this.#activeTextElicitationByOwner.delete(ownerTgid);
                const accepted = pendingText.elicitation.accept({
                    [pendingText.elicitation.fieldName]: trimmed,
                });
                if (accepted) {
                    await this.#telegram
                        ?.editMessageText?.(
                            pendingText.chatId,
                            pendingText.messageId,
                            `${pendingText.summaryHtml}\n\n✅ <b>Answered:</b> ${escapeTelegramHtml(trimmed.slice(0, 200))}`,
                            { format: "html", inlineKeyboard: [] },
                        )
                        .catch(() => undefined);
                    return;
                }
            }
        }

        const active = await this.#resolveActiveDmWorkspace(ownerTgid);
        const activeSession = await this.#resolveActiveDmSession(ownerTgid);

        if (this.#backend.checkQuota !== undefined) {
            const quota = await this.#backend.checkQuota(ownerTgid);
            if (quota.overQuota) {
                await this.#telegram?.sendMessage(
                    event.chatId,
                    quota.message ?? "Storage quota reached. Free space before sending new prompts.",
                    { replyToMessageId: event.messageId },
                );
                return;
            }
        }

        const dmTypingKey = `${ownerTgid}:${active.workspaceId}:${activeSession}`;
        this.#startTyping(dmTypingKey, event.chatId, null);
        let service;
        try {
            service = await this.#backend.ensureService(ownerTgid, active.workspaceId);
        } catch (error) {
            this.#stopTyping(dmTypingKey);
            this.#onError?.("dm-service", error);
            await this.#telegram
                ?.sendMessage(
                    event.chatId,
                    this.#formatUserFailure(
                        error,
                        "Could not reach Plurnk right now. Try again shortly.",
                    ),
                    { replyToMessageId: event.messageId },
                )
                .catch(() => undefined);
            return;
        }

        const dmMediaCandidates: Array<{
            readonly messageId: string;
            readonly item: TelegramMediaItem;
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
        const { attachments, notes } = await this.#preparePromptAttachments(dmMediaCandidates);
        const dmPromptParts: string[] = [];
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
            await this.#acpBridge.promptSession({
                ownerTgid,
                origin: service.origin,
                ...(service.getAuthToken !== undefined ? { getAuthToken: service.getAuthToken } : {}),
                ...(service.workspacePath !== undefined
                    ? { workspacePath: service.workspacePath }
                    : {}),
                workspaceId: active.workspaceId,
                sessionName: activeSession,
                actor: formatTelegramActor(event.sender),
                text: dmPromptText,
                ...(attachments.length > 0 ? { attachments } : {}),
                ...(proposalPolicy !== undefined ? { proposalPolicy } : {}),
                interactive: true,
                messageId: `dm-${event.chatId}-${event.messageId}`,
                replyToMessageId: event.messageId,
            });
        } catch (error) {
            this.#stopTyping(dmTypingKey);
            this.#onError?.("dm-prompt", error);
            await this.#telegram
                ?.sendMessage(
                    event.chatId,
                    this.#formatUserFailure(
                        error,
                        "Could not dispatch your message to Plurnk right now. Try again shortly.",
                    ),
                    { replyToMessageId: event.messageId },
                )
                .catch(() => undefined);
        }
    }

    #validateWorkspaceId(workspaceId: string): string | null {
        if (this.#backend.validateWorkspaceId !== undefined) {
            return this.#backend.validateWorkspaceId(workspaceId);
        }
        if (!isValidWorkspaceId(workspaceId)) {
            return "Workspace IDs must start with a letter/digit and use only letters, digits, '.', '_' or '-' (max 63 chars).";
        }
        return null;
    }

    async #discoverRemoteWorkspaces(ownerTgid: string): Promise<readonly RemoteWorkspaceSummary[]> {
        if (
            this.#backend.discoverRemoteWorkspaces !== true ||
            this.#acpBridge.listWorkspaces === undefined
        ) {
            return [];
        }
        try {
            const service = await this.#backend.ensureService(ownerTgid);
            return await this.#acpBridge.listWorkspaces({
                ownerTgid,
                origin: service.origin,
                ...(service.getAuthToken !== undefined ? { getAuthToken: service.getAuthToken } : {}),
            });
        } catch (error) {
            this.#onError?.("workspace-list", error);
            return [];
        }
    }

    async #listOwnerWorkspaceChoices(ownerTgid: string): Promise<readonly WorkspaceChoice[]> {
        const local = await this.#store.listWorkspacesByOwner(ownerTgid);
        const byId = new Map<string, WorkspaceChoice>();
        for (const ws of local) {
            byId.set(ws.workspaceId, {
                workspaceId: ws.workspaceId,
                label: ws.label,
                kind: ws.kind,
                active: ws.active,
            });
        }
        const remote = await this.#discoverRemoteWorkspaces(ownerTgid);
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
        ownerTgid: string,
        workspaceId: string,
    ): Promise<BoundWorkspace | null> {
        const local = await this.#store.getWorkspaceByOwnerAndId(ownerTgid, workspaceId);
        if (local !== null) {
            await this.#store.setDmActiveWorkspace(ownerTgid, local.workspaceId);
            return local;
        }
        const remote = await this.#discoverRemoteWorkspaces(ownerTgid);
        const matched = remote.find((ws) => ws.name === workspaceId);
        if (matched === undefined) {
            return null;
        }
        const created = await this.#store.upsertWorkspace({
            ownerTgid,
            workspaceId: matched.name,
            label: (matched.projectLabel ?? matched.name).slice(0, 160),
            kind: "personal",
            chatId: null,
            active: true,
        });
        await this.#store.setDmActiveWorkspace(ownerTgid, created.workspaceId);
        return created;
    }

    async #resolveActiveDmWorkspace(ownerTgid: string): Promise<BoundWorkspace> {
        const pref = await this.#store.getDmPreference(ownerTgid);
        if (pref !== null) {
            const ws = await this.#store.getWorkspaceByOwnerAndId(ownerTgid, pref.activeWorkspaceId);
            if (ws !== null) {
                return ws;
            }
        }

        const existing = await this.#store.listWorkspacesByOwner(ownerTgid);
        if (existing.length > 0) {
            await this.#store.setDmActiveWorkspace(ownerTgid, existing[0].workspaceId);
            return existing[0];
        }

        const remote = await this.#discoverRemoteWorkspaces(ownerTgid);
        if (remote.length > 0) {
            const first = remote[0];
            const bound = await this.#store.upsertWorkspace({
                ownerTgid,
                workspaceId: first.name,
                label: (first.projectLabel ?? first.name).slice(0, 160),
                kind: "personal",
                chatId: null,
                active: true,
            });
            await this.#store.setDmActiveWorkspace(ownerTgid, bound.workspaceId);
            return bound;
        }

        const created = await this.#store.upsertWorkspace({
            ownerTgid,
            workspaceId: defaultDmWorkspaceId(this.#botHandle),
            label: "Direct Messages",
            kind: "personal",
            chatId: null,
            active: true,
        });
        await this.#store.setDmActiveWorkspace(ownerTgid, created.workspaceId);
        return created;
    }

    async #resolveActiveDmSession(ownerTgid: string): Promise<string> {
        const pref = await this.#store.getDmPreference(ownerTgid);
        return pref?.activeSessionName || DM_SESSION_NAME;
    }

    async #listDmSessions(ownerTgid: string, workspaceId: string): Promise<readonly string[]> {
        const names = new Set<string>([DM_SESSION_NAME]);
        if (this.#acpBridge.listSessions !== undefined) {
            try {
                const service = await this.#backend.ensureService(ownerTgid, workspaceId);
                const listed = await this.#acpBridge.listSessions({
                    ownerTgid,
                    origin: service.origin,
                    ...(service.getAuthToken !== undefined
                        ? { getAuthToken: service.getAuthToken }
                        : {}),
                    workspaceId,
                });
                for (const item of listed) {
                    if (SESSION_NAME_PATTERN.test(item.name)) {
                        names.add(item.name);
                    }
                }
            } catch (error) {
                this.#onError?.("session-list", error);
            }
        }
        return [...names];
    }

    async #flushWorkspaceTranscript(
        workspace: BoundWorkspace,
        service: {
            readonly origin: string;
            readonly workspacePath?: string;
            readonly getAuthToken?: () => Promise<string | null>;
        },
        sessionName: string = GROUP_SESSION_NAME,
    ): Promise<TranscriptFlushSummary> {
        return await this.#transcripts.flush(
            workspace.id,
            async ({ entryUri, text }) => {
                await this.#acpBridge.appendSessionEntry({
                    ownerTgid: workspace.ownerTgid,
                    origin: service.origin,
                    ...(service.getAuthToken !== undefined
                        ? { getAuthToken: service.getAuthToken }
                        : {}),
                    ...(service.workspacePath !== undefined
                        ? { workspacePath: service.workspacePath }
                        : {}),
                    workspaceId: workspace.workspaceId,
                    sessionName,
                    entryUri,
                    text,
                });
            },
            sessionName,
        );
    }

    async #resolveDeliveryTarget(
        ownerTgid: string,
        workspaceId: string,
        sessionName: string,
    ): Promise<{ readonly chatId: string; readonly threadId: number | null } | null> {
        const workspace = await this.#store.getWorkspaceByOwnerAndId(ownerTgid, workspaceId);
        if (
            workspace !== null &&
            workspace.kind === "group" &&
            isGroupSessionName(sessionName)
        ) {
            if (!workspace.active || workspace.chatId === null) {
                return null;
            }
            return {
                chatId: workspace.chatId,
                threadId: threadIdFromSessionName(sessionName),
            };
        }

        if (sessionName === DM_SESSION_NAME) {
            return { chatId: ownerTgid, threadId: null };
        }
        const pref = await this.#store.getDmPreference(ownerTgid);
        if (
            pref !== null &&
            pref.activeWorkspaceId === workspaceId &&
            pref.activeSessionName === sessionName
        ) {
            return { chatId: ownerTgid, threadId: null };
        }
        return null;
    }

    #renderWorkspacesMenu(
        list: readonly WorkspaceChoice[],
        activeWorkspaceId: string,
        activeSessionName: string,
    ): { readonly text: string; readonly inlineKeyboard: TelegramInlineKeyboard } {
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
                return { text: label, callbackData: this.#encodeCallbackData("ws", ws.workspaceId) };
            });
            rows.push(pair);
        }
        return {
            text: `Your workspaces (DM targets #${activeSessionName}):\n${lines.join("\n")}\n\nTap a workspace below or use /use <workspaceId> to switch.`,
            inlineKeyboard: rows,
        };
    }

    #renderSessionsMenu(
        workspaceId: string,
        sessions: readonly string[],
        activeSessionName: string,
    ): { readonly text: string; readonly inlineKeyboard: TelegramInlineKeyboard } {
        const lines = sessions.map(
            (name) => `${name === activeSessionName ? "* " : "  "}#${name}`,
        );
        const rows: Array<Array<{ readonly text: string; readonly callbackData: string }>> = [];
        const limited = sessions.slice(0, 20);
        for (let i = 0; i < limited.length; i += 2) {
            rows.push(
                limited.slice(i, i + 2).map((name) => ({
                    text: `${name === activeSessionName ? "✓ " : ""}#${name}`.slice(0, 32),
                    callbackData: this.#encodeCallbackData("sess", name),
                })),
            );
        }
        return {
            text: `Sessions on workspace "${workspaceId}":\n${lines.join("\n")}\n\nTap a session below or use /session <name> to switch.`,
            inlineKeyboard: rows,
        };
    }

    #encodeCallbackData(prefix: "ws" | "bind" | "sess", value: string): string {
        const direct = `${prefix}:${value}`;
        if (Buffer.byteLength(direct, "utf8") <= MAX_CALLBACK_DATA_BYTES) {
            return direct;
        }
        const token = `${prefix}~${randomBytes(8).toString("base64url")}`;
        this.#callbackTokens.delete(token);
        this.#callbackTokens.set(token, value);
        if (this.#callbackTokens.size > MAX_CALLBACK_TOKENS) {
            const oldest = this.#callbackTokens.keys().next().value;
            if (oldest !== undefined) {
                this.#callbackTokens.delete(oldest);
            }
        }
        return token;
    }

    #decodeCallbackData(prefix: "ws" | "bind" | "sess", rawData: string): string | null {
        const directPrefix = `${prefix}:`;
        if (rawData.startsWith(directPrefix)) {
            const value = rawData.slice(directPrefix.length).trim();
            return value.length > 0 ? value : null;
        }
        const tokenPrefix = `${prefix}~`;
        if (rawData.startsWith(tokenPrefix)) {
            return this.#callbackTokens.get(rawData) ?? null;
        }
        return null;
    }

    #markOwnerAdminVerified(chatId: string, ownerTgid: string): void {
        const key = `${chatId}:${ownerTgid}`;
        this.#ownerAdminVerifiedAt.delete(key);
        this.#ownerAdminVerifiedAt.set(key, this.#now());
        if (this.#ownerAdminVerifiedAt.size > MAX_ADMIN_CACHE_ENTRIES) {
            const oldest = this.#ownerAdminVerifiedAt.keys().next().value;
            if (oldest !== undefined) {
                this.#ownerAdminVerifiedAt.delete(oldest);
            }
        }
    }

    #clearOwnerAdminCacheForChat(chatId: string): void {
        const prefix = `${chatId}:`;
        for (const key of this.#ownerAdminVerifiedAt.keys()) {
            if (key.startsWith(prefix)) {
                this.#ownerAdminVerifiedAt.delete(key);
            }
        }
    }

    async #verifyOwnerStillAdmin(chatId: string, ownerTgid: string): Promise<boolean> {
        if (this.#telegram === null) return true;
        const key = `${chatId}:${ownerTgid}`;
        const verifiedAt = this.#ownerAdminVerifiedAt.get(key);
        if (
            verifiedAt !== undefined &&
            this.#ownerAdminCheckTtlMs > 0 &&
            this.#now() - verifiedAt < this.#ownerAdminCheckTtlMs
        ) {
            return true;
        }
        let role: TelegramChatRole | null;
        try {
            role = await this.#telegram.getChatMember(chatId, ownerTgid);
        } catch (error) {
            // Fail-open on transient Telegram API / network blips so a brief outage never pauses a live room.
            this.#onError?.("owner-admin-check", error);
            return true;
        }
        if (role === "admin") {
            this.#markOwnerAdminVerified(chatId, ownerTgid);
            return true;
        }
        await this.#pauseGroupForOwnerDemotion(chatId);
        return false;
    }

    #publicGroupUsername(group: { readonly username?: string | null }): string | null {
        if (typeof group.username !== "string") {
            return null;
        }
        const cleaned = group.username.trim().replace(/^@+/u, "");
        return cleaned.length > 0 ? cleaned : null;
    }

    #isDisallowedPublicGroup(group: { readonly username?: string | null }): boolean {
        return !this.#allowPublicGroups && this.#publicGroupUsername(group) !== null;
    }

    #publicGroupRefusalMessage(username: string): string {
        return (
            `Public Telegram groups (@${username}) are disabled on @${this.#botHandle} ` +
            "(PLURNKBOT_ALLOW_PUBLIC_GROUPS=0). Use a private group instead, or opt in explicitly on a hardened daemon."
        );
    }

    async #pauseGroupForPublicVisibility(group: TelegramGroupProfile): Promise<void> {
        await this.#store.deactivateWorkspaceByChatId(group.chatId);
        this.#clearOwnerAdminCacheForChat(group.chatId);
        const username = this.#publicGroupUsername(group);
        if (this.#telegram !== null) {
            const label = username !== null ? ` (@${username})` : "";
            await this.#telegram
                .sendMessage(
                    group.chatId,
                    `This group now has a public handle${label}, so @${this.#botHandle} has paused live delivery ` +
                        "(PLURNKBOT_ALLOW_PUBLIC_GROUPS=0). Remove the public handle or opt in explicitly on a hardened daemon to resume.",
                )
                .catch(() => undefined);
        }
    }

    #canWakeGroup(workspace: BoundWorkspace, sender: TelegramParticipant): boolean {
        if (this.#groupWake === "all") {
            return true;
        }
        return sender.tgid === workspace.ownerTgid;
    }

    #resolveProposalPolicy(workspace: BoundWorkspace): AcpProposalPolicy | undefined {
        if (workspace.kind !== "group" && workspace.chatId === null) {
            return undefined;
        }
        return this.#groupProposals === "inherit" ? undefined : this.#groupProposals;
    }

    #formatUserFailure(error: unknown, fallback: string): string {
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
        const text = error instanceof Error ? error.message : String(error);
        if (/quota-exceeded|insufficient storage|\b507\b/iu.test(text)) {
            return "Storage quota reached. Run /storage reclaim in DM, ask me to clean up old sessions/workspaces, or open Settings in Web.";
        }
        return fallback;
    }

    async #handleDmStorageCommand(
        ownerTgid: string,
        chatId: string,
        replyToMessageId: string,
        rawArgs: string,
    ): Promise<void> {
        const formatBytes = (bytes: number): string => {
            if (bytes >= 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024 * 1024)).toFixed(1)} GiB`;
            if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
            if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
            return `${bytes} B`;
        };
        const sub = rawArgs.trim().toLowerCase();
        if (sub !== "" && sub !== "status" && sub !== "reclaim") {
            await this.#telegram?.sendMessage(
                chatId,
                "Usage: /storage or /storage reclaim",
                { replyToMessageId },
            );
            return;
        }
        const active = await this.#resolveActiveDmWorkspace(ownerTgid);
        let service;
        try {
            service = await this.#backend.ensureService(ownerTgid, active.workspaceId);
        } catch (error) {
            this.#onError?.("dm-storage", error);
            await this.#telegram?.sendMessage(
                chatId,
                this.#formatUserFailure(error, "Could not reach your Plurnk service for storage telemetry."),
                { replyToMessageId },
            );
            return;
        }
        const target = {
            ownerTgid,
            origin: service.origin,
            ...(service.getAuthToken !== undefined ? { getAuthToken: service.getAuthToken } : {}),
        };
        if (sub === "reclaim") {
            const result = (await this.#acpBridge.reclaimStorage?.(target)) ?? null;
            if (result === null) {
                await this.#telegram?.sendMessage(
                    chatId,
                    "Storage reclamation is not supported by this Plurnk daemon.",
                    { replyToMessageId },
                );
                return;
            }
            const state = result.status?.state ?? "normal";
            await this.#telegram?.sendMessage(
                chatId,
                `Reclaimed ${formatBytes(result.reclaimedBytes)} (${formatBytes(result.bytesAfter)} used, state: ${state}).`,
                { replyToMessageId },
            );
            return;
        }
        const status =
            (await this.#acpBridge.getStorageStatus?.(target, { refresh: true })) ?? null;
        if (status === null) {
            await this.#telegram?.sendMessage(
                chatId,
                "Storage telemetry is not supported by this Plurnk daemon.",
                { replyToMessageId },
            );
            return;
        }
        const quotaStr =
            status.quotaBytes !== null
                ? `${formatBytes(status.usedBytes)} / ${formatBytes(status.quotaBytes)}${status.percent !== null ? ` (${status.percent}%)` : ""}`
                : `${formatBytes(status.usedBytes)} (unlimited)`;
        const b = status.breakdown;
        const lines = [
            `Storage: ${quotaStr} [${status.state}]`,
            `DB ${formatBytes(b.databaseBytes)} · WAL ${formatBytes(b.walBytes)} · State ${formatBytes(b.stateBytes)} · Files ${formatBytes(b.filesBytes)}`,
        ];
        if (status.reclaimableBytes > 0) {
            lines.push(`Reclaimable: ${formatBytes(status.reclaimableBytes)} (run /storage reclaim)`);
        }
        await this.#telegram?.sendMessage(chatId, lines.join("\n"), { replyToMessageId });
    }

    #startTyping(key: string, chatId: string, threadId: number | null): void {
        this.#stopTyping(key);
        if (this.#telegram === null) return;
        const sendTyping = (): void => {
            void this.#telegram
                ?.sendChatAction(chatId, "typing", threadId !== null ? { threadId } : undefined)
                .catch(() => undefined);
        };
        sendTyping();
        const timer = setInterval(sendTyping, this.#typingIntervalMs);
        timer.unref();
        const deadline = setTimeout(() => {
            this.#stopTyping(key);
        }, MAX_TYPING_DURATION_MS);
        deadline.unref();
        this.#typingHandles.set(key, { timer, deadline });
    }

    #stopTyping(key: string): void {
        const handle = this.#typingHandles.get(key);
        if (handle === undefined) return;
        this.#typingHandles.delete(key);
        clearInterval(handle.timer);
        clearTimeout(handle.deadline);
    }

    #stopAllTyping(): void {
        for (const handle of this.#typingHandles.values()) {
            clearInterval(handle.timer);
            clearTimeout(handle.deadline);
        }
        this.#typingHandles.clear();
    }
}
