// {§plurnkbot-chat-bridge} {§plurnkbot-model-perspective}
// Pure JSONL room-transcript record formatting and passive-stream URI derivation
// (<engine>:///<sessionName>.jsonl) for plurnk-service Passive Streams.
import type { ChatEngine, ChatMediaKind, ChatParticipant } from "./ChatAdapter.ts";

export const TRANSCRIPT_EXTENSION = ".jsonl";

export interface TranscriptMediaEntry {
    readonly kind: ChatMediaKind;
    readonly mimeType: string;
    readonly fileName: string;
    readonly sizeBytes?: number;
    readonly durationSec?: number;
    readonly uri?: string;
}

export interface ChatTranscriptMessage {
    readonly messageId: string | null;
    readonly replyToMessageId?: string | null;
    readonly dateSec: number;
    readonly sender: ChatParticipant;
    readonly text: string;
    readonly media?: readonly TranscriptMediaEntry[];
    readonly edited?: boolean;
    readonly autoForward?: boolean;
    readonly event?: "join_request";
}

export interface TranscriptRecord {
    readonly id?: string;
    readonly ts: string;
    readonly actor: string;
    readonly handle?: string;
    readonly name?: string;
    readonly bot?: true;
    readonly replyTo?: string;
    readonly edited?: true;
    readonly autoForward?: true;
    readonly event?: "join_request";
    readonly text: string;
    readonly media?: readonly TranscriptMediaEntry[];
}

function normalizeStreamScheme(engine: ChatEngine): string {
    const cleaned = engine
        .trim()
        .toLowerCase()
        .replace(/[^a-z0-9+.-]+/gu, "-");
    return /^[a-z][a-z0-9+.-]{0,30}$/u.test(cleaned) ? cleaned : "chat";
}

export function passiveStreamUri(engine: ChatEngine, sessionName: string = "chat"): string {
    return `${normalizeStreamScheme(engine)}:///${sessionName}${TRANSCRIPT_EXTENSION}`;
}

function formatUtcIso(dateSec: number): string {
    return new Date(dateSec * 1000).toISOString().replace(".000Z", "Z");
}

function isRedundantBotDisplayName(sender: ChatParticipant): boolean {
    if (!sender.isBot) return false;
    const cleanName = sender.displayName.trim();
    if (cleanName.length === 0) return true;
    if (sender.username === null) return false;
    const cleanHandle = sender.username.trim().replace(/^@+/u, "").toLowerCase();
    const normalizedName = cleanName.replace(/^@+/u, "").toLowerCase();
    return normalizedName === cleanHandle;
}

export function buildTranscriptRecord(entry: ChatTranscriptMessage): TranscriptRecord {
    const replyTo =
        typeof entry.replyToMessageId === "string" && entry.replyToMessageId.length > 0
            ? entry.replyToMessageId
            : undefined;
    const media = entry.media !== undefined && entry.media.length > 0 ? entry.media : undefined;
    const omitName = isRedundantBotDisplayName(entry.sender);
    return {
        ...(entry.messageId !== null ? { id: entry.messageId } : {}),
        ts: formatUtcIso(entry.dateSec),
        actor: entry.sender.isBot ? "bot" : entry.sender.userId,
        ...(entry.sender.username !== null ? { handle: entry.sender.username } : {}),
        ...(!omitName ? { name: entry.sender.displayName } : {}),
        ...(entry.sender.isBot ? { bot: true as const } : {}),
        ...(replyTo !== undefined ? { replyTo } : {}),
        ...(entry.edited === true ? { edited: true as const } : {}),
        ...(entry.autoForward === true ? { autoForward: true as const } : {}),
        ...(entry.event !== undefined ? { event: entry.event } : {}),
        text: entry.text.trim(),
        ...(media !== undefined ? { media } : {}),
    };
}

export function formatTranscriptRecord(entry: ChatTranscriptMessage): string {
    return JSON.stringify(buildTranscriptRecord(entry));
}
