// {§plurnkbot-telegram-bridge}
// Full-chat transcript spooling and flush to in-database session://<session>/transcript/YYYY-MM-DD.jsonl
// entries (application/jsonl, queryable via JSONPath and XPath) with zero daemon wakes on untagged
// chatter, plus bounded per-chat preview buffers.
import type { TelegramMediaKind, TelegramParticipant } from "./TelegramClient.ts";
import type { TelegramStateStore, TranscriptSpoolRow } from "./TelegramStateStore.ts";

export const TRANSCRIPT_DIR_PREFIX = "transcript";
export const TRANSCRIPT_EXTENSION = ".jsonl";
const MAX_RECENT_UNSEEN = 10;
const MAX_SPOOLED_LINES_PER_WORKSPACE = 5000;
const MAX_FLUSH_BATCH_BYTES = 48 * 1024;

export interface TranscriptMediaEntry {
    readonly kind: TelegramMediaKind;
    readonly mimeType: string;
    readonly fileName: string;
    readonly sizeBytes?: number;
    readonly durationSec?: number;
    readonly uri?: string;
}

export interface HooveredMessage {
    readonly messageId: string | null;
    readonly replyToMessageId?: string | null;
    readonly dateSec: number;
    readonly sender: TelegramParticipant;
    readonly text: string;
    readonly media?: readonly TranscriptMediaEntry[];
}

export interface TranscriptRecord {
    readonly id?: string;
    readonly ts: string;
    readonly actor: string;
    readonly handle?: string;
    readonly name: string;
    readonly bot?: true;
    readonly replyTo?: string;
    readonly text: string;
    readonly media?: readonly TranscriptMediaEntry[];
}

export interface HooverReceipt {
    readonly day: string;
    readonly relativePath: string;
    readonly entryUri: string;
    readonly line: string;
}

export interface TranscriptFlushBatch {
    readonly day: string;
    readonly entryUri: string;
    readonly text: string;
}

export type TranscriptFlushWriter = (batch: TranscriptFlushBatch) => Promise<void>;

export interface TranscriptStoreOptions {
    readonly store: TelegramStateStore;
    readonly sessionName?: string;
}

function formatUtcParts(dateSec: number): {
    readonly iso: string;
    readonly day: string;
    readonly time: string;
} {
    const rawIso = new Date(dateSec * 1000).toISOString();
    return {
        iso: rawIso.replace(".000Z", "Z"),
        day: rawIso.slice(0, 10),
        time: rawIso.slice(11, 19),
    };
}

function formatSenderLabel(sender: TelegramParticipant): string {
    if (sender.isBot && sender.username !== null) {
        return `@${sender.username}`;
    }
    return sender.username !== null
        ? `${sender.displayName} (@${sender.username})`
        : `${sender.displayName} (tg:${sender.tgid})`;
}

export function transcriptEntryUri(day: string, sessionName: string = "chat"): string {
    return `session://${sessionName}/${TRANSCRIPT_DIR_PREFIX}/${day}${TRANSCRIPT_EXTENSION}`;
}

export function buildTranscriptRecord(entry: HooveredMessage): TranscriptRecord {
    const { iso } = formatUtcParts(entry.dateSec);
    const replyTo =
        typeof entry.replyToMessageId === "string" && entry.replyToMessageId.length > 0
            ? entry.replyToMessageId
            : undefined;
    const media = entry.media !== undefined && entry.media.length > 0 ? entry.media : undefined;
    return {
        ...(entry.messageId !== null ? { id: entry.messageId } : {}),
        ts: iso,
        actor: entry.sender.isBot ? "bot" : entry.sender.tgid,
        ...(entry.sender.username !== null ? { handle: entry.sender.username } : {}),
        name: entry.sender.displayName,
        ...(entry.sender.isBot ? { bot: true as const } : {}),
        ...(replyTo !== undefined ? { replyTo } : {}),
        text: entry.text.trim(),
        ...(media !== undefined ? { media } : {}),
    };
}

export function formatTranscriptRecord(entry: HooveredMessage): string {
    return JSON.stringify(buildTranscriptRecord(entry));
}

function formatMediaPreviewTag(item: TranscriptMediaEntry): string {
    const details: string[] = [item.kind];
    if (item.durationSec !== undefined) {
        details.push(`${item.durationSec}s`);
    }
    details.push(item.mimeType);
    if (item.sizeBytes !== undefined) {
        details.push(`${Math.max(1, Math.round(item.sizeBytes / 1024))}KB`);
    }
    const label = `[${details.join(", ")}]`;
    return item.uri !== undefined ? `${label} <${item.uri}>` : label;
}

export function formatPreviewLine(entry: HooveredMessage): string {
    const { time } = formatUtcParts(entry.dateSec);
    const collapsed = entry.text.replace(/\r?\n/gu, " ↵ ").trim();
    const mediaTags =
        entry.media !== undefined && entry.media.length > 0
            ? entry.media.map(formatMediaPreviewTag).join(" ")
            : "";
    const body = [collapsed, mediaTags].filter((part) => part.length > 0).join(" ");
    const idSegment = entry.messageId !== null ? ` (#${entry.messageId})` : "";
    return `- [${time}Z]${idSegment} ${formatSenderLabel(entry.sender)}: ${body}`;
}

export default class TranscriptStore {
    readonly #store: TelegramStateStore;
    readonly #sessionName: string;
    readonly #unseenByChat = new Map<string, HooveredMessage[]>();
    readonly #flushChains = new Map<string, Promise<void>>();

    constructor(options: TranscriptStoreOptions) {
        this.#store = options.store;
        this.#sessionName = options.sessionName ?? "chat";
    }

    async hoover(
        workspaceBindingId: number,
        chatId: string,
        entry: HooveredMessage,
        sessionName: string = this.#sessionName,
    ): Promise<HooverReceipt> {
        const receipt = await this.#spool(workspaceBindingId, entry, sessionName);

        const queueKey = `${chatId}:${sessionName}`;
        let queue = this.#unseenByChat.get(queueKey);
        if (queue === undefined) {
            queue = [];
            this.#unseenByChat.set(queueKey, queue);
        }
        queue.push(entry);
        if (queue.length > MAX_RECENT_UNSEEN) {
            queue.splice(0, queue.length - MAX_RECENT_UNSEEN);
        }

        return receipt;
    }

    async recordOutbound(
        workspaceBindingId: number,
        entry: HooveredMessage,
        sessionName: string = this.#sessionName,
    ): Promise<HooverReceipt> {
        return await this.#spool(workspaceBindingId, entry, sessionName);
    }

    async flush(
        workspaceBindingId: number,
        writer: TranscriptFlushWriter,
        sessionName: string = this.#sessionName,
    ): Promise<number> {
        const chainKey = `${workspaceBindingId}:${sessionName}`;
        const previous = this.#flushChains.get(chainKey) ?? Promise.resolve();
        let flushedCount = 0;
        const current = previous
            .catch(() => undefined)
            .then(async () => {
                flushedCount = await this.#flushUnlocked(workspaceBindingId, sessionName, writer);
            });
        const tracked = current.finally(() => {
            if (this.#flushChains.get(chainKey) === tracked) {
                this.#flushChains.delete(chainKey);
            }
        });
        this.#flushChains.set(chainKey, tracked);
        await current;
        return flushedCount;
    }

    async readSpooledByDay(
        workspaceBindingId: number,
        remainingBudget?: { bytes: number },
    ): Promise<Record<string, string>> {
        if (this.#store.listAllTranscriptSpool === undefined) {
            return {};
        }
        const rows = await this.#store.listAllTranscriptSpool(workspaceBindingId);
        if (rows.length === 0) {
            return {};
        }
        const grouped = new Map<string, string[]>();
        for (const row of rows) {
            const filename =
                row.sessionName === this.#sessionName
                    ? `${row.day}${TRANSCRIPT_EXTENSION}`
                    : `${row.sessionName}/${row.day}${TRANSCRIPT_EXTENSION}`;
            let bucket = grouped.get(filename);
            if (bucket === undefined) {
                bucket = [];
                grouped.set(filename, bucket);
            }
            bucket.push(row.line);
        }
        const out: Record<string, string> = {};
        for (const filename of [...grouped.keys()].toSorted()) {
            const content = `${grouped.get(filename)!.join("\n")}\n`;
            const size = Buffer.byteLength(content, "utf8");
            if (remainingBudget !== undefined) {
                if (size > remainingBudget.bytes) {
                    continue;
                }
                remainingBudget.bytes -= size;
            }
            out[filename] = content;
        }
        return out;
    }

    drainUnseenPreview(
        chatId: string,
        excludeMessageId?: string,
        sessionName: string = this.#sessionName,
    ): readonly HooveredMessage[] {
        const queueKey = `${chatId}:${sessionName}`;
        const queue = this.#unseenByChat.get(queueKey);
        if (queue === undefined || queue.length === 0) {
            return [];
        }
        this.#unseenByChat.delete(queueKey);
        return excludeMessageId === undefined
            ? queue
            : queue.filter((item) => item.messageId !== excludeMessageId);
    }

    clearChat(chatId: string): void {
        const prefix = `${chatId}:`;
        for (const key of this.#unseenByChat.keys()) {
            if (key.startsWith(prefix)) {
                this.#unseenByChat.delete(key);
            }
        }
    }

    async #spool(
        workspaceBindingId: number,
        entry: HooveredMessage,
        sessionName: string,
    ): Promise<HooverReceipt> {
        const { day } = formatUtcParts(entry.dateSec);
        const line = formatTranscriptRecord(entry);
        await this.#store.appendTranscriptSpool(workspaceBindingId, sessionName, day, line);
        await this.#store.trimTranscriptSpool(
            workspaceBindingId,
            sessionName,
            MAX_SPOOLED_LINES_PER_WORKSPACE,
        );
        return {
            day,
            relativePath: `${TRANSCRIPT_DIR_PREFIX}/${day}${TRANSCRIPT_EXTENSION}`,
            entryUri: transcriptEntryUri(day, sessionName),
            line,
        };
    }

    async #flushUnlocked(
        workspaceBindingId: number,
        sessionName: string,
        writer: TranscriptFlushWriter,
    ): Promise<number> {
        const rows = await this.#store.listTranscriptSpool(workspaceBindingId, sessionName);
        if (rows.length === 0) {
            return 0;
        }

        const byDay = new Map<string, TranscriptSpoolRow[]>();
        for (const row of rows) {
            let bucket = byDay.get(row.day);
            if (bucket === undefined) {
                bucket = [];
                byDay.set(row.day, bucket);
            }
            bucket.push(row);
        }

        let flushed = 0;
        for (const day of [...byDay.keys()].toSorted()) {
            const dayRows = byDay.get(day)!;
            const entryUri = transcriptEntryUri(day, sessionName);
            let batchLines: string[] = [];
            let batchBytes = 0;
            let batchMaxId = 0;

            const commitBatch = async (): Promise<void> => {
                if (batchLines.length === 0) return;
                await writer({
                    day,
                    entryUri,
                    text: `${batchLines.join("\n")}\n`,
                });
                await this.#store.deleteTranscriptSpoolUpTo(
                    workspaceBindingId,
                    sessionName,
                    day,
                    batchMaxId,
                );
                flushed += batchLines.length;
                batchLines = [];
                batchBytes = 0;
            };

            for (const row of dayRows) {
                const lineBytes = Buffer.byteLength(row.line, "utf8") + 1;
                if (batchLines.length > 0 && batchBytes + lineBytes > MAX_FLUSH_BATCH_BYTES) {
                    await commitBatch();
                }
                batchLines.push(row.line);
                batchBytes += lineBytes;
                batchMaxId = row.id;
            }
            await commitBatch();
        }
        return flushed;
    }
}
