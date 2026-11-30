// {§plurnkbot-telegram-bridge}
// Full-chat transcript spooling and flush to in-database session://<session>/transcript/YYYY-MM-DD.jsonl
// entries (application/jsonl, queryable via JSONPath and XPath) with zero daemon wakes on untagged
// chatter and zero in-memory preview ring buffers.
import type { TelegramMediaKind, TelegramParticipant } from "./TelegramClient.ts";
import type { TelegramStateStore, TranscriptSpoolRow } from "./TelegramStateStore.ts";

export const TRANSCRIPT_DIR_PREFIX = "transcript";
export const TRANSCRIPT_EXTENSION = ".jsonl";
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

export interface TranscriptDayFlush {
    readonly day: string;
    readonly entryUri: string;
    readonly count: number;
}

export interface TranscriptFlushSummary {
    readonly flushedCount: number;
    readonly days: readonly TranscriptDayFlush[];
}

export type TranscriptFlushWriter = (batch: TranscriptFlushBatch) => Promise<void>;

export interface TranscriptStoreOptions {
    readonly store: TelegramStateStore;
    readonly sessionName?: string;
}

function formatUtcParts(dateSec: number): {
    readonly iso: string;
    readonly day: string;
} {
    const rawIso = new Date(dateSec * 1000).toISOString();
    return {
        iso: rawIso.replace(".000Z", "Z"),
        day: rawIso.slice(0, 10),
    };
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

export default class TranscriptStore {
    readonly #store: TelegramStateStore;
    readonly #sessionName: string;
    readonly #flushChains = new Map<string, Promise<void>>();

    constructor(options: TranscriptStoreOptions) {
        this.#store = options.store;
        this.#sessionName = options.sessionName ?? "chat";
    }

    async hoover(
        workspaceBindingId: number,
        entry: HooveredMessage,
        sessionName: string = this.#sessionName,
    ): Promise<HooverReceipt> {
        return await this.#spool(workspaceBindingId, entry, sessionName);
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
    ): Promise<TranscriptFlushSummary> {
        const chainKey = `${workspaceBindingId}:${sessionName}`;
        const previous = this.#flushChains.get(chainKey) ?? Promise.resolve();
        let summary: TranscriptFlushSummary = { flushedCount: 0, days: [] };
        const current = previous
            .catch(() => undefined)
            .then(async () => {
                summary = await this.#flushUnlocked(workspaceBindingId, sessionName, writer);
            });
        const tracked = current.finally(() => {
            if (this.#flushChains.get(chainKey) === tracked) {
                this.#flushChains.delete(chainKey);
            }
        });
        this.#flushChains.set(chainKey, tracked);
        await current;
        return summary;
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
    ): Promise<TranscriptFlushSummary> {
        const rows = await this.#store.listTranscriptSpool(workspaceBindingId, sessionName);
        if (rows.length === 0) {
            return { flushedCount: 0, days: [] };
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

        let flushedCount = 0;
        const days: TranscriptDayFlush[] = [];
        for (const day of [...byDay.keys()].toSorted()) {
            const dayRows = byDay.get(day)!;
            const entryUri = transcriptEntryUri(day, sessionName);
            let dayFlushed = 0;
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
                dayFlushed += batchLines.length;
                flushedCount += batchLines.length;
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
            if (dayFlushed > 0) {
                days.push({ day, entryUri, count: dayFlushed });
            }
        }
        return { flushedCount, days };
    }
}
