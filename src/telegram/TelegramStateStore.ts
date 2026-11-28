// {§plurnkbot-telegram-bridge} {§plurnkbot-backend-seam}
// Storage seam for Telegram workspace bindings, DM preferences, forum topics,
// transcript spools, and update deduplication, plus the built-in SqlRite store.
import { mkdir } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import SqlRite from "@possumtech/sqlrite";
import type { TelegramMediaKind } from "./TelegramClient.ts";

export type WorkspaceKind = "personal" | "group";

export interface BoundWorkspace {
    readonly id: number;
    readonly ownerTgid: string;
    readonly workspaceId: string;
    readonly label: string;
    readonly kind: WorkspaceKind;
    readonly chatId: string | null;
    readonly active: boolean;
    readonly lastHooveredAt: number | null;
}

export interface UpsertBoundWorkspaceInput {
    readonly ownerTgid: string;
    readonly workspaceId: string;
    readonly label: string;
    readonly kind: WorkspaceKind;
    readonly chatId: string | null;
    readonly active: boolean;
}

export interface DmPreferenceRecord {
    readonly ownerTgid: string;
    readonly activeWorkspaceId: string;
    readonly activeSessionName: string;
}

export interface TelegramTopicRecord {
    readonly workspaceBindingId: number;
    readonly threadId: number;
    readonly title: string;
    readonly closed: boolean;
}

export interface TranscriptSpoolRow {
    readonly id: number;
    readonly sessionName: string;
    readonly day: string;
    readonly line: string;
}

export interface TelegramMediaRecord {
    readonly workspaceBindingId: number;
    readonly messageId: string;
    readonly sessionName: string;
    readonly fileId: string;
    readonly kind: TelegramMediaKind;
    readonly mimeType: string;
    readonly fileName: string;
    readonly sizeBytes: number | null;
    readonly durationSec: number | null;
    readonly createdAt?: string;
}

export interface TelegramStateStore {
    recordTelegramUpdate(updateId: number, receivedAt: number, maxRows: number): Promise<boolean>;

    getWorkspaceByChatId(chatId: string): Promise<BoundWorkspace | null>;
    getWorkspaceByOwnerAndId(
        ownerTgid: string,
        workspaceId: string,
    ): Promise<BoundWorkspace | null>;
    listWorkspacesByOwner(ownerTgid: string): Promise<readonly BoundWorkspace[]>;
    upsertWorkspace(input: UpsertBoundWorkspaceInput): Promise<BoundWorkspace>;
    deactivateWorkspaceByChatId(chatId: string): Promise<BoundWorkspace | null>;
    detachChatIdFromWorkspace(chatId: string): Promise<void>;
    migrateWorkspaceChatId(oldChatId: string, newChatId: string): Promise<BoundWorkspace | null>;
    touchWorkspaceHoovered(bindingId: number, hooveredAt: number): Promise<void>;

    getDmPreference(ownerTgid: string): Promise<DmPreferenceRecord | null>;
    setDmActiveWorkspace(ownerTgid: string, workspaceId: string): Promise<void>;
    setDmActiveSession(ownerTgid: string, sessionName: string): Promise<void>;

    upsertTopic(
        bindingId: number,
        threadId: number,
        title: string,
        closed?: boolean,
    ): Promise<TelegramTopicRecord>;
    updateTopicClosed(
        bindingId: number,
        threadId: number,
        closed: boolean,
    ): Promise<TelegramTopicRecord | null>;
    getTopic(bindingId: number, threadId: number): Promise<TelegramTopicRecord | null>;

    appendTranscriptSpool(
        bindingId: number,
        sessionName: string,
        day: string,
        line: string,
    ): Promise<TranscriptSpoolRow>;
    listTranscriptSpool(
        bindingId: number,
        sessionName: string,
    ): Promise<readonly TranscriptSpoolRow[]>;
    listAllTranscriptSpool?(bindingId: number): Promise<readonly TranscriptSpoolRow[]>;
    deleteTranscriptSpoolUpTo(
        bindingId: number,
        sessionName: string,
        day: string,
        maxId: number,
    ): Promise<void>;
    trimTranscriptSpool(bindingId: number, sessionName: string, maxRows: number): Promise<void>;

    upsertTelegramMedia?(record: TelegramMediaRecord): Promise<TelegramMediaRecord>;
    getTelegramMedia?(bindingId: number, messageId: string): Promise<TelegramMediaRecord | null>;
    listTelegramMedia?(bindingId: number, limit?: number): Promise<readonly TelegramMediaRecord[]>;
    trimTelegramMedia?(bindingId: number, maxRows: number): Promise<void>;

    close?(): Promise<void>;
}

interface RawWorkspaceRow {
    readonly id: number;
    readonly owner_tgid: string;
    readonly workspace_id: string;
    readonly label: string;
    readonly kind: string;
    readonly chat_id: string | null;
    readonly active: number;
    readonly last_hoovered_at: number | null;
}

interface RawDmPreferenceRow {
    readonly owner_tgid: string;
    readonly active_workspace_id: string;
    readonly active_session_name: string;
}

interface RawTopicRow {
    readonly workspace_id: number;
    readonly thread_id: number;
    readonly title: string;
    readonly closed: number;
}

interface RawSpoolRow {
    readonly id: number;
    readonly session_name: string;
    readonly day: string;
    readonly line: string;
}

interface RawMediaRow {
    readonly workspace_id: number;
    readonly message_id: string;
    readonly session_name: string;
    readonly file_id: string;
    readonly kind: string;
    readonly mime_type: string;
    readonly file_name: string;
    readonly size_bytes: number | null;
    readonly duration_sec: number | null;
    readonly created_at: string;
}

function mapWorkspaceRow(row: RawWorkspaceRow): BoundWorkspace {
    return {
        id: row.id,
        ownerTgid: row.owner_tgid,
        workspaceId: row.workspace_id,
        label: row.label,
        kind: row.kind as WorkspaceKind,
        chatId: row.chat_id,
        active: row.active === 1,
        lastHooveredAt: row.last_hoovered_at,
    };
}

function mapTopicRow(row: RawTopicRow): TelegramTopicRecord {
    return {
        workspaceBindingId: row.workspace_id,
        threadId: row.thread_id,
        title: row.title,
        closed: row.closed === 1,
    };
}

function mapMediaRow(row: RawMediaRow): TelegramMediaRecord {
    return {
        workspaceBindingId: row.workspace_id,
        messageId: row.message_id,
        sessionName: row.session_name,
        fileId: row.file_id,
        kind: row.kind as TelegramMediaKind,
        mimeType: row.mime_type,
        fileName: row.file_name,
        sizeBytes: row.size_bytes,
        durationSec: row.duration_sec,
        createdAt: row.created_at,
    };
}

const MIGRATIONS_DIR = fileURLToPath(new URL("../../migrations", import.meta.url));
const SQL_DIR = fileURLToPath(new URL("../../sql", import.meta.url));

export async function openTelegramDatabase(dbPath: string): Promise<SqlRite> {
    if (dbPath !== ":memory:") {
        await mkdir(dirname(resolve(dbPath)), { recursive: true });
    }
    return await SqlRite.open({
        path: dbPath,
        dir: [MIGRATIONS_DIR, SQL_DIR],
        enableForeignKeyConstraints: true,
    });
}

export class SqliteTelegramStateStore implements TelegramStateStore {
    readonly #db: SqlRite;
    readonly #ownsDb: boolean;

    constructor(db: SqlRite, options: { readonly ownsDb?: boolean } = {}) {
        this.#db = db;
        this.#ownsDb = options.ownsDb ?? false;
    }

    static async open(dbPath: string): Promise<SqliteTelegramStateStore> {
        const db = await openTelegramDatabase(dbPath);
        return new SqliteTelegramStateStore(db, { ownsDb: true });
    }

    get db(): SqlRite {
        return this.#db;
    }

    async close(): Promise<void> {
        if (this.#ownsDb) {
            await this.#db.close();
        }
    }

    async recordTelegramUpdate(
        updateId: number,
        receivedAt: number,
        maxRows: number,
    ): Promise<boolean> {
        const inserted = await this.#db.recordTelegramUpdate.get<{ readonly update_id: number }>({
            updateId,
            receivedAt,
        });
        if (!inserted) {
            return false;
        }
        await this.#db.trimTelegramUpdates.run({ maxRows });
        return true;
    }

    async getWorkspaceByChatId(chatId: string): Promise<BoundWorkspace | null> {
        const row = await this.#db.getWorkspaceByChatId.get<RawWorkspaceRow>({ chatId });
        return row ? mapWorkspaceRow(row) : null;
    }

    async getWorkspaceByOwnerAndId(
        ownerTgid: string,
        workspaceId: string,
    ): Promise<BoundWorkspace | null> {
        const row = await this.#db.getWorkspaceByOwnerAndId.get<RawWorkspaceRow>({
            ownerTgid,
            workspaceId,
        });
        return row ? mapWorkspaceRow(row) : null;
    }

    async listWorkspacesByOwner(ownerTgid: string): Promise<readonly BoundWorkspace[]> {
        const rows = await this.#db.listWorkspacesByOwner.all<RawWorkspaceRow>({ ownerTgid });
        return rows.map(mapWorkspaceRow);
    }

    async upsertWorkspace(input: UpsertBoundWorkspaceInput): Promise<BoundWorkspace> {
        const row = await this.#db.upsertWorkspace.get<RawWorkspaceRow>({
            ownerTgid: input.ownerTgid,
            workspaceId: input.workspaceId,
            label: input.label,
            kind: input.kind,
            chatId: input.chatId,
            active: input.active ? 1 : 0,
        });
        if (!row) {
            throw new Error(
                `Failed to persist workspace binding ${input.ownerTgid}/${input.workspaceId}.`,
            );
        }
        return mapWorkspaceRow(row);
    }

    async deactivateWorkspaceByChatId(chatId: string): Promise<BoundWorkspace | null> {
        const row = await this.#db.deactivateWorkspaceByChatId.get<RawWorkspaceRow>({ chatId });
        return row ? mapWorkspaceRow(row) : null;
    }

    async detachChatIdFromWorkspace(chatId: string): Promise<void> {
        await this.#db.detachChatIdFromWorkspace.run({ chatId });
    }

    async migrateWorkspaceChatId(
        oldChatId: string,
        newChatId: string,
    ): Promise<BoundWorkspace | null> {
        const row = await this.#db.migrateWorkspaceChatId.get<RawWorkspaceRow>({
            oldChatId,
            newChatId,
        });
        return row ? mapWorkspaceRow(row) : null;
    }

    async touchWorkspaceHoovered(bindingId: number, hooveredAt: number): Promise<void> {
        await this.#db.touchWorkspaceHoovered.run({ id: bindingId, hooveredAt });
    }

    async getDmPreference(ownerTgid: string): Promise<DmPreferenceRecord | null> {
        const row = await this.#db.getDmPreferenceByOwner.get<RawDmPreferenceRow>({ ownerTgid });
        if (!row) return null;
        return {
            ownerTgid: row.owner_tgid,
            activeWorkspaceId: row.active_workspace_id,
            activeSessionName: row.active_session_name,
        };
    }

    async setDmActiveWorkspace(ownerTgid: string, workspaceId: string): Promise<void> {
        await this.#db.setDmActiveWorkspace.get({
            ownerTgid,
            activeWorkspaceId: workspaceId,
        });
    }

    async setDmActiveSession(ownerTgid: string, sessionName: string): Promise<void> {
        await this.#db.setDmActiveSession.get({
            ownerTgid,
            activeSessionName: sessionName,
        });
    }

    async upsertTopic(
        bindingId: number,
        threadId: number,
        title: string,
        closed?: boolean,
    ): Promise<TelegramTopicRecord> {
        let resolvedClosed = closed;
        if (resolvedClosed === undefined) {
            const existing = await this.getTopic(bindingId, threadId);
            resolvedClosed = existing?.closed ?? false;
        }
        const row = await this.#db.upsertTelegramTopic.get<RawTopicRow>({
            workspaceId: bindingId,
            threadId,
            title,
            closed: resolvedClosed ? 1 : 0,
        });
        if (!row) {
            throw new Error(`Failed to persist topic ${bindingId}#${threadId}.`);
        }
        return mapTopicRow(row);
    }

    async updateTopicClosed(
        bindingId: number,
        threadId: number,
        closed: boolean,
    ): Promise<TelegramTopicRecord | null> {
        const row = await this.#db.updateTelegramTopicClosed.get<RawTopicRow>({
            workspaceId: bindingId,
            threadId,
            closed: closed ? 1 : 0,
        });
        return row ? mapTopicRow(row) : null;
    }

    async getTopic(bindingId: number, threadId: number): Promise<TelegramTopicRecord | null> {
        const row = await this.#db.getTelegramTopic.get<RawTopicRow>({
            workspaceId: bindingId,
            threadId,
        });
        return row ? mapTopicRow(row) : null;
    }

    async appendTranscriptSpool(
        bindingId: number,
        sessionName: string,
        day: string,
        line: string,
    ): Promise<TranscriptSpoolRow> {
        const row = await this.#db.insertTranscriptSpool.get<RawSpoolRow>({
            workspaceId: bindingId,
            sessionName,
            day,
            line,
        });
        if (!row) {
            throw new Error(`Failed to insert transcript spool row for workspace ${bindingId}.`);
        }
        return {
            id: row.id,
            sessionName: row.session_name,
            day: row.day,
            line: row.line,
        };
    }

    async listTranscriptSpool(
        bindingId: number,
        sessionName: string,
    ): Promise<readonly TranscriptSpoolRow[]> {
        const rows = await this.#db.listTranscriptSpool.all<RawSpoolRow>({
            workspaceId: bindingId,
            sessionName,
        });
        return rows.map((row) => ({
            id: row.id,
            sessionName: row.session_name,
            day: row.day,
            line: row.line,
        }));
    }

    async listAllTranscriptSpool(bindingId: number): Promise<readonly TranscriptSpoolRow[]> {
        const rows = await this.#db.listAllTranscriptSpool.all<RawSpoolRow>({
            workspaceId: bindingId,
        });
        return rows.map((row) => ({
            id: row.id,
            sessionName: row.session_name,
            day: row.day,
            line: row.line,
        }));
    }

    async deleteTranscriptSpoolUpTo(
        bindingId: number,
        sessionName: string,
        day: string,
        maxId: number,
    ): Promise<void> {
        await this.#db.deleteTranscriptSpoolUpTo.run({
            workspaceId: bindingId,
            sessionName,
            day,
            maxId,
        });
    }

    async trimTranscriptSpool(
        bindingId: number,
        sessionName: string,
        maxRows: number,
    ): Promise<void> {
        await this.#db.trimTranscriptSpool.run({
            workspaceId: bindingId,
            sessionName,
            maxRows,
        });
    }

    async upsertTelegramMedia(record: TelegramMediaRecord): Promise<TelegramMediaRecord> {
        const row = await this.#db.upsertTelegramMedia.get<RawMediaRow>({
            workspaceId: record.workspaceBindingId,
            messageId: record.messageId,
            sessionName: record.sessionName,
            fileId: record.fileId,
            kind: record.kind,
            mimeType: record.mimeType,
            fileName: record.fileName,
            sizeBytes: record.sizeBytes,
            durationSec: record.durationSec,
        });
        if (!row) {
            throw new Error(
                `Failed to persist Telegram media ${record.workspaceBindingId}/${record.messageId}.`,
            );
        }
        return mapMediaRow(row);
    }

    async getTelegramMedia(
        bindingId: number,
        messageId: string,
    ): Promise<TelegramMediaRecord | null> {
        const row = await this.#db.getTelegramMedia.get<RawMediaRow>({
            workspaceId: bindingId,
            messageId,
        });
        return row ? mapMediaRow(row) : null;
    }

    async listTelegramMedia(
        bindingId: number,
        limit: number = 50,
    ): Promise<readonly TelegramMediaRecord[]> {
        const rows = await this.#db.listTelegramMedia.all<RawMediaRow>({
            workspaceId: bindingId,
            limit,
        });
        return rows.map(mapMediaRow);
    }

    async trimTelegramMedia(bindingId: number, maxRows: number): Promise<void> {
        await this.#db.trimTelegramMedia.run({
            workspaceId: bindingId,
            maxRows,
        });
    }
}
