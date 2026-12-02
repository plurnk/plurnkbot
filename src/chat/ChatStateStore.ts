// {§plurnkbot-chat-bridge} {§plurnkbot-backend-seam}
// Engine-neutral storage seam for workspace bindings, DM preferences, thread topics,
// transcript spools, lazy media index, and event deduplication, plus the built-in SqlRite store.
import { mkdir } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import SqlRite from "@possumtech/sqlrite";
import type { ChatEngine, ChatMediaKind } from "./ChatAdapter.ts";

export type WorkspaceKind = "personal" | "group";

export interface BoundWorkspace {
    readonly id: number;
    readonly ownerId: string;
    readonly workspaceId: string;
    readonly label: string;
    readonly kind: WorkspaceKind;
    readonly engine: ChatEngine;
    readonly roomId: string | null;
    readonly active: boolean;
    readonly lastHooveredAt: number | null;
}

export interface UpsertBoundWorkspaceInput {
    readonly ownerId: string;
    readonly workspaceId: string;
    readonly label: string;
    readonly kind: WorkspaceKind;
    readonly engine: ChatEngine;
    readonly roomId: string | null;
    readonly active: boolean;
}

export interface DmPreferenceRecord {
    readonly ownerId: string;
    readonly activeWorkspaceId: string;
    readonly activeSessionName: string;
}

export interface ChatTopicRecord {
    readonly workspaceBindingId: number;
    readonly threadId: string;
    readonly title: string;
    readonly closed: boolean;
}

export interface TranscriptSpoolRow {
    readonly id: number;
    readonly sessionName: string;
    readonly day: string;
    readonly line: string;
}

export interface ChatMediaRecord {
    readonly workspaceBindingId: number;
    readonly messageId: string;
    readonly sessionName: string;
    readonly mediaRef: string;
    readonly kind: ChatMediaKind;
    readonly mimeType: string;
    readonly fileName: string;
    readonly sizeBytes: number | null;
    readonly durationSec: number | null;
    readonly createdAt?: string;
}

export interface ChatStateStore {
    recordChatEvent(
        engine: ChatEngine,
        eventId: string,
        receivedAt: number,
        maxRows: number,
    ): Promise<boolean>;

    getWorkspaceByRoom(engine: ChatEngine, roomId: string): Promise<BoundWorkspace | null>;
    getWorkspaceByOwnerAndId(
        ownerId: string,
        workspaceId: string,
    ): Promise<BoundWorkspace | null>;
    listWorkspacesByOwner(ownerId: string): Promise<readonly BoundWorkspace[]>;
    upsertWorkspace(input: UpsertBoundWorkspaceInput): Promise<BoundWorkspace>;
    deactivateWorkspaceByRoom(
        engine: ChatEngine,
        roomId: string,
    ): Promise<BoundWorkspace | null>;
    detachRoomFromWorkspace(engine: ChatEngine, roomId: string): Promise<void>;
    migrateWorkspaceRoom(
        engine: ChatEngine,
        oldRoomId: string,
        newRoomId: string,
    ): Promise<BoundWorkspace | null>;
    deleteWorkspaceByOwnerAndId(
        ownerId: string,
        workspaceId: string,
    ): Promise<BoundWorkspace | null>;
    touchWorkspaceHoovered(bindingId: number, hooveredAt: number): Promise<void>;

    getDmPreference(ownerId: string): Promise<DmPreferenceRecord | null>;
    setDmActiveWorkspace(ownerId: string, workspaceId: string): Promise<void>;
    setDmActiveSession(ownerId: string, sessionName: string): Promise<void>;
    clearDmPreferenceForWorkspace(ownerId: string, workspaceId: string): Promise<void>;

    upsertTopic(
        bindingId: number,
        threadId: string,
        title: string,
        closed?: boolean,
    ): Promise<ChatTopicRecord>;
    updateTopicClosed(
        bindingId: number,
        threadId: string,
        closed: boolean,
    ): Promise<ChatTopicRecord | null>;
    getTopic(bindingId: number, threadId: string): Promise<ChatTopicRecord | null>;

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

    upsertChatMedia?(record: ChatMediaRecord): Promise<ChatMediaRecord>;
    getChatMedia?(bindingId: number, messageId: string): Promise<ChatMediaRecord | null>;
    listChatMedia?(bindingId: number, limit?: number): Promise<readonly ChatMediaRecord[]>;
    trimChatMedia?(bindingId: number, maxRows: number): Promise<void>;

    close?(): Promise<void>;
}

interface RawWorkspaceRow {
    readonly id: number;
    readonly owner_id: string;
    readonly workspace_id: string;
    readonly label: string;
    readonly kind: string;
    readonly engine: string;
    readonly room_id: string | null;
    readonly active: number;
    readonly last_hoovered_at: number | null;
}

interface RawDmPreferenceRow {
    readonly owner_id: string;
    readonly active_workspace_id: string;
    readonly active_session_name: string;
}

interface RawTopicRow {
    readonly workspace_id: number;
    readonly thread_id: string;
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
    readonly media_ref: string;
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
        ownerId: row.owner_id,
        workspaceId: row.workspace_id,
        label: row.label,
        kind: row.kind as WorkspaceKind,
        engine: row.engine,
        roomId: row.room_id,
        active: row.active === 1,
        lastHooveredAt: row.last_hoovered_at,
    };
}

function mapTopicRow(row: RawTopicRow): ChatTopicRecord {
    return {
        workspaceBindingId: row.workspace_id,
        threadId: row.thread_id,
        title: row.title,
        closed: row.closed === 1,
    };
}

function mapMediaRow(row: RawMediaRow): ChatMediaRecord {
    return {
        workspaceBindingId: row.workspace_id,
        messageId: row.message_id,
        sessionName: row.session_name,
        mediaRef: row.media_ref,
        kind: row.kind as ChatMediaKind,
        mimeType: row.mime_type,
        fileName: row.file_name,
        sizeBytes: row.size_bytes,
        durationSec: row.duration_sec,
        createdAt: row.created_at,
    };
}

const MIGRATIONS_DIR = fileURLToPath(new URL("../../migrations", import.meta.url));
const SQL_DIR = fileURLToPath(new URL("../../sql", import.meta.url));

export async function openChatDatabase(dbPath: string): Promise<SqlRite> {
    if (dbPath !== ":memory:") {
        await mkdir(dirname(resolve(dbPath)), { recursive: true });
    }
    return await SqlRite.open({
        path: dbPath,
        dir: [MIGRATIONS_DIR, SQL_DIR],
        enableForeignKeyConstraints: true,
    });
}

export class SqliteChatStateStore implements ChatStateStore {
    readonly #db: SqlRite;
    readonly #ownsDb: boolean;

    constructor(db: SqlRite, options: { readonly ownsDb?: boolean } = {}) {
        this.#db = db;
        this.#ownsDb = options.ownsDb ?? false;
    }

    static async open(dbPath: string): Promise<SqliteChatStateStore> {
        const db = await openChatDatabase(dbPath);
        return new SqliteChatStateStore(db, { ownsDb: true });
    }

    get db(): SqlRite {
        return this.#db;
    }

    async close(): Promise<void> {
        if (this.#ownsDb) {
            await this.#db.close();
        }
    }

    async recordChatEvent(
        engine: ChatEngine,
        eventId: string,
        receivedAt: number,
        maxRows: number,
    ): Promise<boolean> {
        const inserted = await this.#db.recordChatEvent.get<{ readonly event_id: string }>({
            engine,
            eventId,
            receivedAt,
        });
        if (!inserted) {
            return false;
        }
        await this.#db.trimChatEvents.run({ engine, maxRows });
        return true;
    }

    async getWorkspaceByRoom(engine: ChatEngine, roomId: string): Promise<BoundWorkspace | null> {
        const row = await this.#db.getWorkspaceByRoom.get<RawWorkspaceRow>({ engine, roomId });
        return row ? mapWorkspaceRow(row) : null;
    }

    async getWorkspaceByOwnerAndId(
        ownerId: string,
        workspaceId: string,
    ): Promise<BoundWorkspace | null> {
        const row = await this.#db.getWorkspaceByOwnerAndId.get<RawWorkspaceRow>({
            ownerId,
            workspaceId,
        });
        return row ? mapWorkspaceRow(row) : null;
    }

    async listWorkspacesByOwner(ownerId: string): Promise<readonly BoundWorkspace[]> {
        const rows = await this.#db.listWorkspacesByOwner.all<RawWorkspaceRow>({ ownerId });
        return rows.map(mapWorkspaceRow);
    }

    async upsertWorkspace(input: UpsertBoundWorkspaceInput): Promise<BoundWorkspace> {
        const row = await this.#db.upsertWorkspace.get<RawWorkspaceRow>({
            ownerId: input.ownerId,
            workspaceId: input.workspaceId,
            label: input.label,
            kind: input.kind,
            engine: input.engine,
            roomId: input.roomId,
            active: input.active ? 1 : 0,
        });
        if (!row) {
            throw new Error(
                `Failed to persist workspace binding ${input.ownerId}/${input.workspaceId}.`,
            );
        }
        return mapWorkspaceRow(row);
    }

    async deactivateWorkspaceByRoom(
        engine: ChatEngine,
        roomId: string,
    ): Promise<BoundWorkspace | null> {
        const row = await this.#db.deactivateWorkspaceByRoom.get<RawWorkspaceRow>({
            engine,
            roomId,
        });
        return row ? mapWorkspaceRow(row) : null;
    }

    async detachRoomFromWorkspace(engine: ChatEngine, roomId: string): Promise<void> {
        await this.#db.detachRoomFromWorkspace.run({ engine, roomId });
    }

    async migrateWorkspaceRoom(
        engine: ChatEngine,
        oldRoomId: string,
        newRoomId: string,
    ): Promise<BoundWorkspace | null> {
        const row = await this.#db.migrateWorkspaceRoom.get<RawWorkspaceRow>({
            engine,
            oldRoomId,
            newRoomId,
        });
        return row ? mapWorkspaceRow(row) : null;
    }

    async deleteWorkspaceByOwnerAndId(
        ownerId: string,
        workspaceId: string,
    ): Promise<BoundWorkspace | null> {
        const row = await this.#db.deleteWorkspaceByOwnerAndId.get<RawWorkspaceRow>({
            ownerId,
            workspaceId,
        });
        return row ? mapWorkspaceRow(row) : null;
    }

    async touchWorkspaceHoovered(bindingId: number, hooveredAt: number): Promise<void> {
        await this.#db.touchWorkspaceHoovered.run({ id: bindingId, hooveredAt });
    }

    async getDmPreference(ownerId: string): Promise<DmPreferenceRecord | null> {
        const row = await this.#db.getDmPreferenceByOwner.get<RawDmPreferenceRow>({ ownerId });
        if (!row) return null;
        return {
            ownerId: row.owner_id,
            activeWorkspaceId: row.active_workspace_id,
            activeSessionName: row.active_session_name,
        };
    }

    async setDmActiveWorkspace(ownerId: string, workspaceId: string): Promise<void> {
        await this.#db.setDmActiveWorkspace.get({
            ownerId,
            activeWorkspaceId: workspaceId,
        });
    }

    async setDmActiveSession(ownerId: string, sessionName: string): Promise<void> {
        await this.#db.setDmActiveSession.get({
            ownerId,
            activeSessionName: sessionName,
        });
    }

    async clearDmPreferenceForWorkspace(ownerId: string, workspaceId: string): Promise<void> {
        await this.#db.clearDmPreferenceForWorkspace.run({
            ownerId,
            workspaceId,
        });
    }

    async upsertTopic(
        bindingId: number,
        threadId: string,
        title: string,
        closed?: boolean,
    ): Promise<ChatTopicRecord> {
        let resolvedClosed = closed;
        if (resolvedClosed === undefined) {
            const existing = await this.getTopic(bindingId, threadId);
            resolvedClosed = existing?.closed ?? false;
        }
        const row = await this.#db.upsertChatTopic.get<RawTopicRow>({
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
        threadId: string,
        closed: boolean,
    ): Promise<ChatTopicRecord | null> {
        const row = await this.#db.updateChatTopicClosed.get<RawTopicRow>({
            workspaceId: bindingId,
            threadId,
            closed: closed ? 1 : 0,
        });
        return row ? mapTopicRow(row) : null;
    }

    async getTopic(bindingId: number, threadId: string): Promise<ChatTopicRecord | null> {
        const row = await this.#db.getChatTopic.get<RawTopicRow>({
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

    async upsertChatMedia(record: ChatMediaRecord): Promise<ChatMediaRecord> {
        const row = await this.#db.upsertChatMedia.get<RawMediaRow>({
            workspaceId: record.workspaceBindingId,
            messageId: record.messageId,
            sessionName: record.sessionName,
            mediaRef: record.mediaRef,
            kind: record.kind,
            mimeType: record.mimeType,
            fileName: record.fileName,
            sizeBytes: record.sizeBytes,
            durationSec: record.durationSec,
        });
        if (!row) {
            throw new Error(
                `Failed to persist chat media ${record.workspaceBindingId}/${record.messageId}.`,
            );
        }
        return mapMediaRow(row);
    }

    async getChatMedia(bindingId: number, messageId: string): Promise<ChatMediaRecord | null> {
        const row = await this.#db.getChatMedia.get<RawMediaRow>({
            workspaceId: bindingId,
            messageId,
        });
        return row ? mapMediaRow(row) : null;
    }

    async listChatMedia(
        bindingId: number,
        limit: number = 50,
    ): Promise<readonly ChatMediaRecord[]> {
        const rows = await this.#db.listChatMedia.all<RawMediaRow>({
            workspaceId: bindingId,
            limit,
        });
        return rows.map(mapMediaRow);
    }

    async trimChatMedia(bindingId: number, maxRows: number): Promise<void> {
        await this.#db.trimChatMedia.run({
            workspaceId: bindingId,
            maxRows,
        });
    }
}
