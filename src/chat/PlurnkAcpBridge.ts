// {§plurnkbot-chat-bridge} {§plurnkbot-backend-seam}
// ACP v2 + /notifications SSE bridge connecting chat adapters to one or more plurnk-service daemons
// with optional bearer authentication, live workspace/session discovery, and inline proposal gating.
import { randomBytes } from "node:crypto";
import { createHttpStream } from "@agentclientprotocol/sdk/experimental/http-client";
import {
    client as createAcpClient,
    methods,
    PROTOCOL_VERSION,
    RequestError,
    type ClientConnection,
    type ContentBlock,
    type CreateElicitationResponse,
    type ElicitationContentValue,
    type RequestPermissionResponse,
    type UpdateSessionNotification,
} from "@agentclientprotocol/sdk/experimental/v2/unstable";
import NotificationsClient, {
    extractLogEntryReply,
    parseLogCoordinate,
    parseSessionReplied,
    type DaemonNotificationEnvelope,
    type NotificationsSnapshotPayload,
    type SessionRepliedPayload,
} from "./NotificationsClient.ts";
import { isTextMediaMimeType } from "./ChatAdapter.ts";

const MAX_TRACKED_LOOPS_PER_TARGET = 256;
const MAX_DELIVERED_REPLIES_PER_TARGET = 512;

export interface ExteriorActorPayload {
    readonly id: string;
    readonly handle?: string;
    readonly name?: string;
}

export interface PlurnkTargetCoords {
    readonly ownerId: string;
    readonly origin: string;
    readonly getAuthToken?: () => Promise<string | null>;
}

export interface RemoteWorkspaceSummary {
    readonly id: number;
    readonly name: string;
    readonly projectRoot: string | null;
    readonly projectLabel: string | null;
}

export interface RemoteSessionSummary {
    readonly id: number;
    readonly name: string;
}

export interface PromptAttachment {
    readonly kind: "image" | "audio" | "resource";
    readonly name: string;
    readonly mimeType: string;
    readonly bytes: Uint8Array;
    readonly uri?: string;
}

export type AcpProposalPolicy = "review" | "accept" | "reject";

export interface PromptSessionRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
    readonly workspacePath?: string;
    readonly sessionName: string;
    readonly actor: ExteriorActorPayload;
    readonly text: string;
    readonly attachments?: readonly PromptAttachment[];
    readonly proposalPolicy?: AcpProposalPolicy;
    readonly interactive?: boolean;
    readonly reply?: boolean;
    readonly wake?: boolean;
    readonly messageId: string;
    readonly replyToMessageId?: string;
}

export interface PromptSessionReceipt {
    readonly messageId: string;
    readonly loopId: number | null;
    readonly acpSessionId: string;
}

export interface EntryAppendRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
    readonly workspacePath?: string;
    readonly sessionName: string;
    readonly entryUri: string;
    readonly text: string;
}

export interface TranscriptReadRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
    readonly workspacePath?: string;
    readonly sessionName: string;
    readonly glob: string;
    readonly maxBytes: number;
}

export interface CreateWorkspaceRequest extends PlurnkTargetCoords {
    readonly name: string;
    readonly projectRoot?: string;
}

export interface ListSessionsRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
}

export interface AgentReplyEvent {
    readonly ownerId: string;
    readonly workspaceId: string;
    readonly sessionName: string;
    readonly text: string;
    readonly op: "send" | "done" | "fail";
    readonly replyToMessageId?: string;
}

export interface AgentProposalRequest {
    readonly requestId: string;
    readonly ownerId: string;
    readonly workspaceId: string;
    readonly sessionName: string;
    readonly title: string;
    readonly description: string;
    readonly op: string | null;
    readonly target: string | null;
    readonly logEntryId: number | null;
    readonly replyToMessageId?: string;
    readonly signal: AbortSignal;
    resolve(decision: "allow" | "reject"): boolean;
}

export interface ElicitationChoiceOption {
    readonly value: string;
    readonly title: string;
    readonly description?: string;
}

export type AgentElicitationRequest =
    | {
          readonly kind: "form";
          readonly requestId: string;
          readonly ownerId: string;
          readonly workspaceId: string;
          readonly sessionName: string;
          readonly message: string;
          readonly fieldName: string;
          readonly valueType: "string" | "boolean";
          readonly choices?: readonly ElicitationChoiceOption[];
          readonly replyToMessageId?: string;
          readonly signal: AbortSignal;
          accept(content: Readonly<Record<string, ElicitationContentValue>>): boolean;
          decline(): boolean;
          cancel(): boolean;
      }
    | {
          readonly kind: "url";
          readonly requestId: string;
          readonly ownerId: string;
          readonly workspaceId: string;
          readonly sessionName: string;
          readonly elicitationId: string;
          readonly message: string;
          readonly url: string;
          readonly signal: AbortSignal;
          accept(): boolean;
          decline(): boolean;
          cancel(): boolean;
      };

export interface AgentLoopStateEvent {
    readonly ownerId: string;
    readonly workspaceId: string;
    readonly sessionName: string;
    readonly state: "started" | "terminated";
}

export interface WorkspaceDeletedEvent {
    readonly ownerId: string;
    readonly workspaceId: string;
    readonly deletedFiles: boolean;
    readonly reclaimedBytes: number;
}

export type ServiceStorageQuotaState = "unlimited" | "normal" | "pressure" | "exceeded";

export interface ServiceStorageBreakdown {
    readonly filesBytes: number;
    readonly extendedBytes: number;
    readonly sessionsBytes: number;
    readonly otherBytes: number;
}

export interface ServiceStorageStatus {
    readonly state: ServiceStorageQuotaState;
    readonly quotaBytes: number | null;
    readonly usedBytes: number;
    readonly percent: number | null;
    readonly reclaimableBytes: number;
    readonly breakdown: ServiceStorageBreakdown;
    readonly measuredAt: string;
}

export interface ServiceStorageReclaimResult {
    readonly bytesBefore: number;
    readonly bytesAfter: number;
    readonly reclaimedBytes: number;
    readonly status: ServiceStorageStatus | null;
}

export interface AcpBridgePort {
    promptSession(request: PromptSessionRequest): Promise<PromptSessionReceipt>;
    appendSessionEntry(request: EntryAppendRequest): Promise<void>;
    readSessionTranscripts?(request: TranscriptReadRequest): Promise<Record<string, string>>;
    listWorkspaces?(target: PlurnkTargetCoords): Promise<readonly RemoteWorkspaceSummary[]>;
    createWorkspace?(request: CreateWorkspaceRequest): Promise<RemoteWorkspaceSummary>;
    listSessions?(request: ListSessionsRequest): Promise<readonly RemoteSessionSummary[]>;
    getStorageStatus?(
        target: PlurnkTargetCoords,
        options?: { readonly refresh?: boolean },
    ): Promise<ServiceStorageStatus | null>;
    reclaimStorage?(target: PlurnkTargetCoords): Promise<ServiceStorageReclaimResult | null>;
    connectOwner?(target: PlurnkTargetCoords): Promise<void>;
    stopOwner(ownerId: string): Promise<void>;
    stopAll(): Promise<void>;
}

export interface PlurnkAcpBridgeOptions {
    readonly getAuthToken?: (ownerId: string) => Promise<string | null>;
    readonly onReply: (reply: AgentReplyEvent) => Promise<void> | void;
    readonly onProposal?: (proposal: AgentProposalRequest) => Promise<void> | void;
    readonly onElicitation?: (elicitation: AgentElicitationRequest) => Promise<void> | void;
    readonly onLoopState?: (event: AgentLoopStateEvent) => void;
    readonly onWorkspaceDeleted?: (event: WorkspaceDeletedEvent) => Promise<void> | void;
    readonly onError?: (ownerId: string, stage: string, error: unknown) => void;
    readonly fetchImpl?: typeof globalThis.fetch;
    readonly initialReconnectMs?: number;
    readonly maxReconnectMs?: number;
}

interface BoundSession {
    readonly workspaceId: number;
    readonly workspaceName: string;
    readonly sessionId: number;
    readonly sessionName: string;
    readonly acpSessionId: string;
}

function isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === "object" && value !== null && !Array.isArray(value);
}

const CHAT_PROMPT_MESSAGE_ID_PATTERN = /^(?:chat|dm):[^:]+:[^:]+:([^:]+)$/u;

export function buildPromptMessageId(
    scope: "chat" | "dm",
    engine: string,
    roomId: string,
    messageId: string,
): string {
    return `${scope}:${encodeURIComponent(engine)}:${encodeURIComponent(roomId)}:${encodeURIComponent(messageId)}`;
}

function parsePromptReplyMessageId(rawMessageId: string): string | undefined {
    const match = CHAT_PROMPT_MESSAGE_ID_PATTERN.exec(rawMessageId.trim());
    if (match === null) return undefined;
    try {
        const decoded = decodeURIComponent(match[1]);
        return decoded.length > 0 ? decoded : undefined;
    } catch {
        return undefined;
    }
}

function isSafeHttpsUrl(rawUrl: string): boolean {
    try {
        const parsed = new URL(rawUrl);
        return parsed.protocol === "https:";
    } catch {
        return false;
    }
}

function parseSingleFieldFormSchema(
    requestedSchema: unknown,
): {
    readonly fieldName: string;
    readonly valueType: "string" | "boolean";
    readonly choices?: readonly ElicitationChoiceOption[];
} | null {
    if (!isRecord(requestedSchema) || requestedSchema.type !== "object") {
        return null;
    }
    if (!isRecord(requestedSchema.properties)) {
        return null;
    }
    const entries = Object.entries(requestedSchema.properties);
    if (entries.length !== 1) {
        return null;
    }
    const [fieldName, rawProp] = entries[0];
    if (!isRecord(rawProp)) {
        return null;
    }
    if (rawProp.type === "boolean") {
        return {
            fieldName,
            valueType: "boolean",
            choices: [
                { value: "true", title: "Yes" },
                { value: "false", title: "No" },
            ],
        };
    }
    if (rawProp.type !== "string") {
        return null;
    }
    if (Array.isArray(rawProp.oneOf) && rawProp.oneOf.length > 0) {
        const choices: ElicitationChoiceOption[] = [];
        for (const item of rawProp.oneOf) {
            if (!isRecord(item) || typeof item.const !== "string" || item.const.length === 0) {
                return null;
            }
            const title =
                typeof item.title === "string" && item.title.trim().length > 0
                    ? item.title.trim()
                    : item.const;
            const description =
                typeof item.description === "string" && item.description.trim().length > 0
                    ? item.description.trim()
                    : undefined;
            choices.push({
                value: item.const,
                title,
                ...(description !== undefined ? { description } : {}),
            });
        }
        return { fieldName, valueType: "string", choices };
    }
    if (Array.isArray(rawProp.enum) && rawProp.enum.length > 0) {
        const choices: ElicitationChoiceOption[] = [];
        for (const value of rawProp.enum) {
            if (typeof value !== "string" || value.length === 0) {
                return null;
            }
            choices.push({ value, title: value });
        }
        return { fieldName, valueType: "string", choices };
    }
    return { fieldName, valueType: "string" };
}

function parseServiceStorageStatus(raw: unknown): ServiceStorageStatus | null {
    if (!isRecord(raw) || !isRecord(raw.breakdown)) {
        return null;
    }
    const state = raw.state;
    if (
        state !== "unlimited" &&
        state !== "normal" &&
        state !== "pressure" &&
        state !== "exceeded"
    ) {
        return null;
    }
    const usedBytes = typeof raw.usedBytes === "number" ? raw.usedBytes : null;
    const quotaBytes =
        raw.quotaBytes === null
            ? null
            : typeof raw.quotaBytes === "number"
              ? raw.quotaBytes
              : undefined;
    const percent =
        raw.percent === null
            ? null
            : typeof raw.percent === "number"
              ? raw.percent
              : undefined;
    const reclaimableBytes =
        typeof raw.reclaimableBytes === "number" ? raw.reclaimableBytes : 0;
    const measuredAt =
        typeof raw.measuredAt === "string" && raw.measuredAt.length > 0
            ? raw.measuredAt
            : new Date().toISOString();
    if (usedBytes === null || quotaBytes === undefined || percent === undefined) {
        return null;
    }
    const b = raw.breakdown;
    if (
        typeof b.filesBytes !== "number" ||
        typeof b.extendedBytes !== "number" ||
        typeof b.sessionsBytes !== "number" ||
        typeof b.otherBytes !== "number"
    ) {
        return null;
    }
    return {
        state,
        quotaBytes,
        usedBytes,
        percent,
        reclaimableBytes,
        breakdown: {
            filesBytes: b.filesBytes,
            extendedBytes: b.extendedBytes,
            sessionsBytes: b.sessionsBytes,
            otherBytes: b.otherBytes,
        },
        measuredAt,
    };
}

class ServiceConnection {
    readonly #ownerId: string;
    readonly #origin: string;
    readonly #getAuthToken: (() => Promise<string | null>) | undefined;
    readonly #fetchImpl: typeof globalThis.fetch;
    readonly #onReply: PlurnkAcpBridgeOptions["onReply"];
    readonly #onProposal: PlurnkAcpBridgeOptions["onProposal"];
    readonly #onElicitation: PlurnkAcpBridgeOptions["onElicitation"];
    readonly #onLoopState: PlurnkAcpBridgeOptions["onLoopState"];
    readonly #onWorkspaceDeleted: PlurnkAcpBridgeOptions["onWorkspaceDeleted"];
    readonly #onError: PlurnkAcpBridgeOptions["onError"];
    readonly #notifications: NotificationsClient;
    readonly #stopController = new AbortController();

    readonly #workspaceIdToName = new Map<number, string>();
    readonly #sessionByKey = new Map<string, BoundSession>();
    readonly #sessionByAcpId = new Map<string, BoundSession>();
    readonly #sessionIdToName = new Map<number, string>();
    readonly #loopReplyTargets = new Map<string, string>();
    readonly #promptReplyTargets = new Map<string, string>();
    readonly #deliveredReplyIds = new Set<number>();
    readonly #deliveredReplyCoords = new Set<string>();
    readonly #urlElicitationControllers = new Map<string, AbortController>();
    readonly #ensureInFlight = new Map<string, Promise<BoundSession>>();

    #connection: ClientConnection | null = null;
    #connectInFlight: Promise<ClientConnection> | null = null;
    #catalogInFlight: Promise<void> | null = null;
    #stopped = false;

    constructor(
        ownerId: string,
        origin: string,
        getAuthToken: (() => Promise<string | null>) | undefined,
        options: PlurnkAcpBridgeOptions,
    ) {
        this.#ownerId = ownerId;
        this.#origin = origin.replace(/\/+$/u, "");
        this.#getAuthToken = getAuthToken;
        this.#fetchImpl = options.fetchImpl ?? globalThis.fetch;
        this.#onReply = options.onReply;
        this.#onProposal = options.onProposal;
        this.#onElicitation = options.onElicitation;
        this.#onLoopState = options.onLoopState;
        this.#onWorkspaceDeleted = options.onWorkspaceDeleted;
        this.#onError = options.onError;

        this.#notifications = new NotificationsClient({
            daemonOrigin: this.#origin,
            ...(this.#getAuthToken !== undefined ? { getBearerToken: this.#getAuthToken } : {}),
            fetchImpl: this.#fetchImpl,
            ...(options.initialReconnectMs !== undefined
                ? { initialReconnectMs: options.initialReconnectMs }
                : {}),
            ...(options.maxReconnectMs !== undefined
                ? { maxReconnectMs: options.maxReconnectMs }
                : {}),
            onSnapshot: (snapshot) => {
                this.#applyWatchSnapshot(snapshot);
            },
            onResync: async () => {
                await this.refreshCatalog().catch((err: unknown) => {
                    this.#onError?.(this.#ownerId, "catalog-resync", err);
                });
            },
            onEvent: async (envelope) => {
                await this.#handleNotification(envelope);
            },
            onError: (error) => {
                this.#onError?.(this.#ownerId, "notifications", error);
            },
        });
        this.#notifications.start();
    }

    get origin(): string {
        return this.#origin;
    }

    async prompt(request: PromptSessionRequest): Promise<PromptSessionReceipt> {
        await this.#notifications.waitUntilConnected(500);
        const interactive = this.#onElicitation !== undefined && request.interactive === true;
        const bound = await this.#ensureSession(
            request.workspaceId,
            request.workspacePath,
            request.sessionName,
            interactive,
        );
        const conn = await this.#getConnection();
        if (request.replyToMessageId !== undefined) {
            this.#trackPromptReply(request.messageId, request.replyToMessageId);
        }
        const promptBlocks: ContentBlock[] = [];
        if (request.text.trim().length > 0) {
            promptBlocks.push({ type: "text", text: request.text });
        }
        for (const attachment of request.attachments ?? []) {
            if (attachment.kind === "image") {
                promptBlocks.push({
                    type: "image",
                    data: Buffer.from(attachment.bytes).toString("base64"),
                    mimeType: attachment.mimeType,
                    ...(attachment.uri !== undefined ? { uri: attachment.uri } : {}),
                });
            } else if (attachment.kind === "audio" && attachment.uri === undefined) {
                // ACP AudioContent omits `uri`, causing plurnk-acp to stage extensionless `name: "audio"`.
                // URI-bearing chat audio intentionally falls through to `resource` below so `voice.ogg`
                // filename/extension and target provenance are preserved identically on MessageResource.
                promptBlocks.push({
                    type: "audio",
                    data: Buffer.from(attachment.bytes).toString("base64"),
                    mimeType: attachment.mimeType,
                });
            } else {
                const uri =
                    attachment.uri ??
                    `chat://attachment/${encodeURIComponent(attachment.name)}`;
                promptBlocks.push({
                    type: "resource",
                    resource: isTextMediaMimeType(attachment.mimeType)
                        ? {
                              uri,
                              mimeType: attachment.mimeType,
                              text: Buffer.from(attachment.bytes).toString("utf8"),
                          }
                        : {
                              uri,
                              mimeType: attachment.mimeType,
                              blob: Buffer.from(attachment.bytes).toString("base64"),
                          },
                });
            }
        }
        if (promptBlocks.length === 0) {
            promptBlocks.push({ type: "text", text: request.text });
        }
        const response = await conn.agent.request(methods.agent.session.prompt, {
            sessionId: bound.acpSessionId,
            prompt: promptBlocks,
            _meta: {
                plurnk: {
                    messageId: request.messageId,
                    actor: request.actor,
                    ...(request.proposalPolicy !== undefined
                        ? { proposalPolicy: request.proposalPolicy }
                        : {}),
                    ...(request.interactive !== undefined ? { interactive } : {}),
                    ...(request.reply !== undefined ? { reply: request.reply } : {}),
                    ...(request.wake !== undefined ? { wake: request.wake } : {}),
                },
            },
        });
        const meta =
            isRecord(response._meta) && isRecord(response._meta.plurnk)
                ? response._meta.plurnk
                : null;
        const loopId = typeof meta?.loopId === "number" ? meta.loopId : null;
        if (loopId !== null && request.replyToMessageId !== undefined) {
            this.#trackLoopReply(
                bound.workspaceName,
                bound.sessionName,
                loopId,
                request.replyToMessageId,
            );
        }
        return {
            messageId:
                typeof response.messageId === "string" && response.messageId.length > 0
                    ? response.messageId
                    : request.messageId,
            loopId,
            acpSessionId: bound.acpSessionId,
        };
    }

    async appendSessionEntry(request: EntryAppendRequest): Promise<void> {
        const bound = await this.#ensureSession(
            request.workspaceId,
            request.workspacePath,
            request.sessionName,
        );
        const conn = await this.#getConnection();
        const statement = `await plurnk.edit(${JSON.stringify({
            path: request.entryUri,
            range: "-1",
            text: request.text,
        })});\n`;
        const outcome = await conn.agent.request<{
            readonly results?: ReadonlyArray<{
                readonly status?: unknown;
                readonly problem?: { readonly detail?: unknown };
            }>;
        }>("_plurnk/action", {
            kind: "op.exec",
            workspaceId: bound.workspaceId,
            workspace: bound.workspaceName,
            session: bound.sessionName,
            params: { text: statement },
        });
        const first = Array.isArray(outcome?.results) ? outcome.results[0] : undefined;
        const status = typeof first?.status === "number" ? first.status : 0;
        if (status !== 200 && status !== 201 && status !== 304) {
            const detail =
                typeof first?.problem?.detail === "string"
                    ? first.problem.detail
                    : `status ${status || "unknown"}`;
            throw new Error(`Failed to append ${request.entryUri}: ${detail}`);
        }
    }

    async readSessionTranscripts(
        request: TranscriptReadRequest,
    ): Promise<Record<string, string>> {
        const bound = await this.#ensureSession(
            request.workspaceId,
            request.workspacePath,
            request.sessionName,
        );
        const conn = await this.#getConnection();
        const found = await conn.agent.request<{
            readonly results?: ReadonlyArray<{
                readonly status?: unknown;
                readonly results?: unknown;
            }>;
        }>("_plurnk/action", {
            kind: "op.exec",
            workspaceId: bound.workspaceId,
            workspace: bound.workspaceName,
            session: bound.sessionName,
            params: {
                text: `await plurnk.find(${JSON.stringify({ path: request.glob })});\n`,
            },
        });
        const first = Array.isArray(found?.results) ? found.results[0] : undefined;
        if (first?.status !== 200 || !Array.isArray(first.results)) {
            return {};
        }

        const paths: string[] = [];
        for (const item of first.results) {
            const candidate = Array.isArray(item) ? item[0] : item;
            if (
                isRecord(candidate) &&
                typeof candidate.path === "string" &&
                candidate.path.endsWith(".jsonl")
            ) {
                paths.push(candidate.path);
            }
        }
        paths.sort();

        const out: Record<string, string> = {};
        let remainingBytes = request.maxBytes;
        for (const target of paths) {
            if (remainingBytes <= 0) break;
            const readRes = await conn.agent.request<{
                readonly status?: unknown;
                readonly entry?: {
                    readonly channels?: Readonly<Record<string, { readonly content?: unknown }>>;
                } | null;
            }>("_plurnk/action", {
                kind: "entry.read",
                workspaceId: bound.workspaceId,
                workspace: bound.workspaceName,
                session: bound.sessionName,
                params: { target },
            });
            if (readRes?.status !== 200 || !isRecord(readRes.entry)) {
                continue;
            }
            const channels = isRecord(readRes.entry.channels) ? readRes.entry.channels : null;
            const bodyChannel =
                channels !== null && isRecord(channels.body)
                    ? channels.body
                    : channels !== null && isRecord(channels[""])
                      ? channels[""]
                      : null;
            const content = typeof bodyChannel?.content === "string" ? bodyChannel.content : null;
            if (content === null) continue;

            const size = Buffer.byteLength(content, "utf8");
            if (size <= remainingBytes) {
                const filename = target.slice(target.lastIndexOf("/") + 1);
                if (filename.length > 0) {
                    out[filename] = content;
                    remainingBytes -= size;
                }
            }
        }
        return out;
    }

    async listWorkspaces(): Promise<readonly RemoteWorkspaceSummary[]> {
        const conn = await this.#getConnection();
        const res = await conn.agent.request<{ readonly workspaces?: unknown }>("_plurnk/action", {
            kind: "workspace.list",
            params: { archived: false },
        });
        if (!Array.isArray(res?.workspaces)) {
            return [];
        }
        const out: RemoteWorkspaceSummary[] = [];
        for (const item of res.workspaces) {
            if (!isRecord(item)) continue;
            if (typeof item.id !== "number" || typeof item.name !== "string" || item.name.length === 0) {
                continue;
            }
            this.#workspaceIdToName.set(item.id, item.name);
            out.push({
                id: item.id,
                name: item.name,
                projectRoot: typeof item.projectRoot === "string" ? item.projectRoot : null,
                projectLabel: typeof item.projectLabel === "string" ? item.projectLabel : null,
            });
        }
        return out;
    }

    async createWorkspace(
        name: string,
        projectRoot?: string,
    ): Promise<RemoteWorkspaceSummary> {
        const conn = await this.#getConnection();
        const res = await conn.agent.request<{
            readonly workspaceId?: unknown;
            readonly workspaceName?: unknown;
            readonly projectRoot?: unknown;
            readonly projectLabel?: unknown;
        }>("_plurnk/action", {
            kind: "workspace.create",
            params: {
                name,
                ...(projectRoot !== undefined ? { projectRoot } : {}),
            },
        });
        if (typeof res?.workspaceId !== "number" || typeof res?.workspaceName !== "string") {
            throw new Error(`Plurnk workspace.create for ${name} returned incomplete metadata.`);
        }
        this.#workspaceIdToName.set(res.workspaceId, res.workspaceName);
        return {
            id: res.workspaceId,
            name: res.workspaceName,
            projectRoot: typeof res.projectRoot === "string" ? res.projectRoot : null,
            projectLabel: typeof res.projectLabel === "string" ? res.projectLabel : null,
        };
    }

    async listSessions(workspaceName: string): Promise<readonly RemoteSessionSummary[]> {
        const conn = await this.#getConnection();
        const res = await conn.agent.request<{ readonly sessions?: unknown }>("_plurnk/action", {
            kind: "workspace.sessions",
            workspace: workspaceName,
            params: { archived: false },
        });
        if (!Array.isArray(res?.sessions)) {
            return [];
        }
        const out: RemoteSessionSummary[] = [];
        for (const item of res.sessions) {
            if (!isRecord(item)) continue;
            if (typeof item.id !== "number" || typeof item.name !== "string" || item.name.length === 0) {
                continue;
            }
            out.push({ id: item.id, name: item.name });
        }
        return out;
    }

    async getStorageStatus(refresh?: boolean): Promise<ServiceStorageStatus | null> {
        const conn = await this.#getConnection();
        let raw: unknown;
        try {
            raw = await conn.agent.request("_plurnk/action", {
                kind: "service.storage.status",
                params: refresh !== undefined ? { refresh } : {},
            });
        } catch {
            return null;
        }
        return parseServiceStorageStatus(raw);
    }

    async reclaimStorage(): Promise<ServiceStorageReclaimResult | null> {
        const conn = await this.#getConnection();
        let raw: unknown;
        try {
            raw = await conn.agent.request("_plurnk/action", {
                kind: "service.storage.reclaim",
                params: {},
            });
        } catch {
            return null;
        }
        if (
            !isRecord(raw) ||
            typeof raw.bytesBefore !== "number" ||
            typeof raw.bytesAfter !== "number" ||
            typeof raw.reclaimedBytes !== "number"
        ) {
            return null;
        }
        return {
            bytesBefore: raw.bytesBefore,
            bytesAfter: raw.bytesAfter,
            reclaimedBytes: raw.reclaimedBytes,
            status: parseServiceStorageStatus(raw.status),
        };
    }

    async connect(): Promise<void> {
        await this.#notifications.waitUntilConnected(500);
        await this.#getConnection();
    }

    async refreshCatalog(): Promise<void> {
        if (this.#catalogInFlight !== null) {
            return await this.#catalogInFlight;
        }
        const task = this.#loadCatalog().finally(() => {
            this.#catalogInFlight = null;
        });
        this.#catalogInFlight = task;
        return await task;
    }

    async stop(): Promise<void> {
        this.#stopped = true;
        this.#stopController.abort();
        await this.#notifications.stop();
        const conn = this.#connection;
        this.#connection = null;
        this.#connectInFlight = null;
        if (conn !== null) {
            conn.close();
            await conn.closed.catch(() => undefined);
        }
        this.#loopReplyTargets.clear();
        this.#deliveredReplyIds.clear();
    }

    async #loadCatalog(): Promise<void> {
        const conn = await this.#getConnection();
        const listed = await conn.agent.request(methods.agent.session.list, {});
        const meta =
            isRecord(listed._meta) && isRecord(listed._meta.plurnk) ? listed._meta.plurnk : null;
        if (meta !== null && Array.isArray(meta.workspaces)) {
            for (const ws of meta.workspaces) {
                if (isRecord(ws) && typeof ws.id === "number" && typeof ws.name === "string") {
                    this.#workspaceIdToName.set(ws.id, ws.name);
                }
            }
        }
        for (const info of listed.sessions) {
            const sessionMeta =
                isRecord(info._meta) && isRecord(info._meta.plurnk) ? info._meta.plurnk : null;
            if (sessionMeta === null) continue;
            if (
                typeof sessionMeta.workspaceId === "number" &&
                typeof sessionMeta.workspaceName === "string" &&
                typeof sessionMeta.sessionId === "number" &&
                typeof sessionMeta.sessionName === "string"
            ) {
                this.#recordSession({
                    workspaceId: sessionMeta.workspaceId,
                    workspaceName: sessionMeta.workspaceName,
                    sessionId: sessionMeta.sessionId,
                    sessionName: sessionMeta.sessionName,
                    acpSessionId: info.sessionId,
                });
            }
        }
    }

    async #ensureSession(
        workspaceName: string,
        workspacePath: string | undefined,
        sessionName: string,
        interactive = false,
    ): Promise<BoundSession> {
        const key = `${workspaceName}#${sessionName}`;
        const existing = this.#sessionByKey.get(key);
        if (existing !== undefined) {
            return existing;
        }
        const pending = this.#ensureInFlight.get(key);
        if (pending !== undefined) {
            return await pending;
        }
        const task = this.#createOrBindSession(
            workspaceName,
            workspacePath,
            sessionName,
            interactive,
        ).finally(() => {
            this.#ensureInFlight.delete(key);
        });
        this.#ensureInFlight.set(key, task);
        return await task;
    }

    async #createOrBindSession(
        workspaceName: string,
        workspacePath: string | undefined,
        sessionName: string,
        interactive: boolean,
    ): Promise<BoundSession> {
        const conn = await this.#getConnection();
        const created = await conn.agent.request(methods.agent.session.new, {
            cwd: workspacePath ?? "/",
            _meta: {
                plurnk: {
                    workspaceName,
                    sessionName,
                    ...(workspacePath !== undefined ? { projectRoot: workspacePath } : {}),
                    interactive,
                },
            },
        });
        const meta =
            isRecord(created._meta) && isRecord(created._meta.plurnk) ? created._meta.plurnk : null;
        const workspaceMeta = meta !== null && isRecord(meta.workspace) ? meta.workspace : null;
        const sessionMeta = meta !== null && isRecord(meta.session) ? meta.session : null;

        const hashIdx = created.sessionId.indexOf("#");
        const parsedWsId = hashIdx > 0 ? Number(created.sessionId.slice(0, hashIdx)) : Number.NaN;
        const workspaceId =
            typeof workspaceMeta?.id === "number"
                ? workspaceMeta.id
                : Number.isSafeInteger(parsedWsId) && parsedWsId > 0
                  ? parsedWsId
                  : null;
        const resolvedWorkspaceName =
            typeof workspaceMeta?.name === "string" && workspaceMeta.name.length > 0
                ? workspaceMeta.name
                : workspaceName;
        const sessionId =
            typeof sessionMeta?.id === "number"
                ? sessionMeta.id
                : typeof meta?.sessionId === "number"
                  ? meta.sessionId
                  : null;
        const resolvedSessionName =
            typeof sessionMeta?.name === "string" && sessionMeta.name.length > 0
                ? sessionMeta.name
                : sessionName;

        if (workspaceId === null || sessionId === null) {
            throw new Error(
                `Plurnk session/new response for ${workspaceName}#${sessionName} omitted workspace/session IDs.`,
            );
        }

        const bound: BoundSession = {
            workspaceId,
            workspaceName: resolvedWorkspaceName,
            sessionId,
            sessionName: resolvedSessionName,
            acpSessionId: created.sessionId,
        };
        this.#recordSession(bound);
        return bound;
    }

    async #getConnection(): Promise<ClientConnection> {
        if (this.#stopped) {
            throw new Error(`PlurnkAcpBridge for ${this.#ownerId} has been stopped.`);
        }
        if (this.#connection !== null && !this.#connection.signal.aborted) {
            return this.#connection;
        }
        if (this.#connectInFlight !== null) {
            return await this.#connectInFlight;
        }
        const task = this.#openConnection().finally(() => {
            this.#connectInFlight = null;
        });
        this.#connectInFlight = task;
        return await task;
    }

    async #openConnection(): Promise<ClientConnection> {
        const authenticatedFetch: typeof globalThis.fetch = async (input, init) => {
            const bearerToken =
                this.#getAuthToken !== undefined ? await this.#getAuthToken() : null;
            if (bearerToken === null || bearerToken.length === 0) {
                return await this.#fetchImpl(input, init);
            }
            const headers = new Headers(init?.headers);
            headers.set("Authorization", `Bearer ${bearerToken}`);
            return await this.#fetchImpl(input, { ...init, headers });
        };

        const stream = createHttpStream(`${this.#origin}/acp`, {
            fetch: authenticatedFetch,
            cookies: "omit",
        });

        const app = createAcpClient().onConnect((conn) => {
            void conn.agent.request(methods.agent.initialize, {
                protocolVersion: PROTOCOL_VERSION,
                info: { name: "plurnkbot", version: "0.1.0" },
                capabilities:
                    this.#onElicitation !== undefined
                        ? { elicitation: { form: {}, url: {} } }
                        : {},
            });
        });

        app.onNotification(methods.client.session.update, async ({ params }) => {
            await this.#handleSessionUpdate(params);
        });

        // Race session/requestPermission natively alongside plurnk-web via plurnk-acp's GateTracker.
        if (this.#onProposal !== undefined) {
            const onProposal = this.#onProposal;
            app.onRequest(
                methods.client.session.requestPermission,
                async ({ params, signal }): Promise<RequestPermissionResponse> => {
                    const allowOption = params.options.find((opt) => opt.kind === "allow_once");
                    const rejectOption = params.options.find((opt) => opt.kind === "reject_once");
                    if (allowOption === undefined || rejectOption === undefined) {
                        throw RequestError.methodNotFound(methods.client.session.requestPermission);
                    }

                    const resolvedSession = await this.#resolveSessionFromAcpId(params.sessionId);
                    if (resolvedSession === null) {
                        throw RequestError.methodNotFound(methods.client.session.requestPermission);
                    }

                    const plurnkMeta =
                        isRecord(params._meta) && isRecord(params._meta.plurnk)
                            ? params._meta.plurnk
                            : null;
                    const proposalMeta =
                        plurnkMeta !== null && isRecord(plurnkMeta.proposal)
                            ? plurnkMeta.proposal
                            : null;
                    const op = typeof proposalMeta?.op === "string" ? proposalMeta.op : null;
                    const logEntryId =
                        typeof proposalMeta?.logEntryId === "number"
                            ? proposalMeta.logEntryId
                            : null;
                    const loopId =
                        typeof proposalMeta?.loopId === "number" ? proposalMeta.loopId : null;
                    let target: string | null = null;
                    if (proposalMeta !== null && isRecord(proposalMeta.target)) {
                        if (typeof proposalMeta.target.pathname === "string") {
                            target = proposalMeta.target.pathname;
                        } else if (typeof proposalMeta.target.scheme === "string") {
                            target = proposalMeta.target.scheme;
                        }
                    } else if (
                        proposalMeta !== null &&
                        isRecord(proposalMeta.attrs) &&
                        typeof proposalMeta.attrs.path === "string"
                    ) {
                        target = proposalMeta.attrs.path;
                    }

                    const replyToMessageId =
                        loopId !== null
                            ? this.#loopReplyTargets.get(
                                  `${resolvedSession.workspaceName}#${resolvedSession.sessionName}:${loopId}`,
                              )
                            : undefined;

                    const combined = new AbortController();
                    const abortCombined = (): void => {
                        if (!combined.signal.aborted) {
                            combined.abort();
                        }
                    };
                    if (signal.aborted || this.#stopController.signal.aborted) {
                        throw RequestError.methodNotFound(methods.client.session.requestPermission);
                    }
                    signal.addEventListener("abort", abortCombined, { once: true });
                    this.#stopController.signal.addEventListener("abort", abortCombined, {
                        once: true,
                    });

                    const requestId = randomBytes(12).toString("base64url");
                    return await new Promise<RequestPermissionResponse>((resolvePromise, rejectPromise) => {
                        let settled = false;
                        const cleanup = (): void => {
                            signal.removeEventListener("abort", abortCombined);
                            this.#stopController.signal.removeEventListener("abort", abortCombined);
                            combined.signal.removeEventListener("abort", onAbort);
                        };
                        const onAbort = (): void => {
                            if (settled) return;
                            settled = true;
                            cleanup();
                            rejectPromise(
                                RequestError.methodNotFound(
                                    methods.client.session.requestPermission,
                                ),
                            );
                        };
                        combined.signal.addEventListener("abort", onAbort, { once: true });

                        const proposal: AgentProposalRequest = {
                            requestId,
                            ownerId: this.#ownerId,
                            workspaceId: resolvedSession.workspaceName,
                            sessionName: resolvedSession.sessionName,
                            title:
                                typeof params.title === "string" && params.title.trim().length > 0
                                    ? params.title.trim()
                                    : (op ?? "Pending action"),
                            description:
                                typeof params.description === "string"
                                    ? params.description.trim()
                                    : "",
                            op,
                            target,
                            logEntryId,
                            ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                            signal: combined.signal,
                            resolve: (decision: "allow" | "reject"): boolean => {
                                if (settled || combined.signal.aborted) return false;
                                settled = true;
                                cleanup();
                                resolvePromise({
                                    outcome: {
                                        outcome: "selected",
                                        optionId:
                                            decision === "allow"
                                                ? allowOption.optionId
                                                : rejectOption.optionId,
                                    },
                                });
                                return true;
                            },
                        };

                        void Promise.resolve(onProposal(proposal)).catch((error: unknown) => {
                            this.#onError?.(this.#ownerId, "proposal-delivery", error);
                            if (settled) return;
                            settled = true;
                            cleanup();
                            // Never auto-reject on delivery error; leave the gate open in plurnk-web.
                            rejectPromise(
                                RequestError.methodNotFound(
                                    methods.client.session.requestPermission,
                                ),
                            );
                        });
                    });
                },
            );
        }

        // Race elicitation/create (plurnk.question form + MCP OAuth url) alongside plurnk-web.
        if (this.#onElicitation !== undefined) {
            const onElicitation = this.#onElicitation;
            app.onNotification(methods.client.elicitation.complete, ({ params }) => {
                if (typeof params.elicitationId === "string" && params.elicitationId.length > 0) {
                    const ctrl = this.#urlElicitationControllers.get(params.elicitationId);
                    if (ctrl !== undefined) {
                        this.#urlElicitationControllers.delete(params.elicitationId);
                        if (!ctrl.signal.aborted) {
                            ctrl.abort();
                        }
                    }
                }
            });
            app.onRequest(
                methods.client.elicitation.create,
                async ({ params, signal }): Promise<CreateElicitationResponse> => {
                    const sessionId =
                        "sessionId" in params && typeof params.sessionId === "string"
                            ? params.sessionId
                            : null;
                    if (sessionId === null) {
                        throw RequestError.methodNotFound(methods.client.elicitation.create);
                    }
                    const resolvedSession = await this.#resolveSessionFromAcpId(sessionId);
                    if (resolvedSession === null) {
                        throw RequestError.methodNotFound(methods.client.elicitation.create);
                    }

                    const message =
                        typeof params.message === "string" && params.message.trim().length > 0
                            ? params.message.trim()
                            : "Input requested";

                    const combined = new AbortController();
                    const abortCombined = (): void => {
                        if (!combined.signal.aborted) {
                            combined.abort();
                        }
                    };
                    if (signal.aborted || this.#stopController.signal.aborted) {
                        throw RequestError.methodNotFound(methods.client.elicitation.create);
                    }
                    signal.addEventListener("abort", abortCombined, { once: true });
                    this.#stopController.signal.addEventListener("abort", abortCombined, {
                        once: true,
                    });

                    const requestId = randomBytes(12).toString("base64url");

                    if (params.mode === "url") {
                        const rawUrl = typeof params.url === "string" ? params.url.trim() : "";
                        const elicitationId =
                            typeof params.elicitationId === "string" &&
                            params.elicitationId.trim().length > 0
                                ? params.elicitationId.trim()
                                : requestId;
                        if (!isSafeHttpsUrl(rawUrl)) {
                            signal.removeEventListener("abort", abortCombined);
                            this.#stopController.signal.removeEventListener("abort", abortCombined);
                            throw RequestError.methodNotFound(methods.client.elicitation.create);
                        }
                        this.#urlElicitationControllers.set(elicitationId, combined);

                        return await new Promise<CreateElicitationResponse>(
                            (resolvePromise, rejectPromise) => {
                                let settled = false;
                                const cleanup = (): void => {
                                    if (
                                        this.#urlElicitationControllers.get(elicitationId) ===
                                        combined
                                    ) {
                                        this.#urlElicitationControllers.delete(elicitationId);
                                    }
                                    signal.removeEventListener("abort", abortCombined);
                                    this.#stopController.signal.removeEventListener(
                                        "abort",
                                        abortCombined,
                                    );
                                    combined.signal.removeEventListener("abort", onAbort);
                                };
                                const onAbort = (): void => {
                                    if (settled) return;
                                    settled = true;
                                    cleanup();
                                    rejectPromise(
                                        RequestError.methodNotFound(
                                            methods.client.elicitation.create,
                                        ),
                                    );
                                };
                                combined.signal.addEventListener("abort", onAbort, { once: true });

                                const elicitation: AgentElicitationRequest = {
                                    kind: "url",
                                    requestId,
                                    ownerId: this.#ownerId,
                                    workspaceId: resolvedSession.workspaceName,
                                    sessionName: resolvedSession.sessionName,
                                    elicitationId,
                                    message,
                                    url: rawUrl,
                                    signal: combined.signal,
                                    accept: (): boolean => {
                                        if (settled || combined.signal.aborted) return false;
                                        settled = true;
                                        cleanup();
                                        resolvePromise({ action: "accept" });
                                        return true;
                                    },
                                    decline: (): boolean => {
                                        if (settled || combined.signal.aborted) return false;
                                        settled = true;
                                        cleanup();
                                        resolvePromise({ action: "decline" });
                                        return true;
                                    },
                                    cancel: (): boolean => {
                                        if (settled || combined.signal.aborted) return false;
                                        settled = true;
                                        cleanup();
                                        resolvePromise({ action: "cancel" });
                                        return true;
                                    },
                                };

                                void Promise.resolve(onElicitation(elicitation)).catch(
                                    (error: unknown) => {
                                        this.#onError?.(
                                            this.#ownerId,
                                            "elicitation-delivery",
                                            error,
                                        );
                                        if (settled) return;
                                        settled = true;
                                        cleanup();
                                        rejectPromise(
                                            RequestError.methodNotFound(
                                                methods.client.elicitation.create,
                                            ),
                                        );
                                    },
                                );
                            },
                        );
                    }

                    const parsedForm =
                        params.mode === "form"
                            ? parseSingleFieldFormSchema(params.requestedSchema)
                            : null;
                    if (parsedForm === null) {
                        signal.removeEventListener("abort", abortCombined);
                        this.#stopController.signal.removeEventListener("abort", abortCombined);
                        throw RequestError.methodNotFound(methods.client.elicitation.create);
                    }

                    const plurnkMeta =
                        isRecord(params._meta) && isRecord(params._meta.plurnk)
                            ? params._meta.plurnk
                            : null;
                    const interactionMeta =
                        plurnkMeta !== null && isRecord(plurnkMeta.interaction)
                            ? plurnkMeta.interaction
                            : null;
                    const loopId =
                        typeof interactionMeta?.loopId === "number" ? interactionMeta.loopId : null;
                    const replyToMessageId =
                        loopId !== null
                            ? this.#loopReplyTargets.get(
                                  `${resolvedSession.workspaceName}#${resolvedSession.sessionName}:${loopId}`,
                              )
                            : undefined;

                    return await new Promise<CreateElicitationResponse>(
                        (resolvePromise, rejectPromise) => {
                            let settled = false;
                            const cleanup = (): void => {
                                signal.removeEventListener("abort", abortCombined);
                                this.#stopController.signal.removeEventListener(
                                    "abort",
                                    abortCombined,
                                );
                                combined.signal.removeEventListener("abort", onAbort);
                            };
                            const onAbort = (): void => {
                                if (settled) return;
                                settled = true;
                                cleanup();
                                rejectPromise(
                                    RequestError.methodNotFound(methods.client.elicitation.create),
                                );
                            };
                            combined.signal.addEventListener("abort", onAbort, { once: true });

                            const elicitation: AgentElicitationRequest = {
                                kind: "form",
                                requestId,
                                ownerId: this.#ownerId,
                                workspaceId: resolvedSession.workspaceName,
                                sessionName: resolvedSession.sessionName,
                                message,
                                fieldName: parsedForm.fieldName,
                                valueType: parsedForm.valueType,
                                ...(parsedForm.choices !== undefined
                                    ? { choices: parsedForm.choices }
                                    : {}),
                                ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                                signal: combined.signal,
                                accept: (
                                    content: Readonly<Record<string, ElicitationContentValue>>,
                                ): boolean => {
                                    if (settled || combined.signal.aborted) return false;
                                    settled = true;
                                    cleanup();
                                    resolvePromise({ action: "accept", content: { ...content } });
                                    return true;
                                },
                                decline: (): boolean => {
                                    if (settled || combined.signal.aborted) return false;
                                    settled = true;
                                    cleanup();
                                    resolvePromise({ action: "decline" });
                                    return true;
                                },
                                cancel: (): boolean => {
                                    if (settled || combined.signal.aborted) return false;
                                    settled = true;
                                    cleanup();
                                    resolvePromise({ action: "cancel" });
                                    return true;
                                },
                            };

                            void Promise.resolve(onElicitation(elicitation)).catch(
                                (error: unknown) => {
                                    this.#onError?.(this.#ownerId, "elicitation-delivery", error);
                                    if (settled) return;
                                    settled = true;
                                    cleanup();
                                    rejectPromise(
                                        RequestError.methodNotFound(
                                            methods.client.elicitation.create,
                                        ),
                                    );
                                },
                            );
                        },
                    );
                },
            );
        }

        const conn = app.connect(stream);
        try {
            await conn.initialized;
        } catch (error) {
            conn.close();
            throw error;
        }
        if (this.#stopped) {
            conn.close();
            throw new Error(`PlurnkAcpBridge for ${this.#ownerId} stopped during initialization.`);
        }
        this.#connection = conn;
        void conn.closed.finally(() => {
            if (this.#connection === conn) {
                this.#connection = null;
            }
        });
        return conn;
    }

    #applyWatchSnapshot(snapshot: NotificationsSnapshotPayload): void {
        for (const ws of snapshot.workspaces) {
            if (ws.name.length > 0) {
                this.#renameWorkspace(ws.id, ws.name);
            }
        }
        for (const session of snapshot.sessions) {
            const workspaceName = this.#workspaceIdToName.get(session.workspaceId);
            if (workspaceName === undefined || session.name.length === 0) {
                continue;
            }
            this.#recordSession({
                workspaceId: session.workspaceId,
                workspaceName,
                sessionId: session.id,
                sessionName: session.name,
                acpSessionId: `${session.workspaceId}#${session.name}`,
            });
        }
    }

    #renameWorkspace(workspaceId: number, newName: string): void {
        const previousName = this.#workspaceIdToName.get(workspaceId);
        this.#workspaceIdToName.set(workspaceId, newName);
        if (previousName === undefined || previousName === newName) {
            return;
        }
        const rekeyed: BoundSession[] = [];
        for (const [key, bound] of this.#sessionByKey) {
            if (bound.workspaceId === workspaceId) {
                this.#sessionByKey.delete(key);
                rekeyed.push({
                    ...bound,
                    workspaceName: newName,
                });
            }
        }
        for (const bound of rekeyed) {
            this.#recordSession(bound);
        }
        const oldPrefix = `${previousName}#`;
        const loopUpdates: Array<readonly [string, string, string]> = [];
        for (const [key, replyToMessageId] of this.#loopReplyTargets) {
            if (key.startsWith(oldPrefix)) {
                loopUpdates.push([key, `${newName}#${key.slice(oldPrefix.length)}`, replyToMessageId]);
            }
        }
        for (const [oldKey, newKey, replyToMessageId] of loopUpdates) {
            this.#loopReplyTargets.delete(oldKey);
            this.#loopReplyTargets.set(newKey, replyToMessageId);
        }
    }

    #evictWorkspace(workspaceId: number): string | null {
        const previousName = this.#workspaceIdToName.get(workspaceId) ?? null;
        this.#workspaceIdToName.delete(workspaceId);
        for (const [key, bound] of this.#sessionByKey) {
            if (bound.workspaceId === workspaceId) {
                this.#sessionByKey.delete(key);
                this.#sessionByAcpId.delete(bound.acpSessionId);
                this.#sessionIdToName.delete(bound.sessionId);
            }
        }
        if (previousName !== null) {
            const prefix = `${previousName}#`;
            for (const key of this.#loopReplyTargets.keys()) {
                if (key.startsWith(prefix)) {
                    this.#loopReplyTargets.delete(key);
                }
            }
        }
        return previousName;
    }

    async #handleNotification(envelope: DaemonNotificationEnvelope): Promise<void> {
        if (envelope.event === "workspace/created" && isRecord(envelope.data)) {
            if (
                typeof envelope.data.id === "number" &&
                typeof envelope.data.name === "string" &&
                envelope.data.name.length > 0
            ) {
                this.#renameWorkspace(envelope.data.id, envelope.data.name);
            }
            return;
        }

        if (envelope.event === "workspace/renamed" && isRecord(envelope.data)) {
            if (
                typeof envelope.data.id === "number" &&
                typeof envelope.data.name === "string" &&
                envelope.data.name.length > 0
            ) {
                this.#renameWorkspace(envelope.data.id, envelope.data.name);
            }
            return;
        }

        if (envelope.event === "workspace/deleted" && isRecord(envelope.data)) {
            const numericId =
                typeof envelope.data.id === "number" ? envelope.data.id : envelope.workspaceId;
            if (numericId === null) return;
            const workspaceName = this.#evictWorkspace(numericId);
            if (workspaceName !== null && this.#onWorkspaceDeleted !== undefined) {
                try {
                    await this.#onWorkspaceDeleted({
                        ownerId: this.#ownerId,
                        workspaceId: workspaceName,
                        deletedFiles: envelope.data.deletedFiles === true,
                        reclaimedBytes:
                            typeof envelope.data.reclaimedBytes === "number"
                                ? envelope.data.reclaimedBytes
                                : 0,
                    });
                } catch (error) {
                    this.#onError?.(this.#ownerId, "workspace-deleted", error);
                }
            }
            return;
        }

        if (envelope.event === "session/created" && isRecord(envelope.data)) {
            if (
                typeof envelope.data.workspaceId === "number" &&
                typeof envelope.data.id === "number" &&
                typeof envelope.data.name === "string" &&
                envelope.data.name.length > 0
            ) {
                const workspaceName =
                    typeof envelope.data.workspaceName === "string" &&
                    envelope.data.workspaceName.length > 0
                        ? envelope.data.workspaceName
                        : this.#workspaceIdToName.get(envelope.data.workspaceId);
                if (workspaceName !== undefined) {
                    this.#recordSession({
                        workspaceId: envelope.data.workspaceId,
                        workspaceName,
                        sessionId: envelope.data.id,
                        sessionName: envelope.data.name,
                        acpSessionId: `${envelope.data.workspaceId}#${envelope.data.name}`,
                    });
                }
            }
            return;
        }

        if (envelope.workspaceId === null) return;

        if (envelope.event === "session/replied") {
            const replied = parseSessionReplied(envelope.data);
            if (replied === null) return;

            let workspaceName = this.#workspaceIdToName.get(envelope.workspaceId);
            let sessionName = this.#sessionIdToName.get(replied.sessionId);
            if (workspaceName === undefined || sessionName === undefined) {
                await this.refreshCatalog().catch(() => undefined);
                workspaceName = this.#workspaceIdToName.get(envelope.workspaceId);
                sessionName = this.#sessionIdToName.get(replied.sessionId);
            }
            if (workspaceName === undefined || sessionName === undefined) return;

            const coordKey =
                replied.reply.coordinate.length > 0
                    ? `${workspaceName}#${sessionName}:${replied.reply.coordinate}`
                    : null;
            if (this.#hasDeliveredReply(replied.reply.id, coordKey)) return;

            let text = replied.reply.excerpt;
            let op: "send" | "done" | "fail" = replied.reply.completion === 499 ? "fail" : "done";
            if (replied.reply.continued) {
                const full = await this.#readFullReply(
                    envelope.workspaceId,
                    workspaceName,
                    sessionName,
                    replied,
                );
                if (full !== null) {
                    text = full.text;
                    op = full.op;
                }
            }
            if (text.trim().length === 0) return;
            if (this.#hasDeliveredReply(replied.reply.id, coordKey)) return;
            this.#rememberDeliveredReply(replied.reply.id, coordKey);

            const replyKey = `${workspaceName}#${sessionName}:${replied.loopId}`;
            const replyToMessageId = this.#loopReplyTargets.get(replyKey);
            try {
                await this.#onReply({
                    ownerId: this.#ownerId,
                    workspaceId: workspaceName,
                    sessionName,
                    text,
                    op,
                    ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                });
            } catch (error) {
                this.#onError?.(this.#ownerId, "reply-delivery", error);
            }
            return;
        }

        if (
            (envelope.event === "loop/started" || envelope.event === "loop/terminated") &&
            isRecord(envelope.data)
        ) {
            const numericSessionId =
                typeof envelope.data.sessionId === "number"
                    ? envelope.data.sessionId
                    : envelope.sessionId;
            let workspaceName = this.#workspaceIdToName.get(envelope.workspaceId);
            let rawSessionName =
                typeof envelope.data.sessionName === "string" && envelope.data.sessionName.length > 0
                    ? envelope.data.sessionName
                    : numericSessionId !== null
                      ? this.#sessionIdToName.get(numericSessionId)
                      : undefined;
            if (workspaceName === undefined || rawSessionName === undefined) {
                await this.refreshCatalog().catch(() => undefined);
                workspaceName = this.#workspaceIdToName.get(envelope.workspaceId);
                if (rawSessionName === undefined && numericSessionId !== null) {
                    rawSessionName = this.#sessionIdToName.get(numericSessionId);
                }
            }
            if (workspaceName !== undefined && rawSessionName !== undefined) {
                this.#onLoopState?.({
                    ownerId: this.#ownerId,
                    workspaceId: workspaceName,
                    sessionName: rawSessionName,
                    state: envelope.event === "loop/started" ? "started" : "terminated",
                });
            }
            if (
                envelope.event === "loop/terminated" &&
                typeof envelope.data.loopId === "number" &&
                workspaceName !== undefined
            ) {
                const suffix = `:${envelope.data.loopId}`;
                for (const key of this.#loopReplyTargets.keys()) {
                    if (key.startsWith(`${workspaceName}#`) && key.endsWith(suffix)) {
                        this.#loopReplyTargets.delete(key);
                    }
                }
            }
        }
    }

    async #readFullReply(
        workspaceId: number,
        workspaceName: string,
        sessionName: string,
        replied: SessionRepliedPayload,
    ): Promise<{ readonly op: "send" | "done" | "fail"; readonly text: string } | null> {
        try {
            const conn = await this.#getConnection();
            const coord = parseLogCoordinate(replied.reply.coordinate);
            const params: Record<string, number> =
                coord !== null
                    ? {
                          loopSeq: coord.loopSeq,
                          turnSeq: coord.turnSeq,
                          sequence: coord.sequence,
                          limit: 1,
                      }
                    : {
                          loopId: replied.loopId,
                          limit: 50,
                      };
            const res = await conn.agent.request<{ readonly entries?: unknown }>(
                "_plurnk/action",
                {
                    kind: "log.read",
                    workspaceId,
                    workspace: workspaceName,
                    session: sessionName,
                    params,
                },
            );
            if (!Array.isArray(res?.entries)) {
                return null;
            }
            const exact = res.entries.find(
                (item) => isRecord(item) && item.id === replied.reply.id,
            );
            const chosen = exact ?? (coord !== null ? res.entries[0] : undefined);
            return extractLogEntryReply(chosen);
        } catch (error) {
            this.#onError?.(this.#ownerId, "reply-read", error);
            return null;
        }
    }

    async #handleSessionUpdate(params: UpdateSessionNotification): Promise<void> {
        const update = params.update;
        if (update.sessionUpdate !== "agent_message_chunk") {
            return;
        }
        if (
            !isRecord(update.content) ||
            update.content.type !== "text" ||
            typeof update.content.text !== "string"
        ) {
            return;
        }
        const text = update.content.text;
        if (text.trim().length === 0) {
            return;
        }
        const plurnkMeta =
            isRecord(update._meta) && isRecord(update._meta.plurnk) ? update._meta.plurnk : null;
        if (plurnkMeta !== null && plurnkMeta.state === "proposed") {
            return;
        }
        // SessionTranslator also emits agent_message_chunk for bodied `wait` rows;
        // deliver only explicit speech operations (send / done / fail).
        let op: "send" | "done" | "fail" = "done";
        if (plurnkMeta !== null && plurnkMeta.op !== undefined) {
            if (
                plurnkMeta.op !== "send" &&
                plurnkMeta.op !== "done" &&
                plurnkMeta.op !== "fail"
            ) {
                return;
            }
            op = plurnkMeta.op;
        }

        const resolvedSession = await this.#resolveSessionFromAcpId(params.sessionId);
        if (resolvedSession === null) {
            return;
        }
        const { workspaceName, sessionName } = resolvedSession;
        const entryId =
            plurnkMeta !== null &&
            typeof plurnkMeta.id === "number" &&
            Number.isSafeInteger(plurnkMeta.id)
                ? plurnkMeta.id
                : null;
        const coordinate =
            plurnkMeta !== null &&
            typeof plurnkMeta.coordinate === "string" &&
            plurnkMeta.coordinate.length > 0
                ? plurnkMeta.coordinate
                : typeof update.messageId === "string" && update.messageId.length > 0
                  ? update.messageId
                  : null;
        const coordKey =
            coordinate !== null ? `${workspaceName}#${sessionName}:${coordinate}` : null;
        if (this.#hasDeliveredReply(entryId, coordKey)) {
            return;
        }
        this.#rememberDeliveredReply(entryId, coordKey);

        const loopId =
            plurnkMeta !== null &&
            typeof plurnkMeta.loopId === "number" &&
            Number.isSafeInteger(plurnkMeta.loopId)
                ? plurnkMeta.loopId
                : null;
        const replyToMessageId = this.#resolveReplyTarget(
            workspaceName,
            sessionName,
            loopId,
            plurnkMeta,
        );
        try {
            await this.#onReply({
                ownerId: this.#ownerId,
                workspaceId: workspaceName,
                sessionName,
                text,
                op,
                ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
            });
        } catch (error) {
            this.#onError?.(this.#ownerId, "reply-delivery", error);
        }
    }

    #resolveReplyTarget(
        workspaceName: string,
        sessionName: string,
        loopId: number | null,
        plurnkMeta: Record<string, unknown> | null,
    ): string | undefined {
        const candidates: string[] = [];
        if (plurnkMeta !== null) {
            if (Array.isArray(plurnkMeta.repliedToMessageIds)) {
                for (const item of plurnkMeta.repliedToMessageIds) {
                    if (typeof item === "string" && item.length > 0) {
                        candidates.push(item);
                    }
                }
            }
            if (typeof plurnkMeta.inReplyTo === "string" && plurnkMeta.inReplyTo.length > 0) {
                candidates.push(plurnkMeta.inReplyTo);
            }
        }
        for (const msgId of candidates) {
            const mapped = this.#promptReplyTargets.get(msgId);
            if (mapped !== undefined) {
                return mapped;
            }
            const parsed = parsePromptReplyMessageId(msgId);
            if (parsed !== undefined) {
                return parsed;
            }
        }
        if (loopId !== null) {
            return this.#loopReplyTargets.get(`${workspaceName}#${sessionName}:${loopId}`);
        }
        return undefined;
    }

    #hasDeliveredReply(replyId: number | null, coordKey: string | null): boolean {
        if (replyId !== null && this.#deliveredReplyIds.has(replyId)) {
            return true;
        }
        if (coordKey !== null && this.#deliveredReplyCoords.has(coordKey)) {
            return true;
        }
        return false;
    }

    #rememberDeliveredReply(replyId: number | null, coordKey: string | null): void {
        if (replyId !== null) {
            this.#deliveredReplyIds.delete(replyId);
            this.#deliveredReplyIds.add(replyId);
            if (this.#deliveredReplyIds.size > MAX_DELIVERED_REPLIES_PER_TARGET) {
                const oldest = this.#deliveredReplyIds.values().next().value;
                if (oldest !== undefined) {
                    this.#deliveredReplyIds.delete(oldest);
                }
            }
        }
        if (coordKey !== null) {
            this.#deliveredReplyCoords.delete(coordKey);
            this.#deliveredReplyCoords.add(coordKey);
            if (this.#deliveredReplyCoords.size > MAX_DELIVERED_REPLIES_PER_TARGET) {
                const oldest = this.#deliveredReplyCoords.values().next().value;
                if (oldest !== undefined) {
                    this.#deliveredReplyCoords.delete(oldest);
                }
            }
        }
    }

    #trackPromptReply(messageId: string, replyToMessageId: string): void {
        this.#promptReplyTargets.delete(messageId);
        this.#promptReplyTargets.set(messageId, replyToMessageId);
        if (this.#promptReplyTargets.size > MAX_DELIVERED_REPLIES_PER_TARGET) {
            const oldest = this.#promptReplyTargets.keys().next().value;
            if (oldest !== undefined) {
                this.#promptReplyTargets.delete(oldest);
            }
        }
    }

    async #resolveSessionFromAcpId(
        acpSessionId: string,
    ): Promise<{ readonly workspaceName: string; readonly sessionName: string } | null> {
        const direct = this.#sessionByAcpId.get(acpSessionId);
        if (direct !== undefined) {
            return { workspaceName: direct.workspaceName, sessionName: direct.sessionName };
        }
        const hashIdx = acpSessionId.indexOf("#");
        if (hashIdx <= 0 || hashIdx >= acpSessionId.length - 1) {
            return null;
        }
        const wsIdNum = Number(acpSessionId.slice(0, hashIdx));
        const sessionName = acpSessionId.slice(hashIdx + 1);
        if (!Number.isSafeInteger(wsIdNum) || wsIdNum <= 0) {
            return null;
        }
        let workspaceName = this.#workspaceIdToName.get(wsIdNum);
        if (workspaceName === undefined) {
            await this.refreshCatalog().catch(() => undefined);
            workspaceName = this.#workspaceIdToName.get(wsIdNum);
        }
        if (workspaceName === undefined) {
            return null;
        }
        return { workspaceName, sessionName };
    }

    #recordSession(bound: BoundSession): void {
        this.#workspaceIdToName.set(bound.workspaceId, bound.workspaceName);
        this.#sessionByKey.set(`${bound.workspaceName}#${bound.sessionName}`, bound);
        this.#sessionByAcpId.set(bound.acpSessionId, bound);
        this.#sessionIdToName.set(bound.sessionId, bound.sessionName);
    }

    #trackLoopReply(
        workspaceName: string,
        sessionName: string,
        loopId: number,
        replyToMessageId: string,
    ): void {
        const key = `${workspaceName}#${sessionName}:${loopId}`;
        this.#loopReplyTargets.delete(key);
        this.#loopReplyTargets.set(key, replyToMessageId);
        if (this.#loopReplyTargets.size > MAX_TRACKED_LOOPS_PER_TARGET) {
            const oldest = this.#loopReplyTargets.keys().next().value;
            if (oldest !== undefined) {
                this.#loopReplyTargets.delete(oldest);
            }
        }
    }
}

export default class PlurnkAcpBridge implements AcpBridgePort {
    readonly #options: PlurnkAcpBridgeOptions;
    readonly #connections = new Map<string, ServiceConnection>();

    constructor(options: PlurnkAcpBridgeOptions) {
        this.#options = options;
    }

    async promptSession(request: PromptSessionRequest): Promise<PromptSessionReceipt> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.prompt(request);
    }

    async appendSessionEntry(request: EntryAppendRequest): Promise<void> {
        const conn = await this.#getOrCreateConnection(request);
        await conn.appendSessionEntry(request);
    }

    async readSessionTranscripts(
        request: TranscriptReadRequest,
    ): Promise<Record<string, string>> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.readSessionTranscripts(request);
    }

    async listWorkspaces(target: PlurnkTargetCoords): Promise<readonly RemoteWorkspaceSummary[]> {
        const conn = await this.#getOrCreateConnection(target);
        return await conn.listWorkspaces();
    }

    async createWorkspace(request: CreateWorkspaceRequest): Promise<RemoteWorkspaceSummary> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.createWorkspace(request.name, request.projectRoot);
    }

    async listSessions(request: ListSessionsRequest): Promise<readonly RemoteSessionSummary[]> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.listSessions(request.workspaceId);
    }

    async getStorageStatus(
        target: PlurnkTargetCoords,
        options?: { readonly refresh?: boolean },
    ): Promise<ServiceStorageStatus | null> {
        const conn = await this.#getOrCreateConnection(target);
        return await conn.getStorageStatus(options?.refresh);
    }

    async reclaimStorage(target: PlurnkTargetCoords): Promise<ServiceStorageReclaimResult | null> {
        const conn = await this.#getOrCreateConnection(target);
        return await conn.reclaimStorage();
    }

    async connectOwner(target: PlurnkTargetCoords): Promise<void> {
        const conn = await this.#getOrCreateConnection(target);
        await conn.connect();
    }

    async #getOrCreateConnection(target: PlurnkTargetCoords): Promise<ServiceConnection> {
        const normalizedOrigin = target.origin.replace(/\/+$/u, "");
        let conn = this.#connections.get(target.ownerId);
        if (conn !== undefined && conn.origin !== normalizedOrigin) {
            await conn.stop();
            this.#connections.delete(target.ownerId);
            conn = undefined;
        }
        if (conn === undefined) {
            const authFn =
                target.getAuthToken ??
                (this.#options.getAuthToken !== undefined
                    ? () => this.#options.getAuthToken!(target.ownerId)
                    : undefined);
            conn = new ServiceConnection(
                target.ownerId,
                normalizedOrigin,
                authFn,
                this.#options,
            );
            this.#connections.set(target.ownerId, conn);
        }
        return conn;
    }

    async stopOwner(ownerId: string): Promise<void> {
        const conn = this.#connections.get(ownerId);
        if (conn === undefined) return;
        this.#connections.delete(ownerId);
        await conn.stop();
    }

    async stopAll(): Promise<void> {
        const connections = [...this.#connections.values()];
        this.#connections.clear();
        await Promise.allSettled(connections.map((conn) => conn.stop()));
    }
}
