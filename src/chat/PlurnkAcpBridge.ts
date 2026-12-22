// {§plurnkbot-chat-bridge} {§plurnkbot-backend-seam}
// Engine-neutral ACP v2 + /notifications Watch bridge built directly on @plurnk/plurnk-acp/client
// (PlurnkAcpClient + GateControllers), @plurnk/plurnk-client-kit (NotificationsClient + WatchState
// + parseElicitationSchema + projectSessionStatus), and @plurnk/plurnk-contracts.
import { randomBytes } from "node:crypto";
import {
    methods,
    RequestError,
    type ContentBlock,
    type ElicitationContentValue,
    type UpdateSessionNotification,
} from "@agentclientprotocol/sdk/experimental/v2/unstable";
import {
    ElicitationGateController,
    PermissionGateController,
    PlurnkAcpClient,
    type AcpSessionReferenceBinding,
} from "@plurnk/plurnk-acp/client";
import {
    NotificationsClient,
    parseElicitationSchema,
    projectSessionStatus,
    watchSessionKey,
    type NotificationsConnectionState,
    type SessionPhase,
} from "@plurnk/plurnk-client-kit";
import {
    buildMessageAttachmentResourceUri,
    isRecord,
    parseExteriorActor,
    Problems,
    stripMimetypeParameters,
    Validator,
    type DaemonNotification,
    type DaemonNotificationEvent,
    type JsonSchema,
    type PassiveStreamResult,
    type ProblemDetails,
    type ServiceHibernatingNotification,
    type ServiceStorageStatus,
    type SessionRepliedNotification,
    type StorageBreakdown,
    type StorageChangedNotification,
} from "@plurnk/plurnk-contracts";
import { createUnixSocketFetch } from "@plurnk/plurnk-contracts/port";
import { PACKAGE_VERSION } from "../Version.ts";
import { DEFAULT_MAX_MEDIA_BYTES, isTextMediaMimeType } from "./ChatAdapter.ts";

export type {
    AcpSessionReferenceBinding,
    PassiveStreamResult,
    ServiceHibernatingNotification,
    ServiceStorageStatus,
    SessionPhase,
    StorageBreakdown,
    StorageChangedNotification,
};
export type ServiceStorageQuotaState = ServiceStorageStatus["state"];

export interface SessionExternalReference {
    readonly namespace: string;
    readonly reference: string;
}

export const SUBSCRIBED_NOTIFICATION_EVENTS: readonly DaemonNotificationEvent[] = Object.freeze([
    "workspace/created",
    "workspace/renamed",
    "workspace/archived",
    "workspace/deleted",
    "session/created",
    "session/titled",
    "session/replied",
    "loop/started",
    "loop/parked",
    "loop/proposal",
    "loop/interaction",
    "loop/gate-settled",
    "loop/terminated",
    "storage/changed",
    "service/hibernating",
]);

const MAX_DELIVERED_REPLIES_PER_TARGET = 512;

export interface ExteriorActorPayload {
    readonly id: string;
    readonly handle?: string;
    readonly name?: string;
}

export interface PlurnkTargetCoords {
    readonly ownerId: string;
    readonly origin: string;
    readonly socketPath?: string;
    readonly fetchImpl?: typeof globalThis.fetch;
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
    readonly daemonWorkspaceId?: number;
    readonly workspacePath?: string;
    readonly sessionName: string;
    readonly reference?: SessionExternalReference;
    readonly actor: ExteriorActorPayload;
    readonly text: string;
    readonly attachments?: readonly PromptAttachment[];
    readonly proposalPolicy?: AcpProposalPolicy;
    readonly interactive?: boolean;
    readonly reply?: boolean;
    readonly wake?: boolean;
    readonly outputSchema?: JsonSchema;
    readonly messageId: string;
    readonly systemPrompt?: string;
}

export interface PromptSessionReceipt {
    readonly messageId: string;
    readonly loopId: number | null;
    readonly acpSessionId: string;
    readonly daemonWorkspaceId: number;
}

export interface PassiveStreamAppendRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
    readonly daemonWorkspaceId?: number;
    readonly workspacePath?: string;
    readonly target: string;
    readonly content: string;
    readonly mimetype?: string;
    readonly mode?: "append" | "replace";
}

export interface PassiveStreamCloseRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
    readonly daemonWorkspaceId?: number;
    readonly target: string;
}

export interface SetSessionTitleRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
    readonly daemonWorkspaceId?: number;
    readonly workspacePath?: string;
    readonly sessionName: string;
    readonly reference?: SessionExternalReference;
    readonly title: string;
    readonly systemPrompt?: string;
}

export interface SessionReferenceRequest extends PlurnkTargetCoords {
    readonly namespace: string;
    readonly reference: string;
}

export interface CreateWorkspaceRequest extends PlurnkTargetCoords {
    readonly name: string;
    readonly projectRoot?: string;
}

export interface ListSessionsRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
    readonly daemonWorkspaceId?: number;
}

export interface RefreshWorkspaceMcpRequest extends PlurnkTargetCoords {
    readonly workspaceId: string;
    readonly daemonWorkspaceId?: number;
    readonly alias: string;
}

export interface ReplyAttachment {
    readonly uri: string;
    readonly name: string;
    readonly mimeType: string;
    readonly bytes: Uint8Array;
}

export interface AgentReplyEvent {
    readonly ownerId: string;
    readonly workspaceId: string;
    readonly daemonWorkspaceId?: number;
    readonly sessionName: string;
    readonly text: string;
    readonly data?: unknown;
    readonly attachments?: readonly ReplyAttachment[];
    readonly targetActorId?: string;
    readonly origin?: "model" | "_plurnk";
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
    readonly allowAlwaysAvailable?: boolean;
    readonly signal: AbortSignal;
    resolve(decision: "allow" | "allow_always" | "reject"): boolean;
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
          readonly targetActor?: ExteriorActorPayload;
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
          readonly replyToMessageId?: string;
          readonly targetActor?: ExteriorActorPayload;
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
    readonly phase?: SessionPhase;
}

export interface WorkspaceDeletedEvent {
    readonly ownerId: string;
    readonly daemonWorkspaceId?: number;
    readonly workspaceId: string;
    readonly deletedFiles: boolean;
    readonly reclaimedBytes: number;
}

export interface WorkspaceRenamedEvent {
    readonly ownerId: string;
    readonly daemonWorkspaceId: number;
    readonly previousName: string | null;
    readonly newName: string;
}

export interface StorageChangedEvent extends StorageChangedNotification {
    readonly ownerId: string;
}

export interface ServiceHibernatingEvent extends ServiceHibernatingNotification {
    readonly ownerId: string;
}

export interface AcpBridgePort {
    promptSession(request: PromptSessionRequest): Promise<PromptSessionReceipt>;
    appendPassiveStream(request: PassiveStreamAppendRequest): Promise<PassiveStreamResult>;
    closePassiveStream?(request: PassiveStreamCloseRequest): Promise<PassiveStreamResult>;
    setSessionTitle?(request: SetSessionTitleRequest): Promise<void>;
    readSessionReference?(
        request: SessionReferenceRequest,
    ): Promise<AcpSessionReferenceBinding | null>;
    unbindSessionReference?(request: SessionReferenceRequest): Promise<boolean>;
    listWorkspaces?(target: PlurnkTargetCoords): Promise<readonly RemoteWorkspaceSummary[]>;
    createWorkspace?(request: CreateWorkspaceRequest): Promise<RemoteWorkspaceSummary>;
    listSessions?(request: ListSessionsRequest): Promise<readonly RemoteSessionSummary[]>;
    refreshWorkspaceMcpCatalog?(request: RefreshWorkspaceMcpRequest): Promise<boolean>;
    getStorageStatus?(
        target: PlurnkTargetCoords,
        options?: { readonly refresh?: boolean },
    ): Promise<ServiceStorageStatus>;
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
    readonly onWorkspaceRenamed?: (event: WorkspaceRenamedEvent) => Promise<void> | void;
    readonly onStorageChanged?: (event: StorageChangedEvent) => Promise<void> | void;
    readonly onHibernating?: (event: ServiceHibernatingEvent) => Promise<void> | void;
    readonly onError?: (ownerId: string, stage: string, error: unknown) => void;
    readonly fetchImpl?: typeof globalThis.fetch;
    readonly maxMediaBytes?: number;
    readonly initialReconnectMs?: number;
    readonly maxReconnectMs?: number;
}

interface BoundSession {
    readonly workspaceId: number;
    readonly workspaceName: string;
    readonly sessionId: number;
    readonly sessionName: string;
    readonly acpSessionId: string;
    readonly systemPrompt: string;
    readonly referenceKey: string;
}

function isSafeHttpsUrl(rawUrl: string): boolean {
    try {
        return new URL(rawUrl).protocol === "https:";
    } catch {
        return false;
    }
}

export function extractDirectAcpActorId(rawTarget: unknown): string | undefined {
    if (typeof rawTarget !== "string") {
        return undefined;
    }
    const trimmed = rawTarget.trim();
    if (!trimmed.toLowerCase().startsWith("acp://")) {
        return undefined;
    }
    const parsed = parseExteriorActor(trimmed);
    return parsed !== null && parsed.scheme === "acp" ? parsed.id : undefined;
}

interface RawAttachmentDescriptor {
    readonly uri: string;
    readonly name: string;
    readonly mimeType?: string;
}

function attachmentBasenameFromUri(uri: string, index: number): string {
    const stripped = uri.split(/[?#]/u, 1)[0] ?? "";
    const slashIdx = stripped.lastIndexOf("/");
    const tail = slashIdx >= 0 ? stripped.slice(slashIdx + 1) : stripped;
    if (tail.length === 0) return `attachment-${index}`;
    try {
        const decoded = decodeURIComponent(tail).trim();
        return decoded.length > 0 ? decoded : `attachment-${index}`;
    } catch {
        return tail;
    }
}

function normalizeRawAttachmentDescriptors(
    rawList: unknown,
    fallback?: {
        readonly sessionName: string;
        readonly loopId: number;
        readonly entryId: number;
    },
): readonly RawAttachmentDescriptor[] {
    if (!Array.isArray(rawList) || rawList.length === 0) {
        return [];
    }
    const out: RawAttachmentDescriptor[] = [];
    for (const [index, candidate] of rawList.entries()) {
        if (!isRecord(candidate)) continue;
        const explicitName =
            typeof candidate.name === "string" && candidate.name.trim().length > 0
                ? candidate.name.trim()
                : undefined;
        const directUri =
            typeof candidate.uri === "string" && candidate.uri.trim().length > 0
                ? candidate.uri.trim()
                : undefined;
        const fallbackUri =
            fallback !== undefined
                ? buildMessageAttachmentResourceUri(
                      fallback.sessionName,
                      fallback.loopId,
                      fallback.entryId,
                      index,
                      explicitName ?? `attachment-${index}`,
                  )
                : typeof candidate.target === "string" && candidate.target.trim().length > 0
                  ? candidate.target.trim()
                  : undefined;
        const uri = directUri ?? fallbackUri;
        if (uri === undefined) continue;
        const name = explicitName ?? attachmentBasenameFromUri(uri, index);
        const rawMime =
            typeof candidate.mimeType === "string" && candidate.mimeType.trim().length > 0
                ? stripMimetypeParameters(candidate.mimeType)
                : typeof candidate.mediaType === "string" && candidate.mediaType.trim().length > 0
                  ? stripMimetypeParameters(candidate.mediaType)
                  : "";
        out.push({
            uri,
            name,
            ...(rawMime.length > 0 ? { mimeType: rawMime } : {}),
        });
    }
    return out;
}

function extractElicitationTargetActor(
    gate: ElicitationGateController,
): ExteriorActorPayload | undefined {
    const raw = gate.targetActor ?? gate.interaction?.targetActor;
    if (raw === undefined || raw.id.trim().length === 0) {
        return undefined;
    }
    return {
        id: raw.id.trim(),
        ...(raw.handle.trim().length > 0 ? { handle: raw.handle.trim() } : {}),
        ...(raw.name !== undefined && raw.name.trim().length > 0 ? { name: raw.name.trim() } : {}),
    };
}

export function extractPlurnkProblem(
    error: unknown,
    seen = new Set<unknown>(),
): ProblemDetails | null {
    const direct = Problems.fromError(error);
    if (direct !== null) {
        return direct;
    }
    if (typeof error !== "object" || error === null || seen.has(error)) {
        return null;
    }
    seen.add(error);
    const errObj = error as {
        readonly body?: unknown;
        readonly data?: unknown;
        readonly cause?: unknown;
    };

    const tryParseBody = (raw: unknown): ProblemDetails | null => {
        if (typeof raw === "string") {
            const trimmed = raw.trim();
            if (!trimmed.startsWith("{")) return null;
            try {
                const parsed: unknown = JSON.parse(trimmed);
                return Problems.fromError(parsed) ?? Problems.fromError({ problem: parsed });
            } catch {
                return null;
            }
        }
        if (typeof raw === "object" && raw !== null) {
            return Problems.fromError(raw) ?? Problems.fromError({ problem: raw });
        }
        return null;
    };

    const fromBody = tryParseBody(errObj.body);
    if (fromBody !== null) {
        return fromBody;
    }
    if (typeof errObj.data === "object" && errObj.data !== null) {
        const fromDataBody = tryParseBody((errObj.data as { readonly body?: unknown }).body);
        if (fromDataBody !== null) {
            return fromDataBody;
        }
    }
    if (errObj.cause !== undefined) {
        return extractPlurnkProblem(errObj.cause, seen);
    }
    return null;
}

function isWorkspaceNotFoundError(error: unknown): boolean {
    const problem = extractPlurnkProblem(error);
    if (problem !== null) {
        return problem.status === 404;
    }
    return (
        error instanceof Error &&
        /workspace-not-found|workspace .* not found/iu.test(error.message)
    );
}

function parseTelegramSingleFieldForm(
    requestedSchema: unknown,
): {
    readonly fieldName: string;
    readonly valueType: "string" | "boolean";
    readonly choices?: readonly ElicitationChoiceOption[];
} | null {
    const parsed = parseElicitationSchema(requestedSchema);
    if (parsed === null || parsed.fields.length !== 1) {
        return null;
    }
    const field = parsed.fields[0];
    if (field.kind === "boolean") {
        return {
            fieldName: field.name,
            valueType: "boolean",
            choices: [
                { value: "true", title: "Yes" },
                { value: "false", title: "No" },
            ],
        };
    }
    if (field.kind === "single-select" && field.choices !== undefined && field.choices.length > 0) {
        const choices: ElicitationChoiceOption[] = [];
        for (const item of field.choices) {
            if (typeof item.value !== "string" || item.value.length === 0) {
                return null;
            }
            const sepIdx = item.label.indexOf(" — ");
            if (sepIdx > 0) {
                choices.push({
                    value: item.value,
                    title: item.label.slice(0, sepIdx),
                    description: item.label.slice(sepIdx + 3),
                });
            } else {
                choices.push({ value: item.value, title: item.label });
            }
        }
        return { fieldName: field.name, valueType: "string", choices };
    }
    if (field.kind === "string") {
        return { fieldName: field.name, valueType: "string" };
    }
    return null;
}

function resolveProposalTarget(gate: PermissionGateController): string | null {
    const proposal = gate.proposal;
    if (proposal === null) return null;
    if (isRecord(proposal.target)) {
        if (typeof proposal.target.pathname === "string" && proposal.target.pathname.length > 0) {
            return proposal.target.pathname;
        }
        if (typeof proposal.target.scheme === "string" && proposal.target.scheme.length > 0) {
            return proposal.target.scheme;
        }
    }
    if (isRecord(proposal.attrs) && typeof proposal.attrs.path === "string" && proposal.attrs.path.length > 0) {
        return proposal.attrs.path;
    }
    return null;
}

class ServiceConnection {
    readonly #ownerId: string;
    readonly #targetKey: string;
    readonly #origin: string;
    readonly #getAuthToken: (() => Promise<string | null>) | undefined;
    readonly #fetchImpl: typeof globalThis.fetch;
    readonly #onReply: PlurnkAcpBridgeOptions["onReply"];
    readonly #onProposal: PlurnkAcpBridgeOptions["onProposal"];
    readonly #onElicitation: PlurnkAcpBridgeOptions["onElicitation"];
    readonly #onLoopState: PlurnkAcpBridgeOptions["onLoopState"];
    readonly #onWorkspaceDeleted: PlurnkAcpBridgeOptions["onWorkspaceDeleted"];
    readonly #onWorkspaceRenamed: PlurnkAcpBridgeOptions["onWorkspaceRenamed"];
    readonly #onStorageChanged: PlurnkAcpBridgeOptions["onStorageChanged"];
    readonly #onHibernating: PlurnkAcpBridgeOptions["onHibernating"];
    readonly #onError: PlurnkAcpBridgeOptions["onError"];
    readonly #maxMediaBytes: number;
    readonly #notifications: NotificationsClient;
    readonly #client: PlurnkAcpClient;
    readonly #passiveClient: PlurnkAcpClient;

    readonly #workspaceNamesById = new Map<number, string>();
    readonly #boundSessions = new Map<string, BoundSession>();
    readonly #ensureInFlight = new Map<string, Promise<BoundSession>>();
    readonly #deliveredReplyIds = new Set<number>();
    readonly #deliveredReplyCoords = new Set<string>();
    readonly #inFlightReplyIds = new Set<number>();
    readonly #inFlightReplyCoords = new Set<string>();
    readonly #connectWaiters = new Set<() => void>();

    #lastIssuedToken: string | null = null;
    #stopped = false;

    constructor(
        ownerId: string,
        targetKey: string,
        origin: string,
        fetchImpl: typeof globalThis.fetch,
        getAuthToken: (() => Promise<string | null>) | undefined,
        options: PlurnkAcpBridgeOptions,
    ) {
        this.#ownerId = ownerId;
        this.#targetKey = targetKey;
        this.#origin = origin.replace(/\/+$/u, "");
        this.#fetchImpl = fetchImpl;
        this.#getAuthToken = getAuthToken;
        this.#onReply = options.onReply;
        this.#onProposal = options.onProposal;
        this.#onElicitation = options.onElicitation;
        this.#onLoopState = options.onLoopState;
        this.#onWorkspaceDeleted = options.onWorkspaceDeleted;
        this.#onWorkspaceRenamed = options.onWorkspaceRenamed;
        this.#onStorageChanged = options.onStorageChanged;
        this.#onHibernating = options.onHibernating;
        this.#onError = options.onError;
        this.#maxMediaBytes = options.maxMediaBytes ?? DEFAULT_MAX_MEDIA_BYTES;

        const readAuthToken =
            this.#getAuthToken !== undefined
                ? async (): Promise<string | null> => {
                      const token = await this.#getAuthToken!();
                      this.#lastIssuedToken = token;
                      return token;
                  }
                : undefined;
        const refreshOnUnauthorized =
            this.#getAuthToken !== undefined
                ? async (): Promise<boolean> => {
                      const previous = this.#lastIssuedToken;
                      const next = await this.#getAuthToken!();
                      this.#lastIssuedToken = next;
                      return typeof next === "string" && next.length > 0 && next !== previous;
                  }
                : undefined;

        this.#notifications = new NotificationsClient({
            url: this.#origin,
            passive: true,
            events: SUBSCRIBED_NOTIFICATION_EVENTS,
            fetch: this.#fetchImpl,
            ...(readAuthToken !== undefined
                ? { getToken: readAuthToken, onUnauthorized: refreshOnUnauthorized }
                : {}),
            ...(options.initialReconnectMs !== undefined
                ? { reconnectBaseMs: options.initialReconnectMs }
                : {}),
            ...(options.maxReconnectMs !== undefined
                ? { reconnectMaxMs: options.maxReconnectMs }
                : {}),
            onStateChange: (state: NotificationsConnectionState) => {
                if (state === "connected") {
                    for (const resolve of [...this.#connectWaiters]) {
                        resolve();
                    }
                    this.#connectWaiters.clear();
                }
            },
            onSnapshot: (_snapshot, watchState) => {
                this.#workspaceNamesById.clear();
                for (const ws of watchState.workspaces.values()) {
                    this.#workspaceNamesById.set(ws.id, ws.name);
                }
            },
            onHibernating: (payload) => {
                this.#client.close();
                this.#passiveClient.close();
                this.#boundSessions.clear();
                void Promise.resolve(
                    this.#onHibernating?.({ ownerId: this.#ownerId, ...payload }),
                ).catch((error: unknown) => {
                    this.#onError?.(this.#ownerId, "hibernating", error);
                });
            },
            onNotification: (envelope) => {
                void this.#handleNotification(envelope).catch((error: unknown) => {
                    this.#onError?.(this.#ownerId, "notification", error);
                });
            },
            onError: (error) => {
                this.#onError?.(this.#ownerId, "notifications", error);
            },
        });

        this.#client = new PlurnkAcpClient({
            url: this.#origin,
            transport: "http",
            passive: true,
            replayOnReconnect: "cursor",
            fetch: this.#fetchImpl,
            ...(readAuthToken !== undefined
                ? { getToken: readAuthToken, onUnauthorized: refreshOnUnauthorized }
                : {}),
            clientInfo: { name: "plurnkbot", version: PACKAGE_VERSION },
            onSessionUpdate: async (notification) => {
                await this.#handleSessionUpdate(notification);
            },
            ...(this.#onProposal !== undefined
                ? {
                      onPermissionGate: async (gate) => {
                          await this.#handlePermissionGate(gate);
                      },
                  }
                : {}),
            ...(this.#onElicitation !== undefined
                ? {
                      onElicitationGate: async (gate) => {
                          await this.#handleElicitationGate(gate);
                      },
                  }
                : {}),
        });

        this.#passiveClient = new PlurnkAcpClient({
            url: this.#origin,
            transport: "http",
            passive: true,
            replayOnReconnect: "none",
            fetch: this.#fetchImpl,
            ...(readAuthToken !== undefined
                ? { getToken: readAuthToken, onUnauthorized: refreshOnUnauthorized }
                : {}),
            clientInfo: { name: "plurnkbot-passive", version: PACKAGE_VERSION },
        });
    }

    get targetKey(): string {
        return this.#targetKey;
    }

    #wakeNotifications(): void {
        if (this.#stopped) return;
        if (this.#notifications.state === "idle") {
            this.#notifications.start();
        } else if (
            this.#notifications.state === "hibernated" ||
            this.#notifications.state === "unauthorized"
        ) {
            this.#notifications.wake();
        }
    }

    async #waitNotificationsConnected(timeoutMs = 500): Promise<void> {
        if (this.#stopped) return;
        this.#wakeNotifications();
        if (this.#notifications.state === "connected") return;
        await new Promise<void>((resolve) => {
            const onReady = (): void => {
                clearTimeout(timer);
                this.#connectWaiters.delete(onReady);
                resolve();
            };
            const timer = setTimeout(() => {
                this.#connectWaiters.delete(onReady);
                resolve();
            }, timeoutMs);
            timer.unref();
            this.#connectWaiters.add(onReady);
        });
    }

    async #passiveActionClient(): Promise<PlurnkAcpClient> {
        if (this.#stopped) {
            throw new Error(`PlurnkAcpBridge for ${this.#ownerId} has been stopped.`);
        }
        if (this.#client.connected) {
            return this.#client;
        }
        if (!this.#passiveClient.connected) {
            await this.#passiveClient.connect();
        }
        return this.#passiveClient;
    }

    async #activeClient(): Promise<PlurnkAcpClient> {
        if (this.#stopped) {
            throw new Error(`PlurnkAcpBridge for ${this.#ownerId} has been stopped.`);
        }
        if (!this.#client.connected) {
            await this.#client.connect();
        }
        return this.#client;
    }

    async prompt(request: PromptSessionRequest): Promise<PromptSessionReceipt> {
        await this.#waitNotificationsConnected(500);
        const interactive = this.#onElicitation !== undefined && request.interactive === true;
        const bound = await this.#ensureSession(
            request.workspaceId,
            request.daemonWorkspaceId,
            request.workspacePath,
            request.sessionName,
            interactive,
            request.systemPrompt,
            request.reference,
        );
        const client = await this.#activeClient();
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
                    _meta: {
                        plurnk: {
                            name: attachment.name,
                            ...(attachment.uri !== undefined ? { uri: attachment.uri } : {}),
                        },
                    },
                });
            } else if (attachment.kind === "audio") {
                // Native ACP AudioContent with _meta.plurnk identity (plurnk/plurnk-service#1642).
                promptBlocks.push({
                    type: "audio",
                    data: Buffer.from(attachment.bytes).toString("base64"),
                    mimeType: attachment.mimeType,
                    _meta: {
                        plurnk: {
                            name: attachment.name,
                            ...(attachment.uri !== undefined ? { uri: attachment.uri } : {}),
                        },
                    },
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
        const response = await client.prompt({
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
                    ...(request.outputSchema !== undefined
                        ? { outputSchema: request.outputSchema }
                        : {}),
                },
            },
        });
        const meta =
            isRecord(response._meta) && isRecord(response._meta.plurnk)
                ? response._meta.plurnk
                : null;
        const loopId = typeof meta?.loopId === "number" ? meta.loopId : null;
        return {
            messageId:
                typeof response.messageId === "string" && response.messageId.length > 0
                    ? response.messageId
                    : request.messageId,
            loopId,
            acpSessionId: bound.acpSessionId,
            daemonWorkspaceId: bound.workspaceId,
        };
    }

    async appendPassiveStream(
        request: PassiveStreamAppendRequest,
    ): Promise<PassiveStreamResult> {
        this.#wakeNotifications();
        const client = await this.#passiveActionClient();
        const targetScope =
            request.daemonWorkspaceId !== undefined
                ? { workspaceId: request.daemonWorkspaceId }
                : { workspace: request.workspaceId };
        const runAppend = async (
            scope: { readonly workspaceId?: number; readonly workspace?: string },
        ): Promise<PassiveStreamResult> => {
            const raw = await client.action(
                "stream.append",
                {
                    target: request.target,
                    content: request.content,
                    mimetype: request.mimetype ?? "application/jsonl",
                    mode: request.mode ?? "append",
                },
                scope,
            );
            return Validator.assertPassiveStreamResult(raw);
        };
        try {
            return await runAppend(targetScope);
        } catch (error) {
            if (!isWorkspaceNotFoundError(error)) {
                throw error;
            }
            const created = await this.createWorkspace(request.workspaceId, request.workspacePath);
            return await runAppend({ workspaceId: created.id });
        }
    }

    async closePassiveStream(request: PassiveStreamCloseRequest): Promise<PassiveStreamResult> {
        this.#wakeNotifications();
        const client = await this.#passiveActionClient();
        const raw = await client.action(
            "stream.close",
            { target: request.target },
            request.daemonWorkspaceId !== undefined
                ? { workspaceId: request.daemonWorkspaceId }
                : { workspace: request.workspaceId },
        );
        return Validator.assertPassiveStreamResult(raw);
    }

    async setSessionTitle(request: SetSessionTitleRequest): Promise<void> {
        const bound = await this.#ensureSession(
            request.workspaceId,
            request.daemonWorkspaceId,
            request.workspacePath,
            request.sessionName,
            false,
            request.systemPrompt,
            request.reference,
        );
        const client = await this.#activeClient();
        await client.setSessionTitle({
            sessionId: bound.acpSessionId,
            title: request.title,
        });
    }

    async readSessionReference(
        namespace: string,
        reference: string,
    ): Promise<AcpSessionReferenceBinding | null> {
        this.#wakeNotifications();
        const client = await this.#passiveActionClient();
        return await client.action("session.reference.read", { namespace, reference });
    }

    async unbindSessionReference(namespace: string, reference: string): Promise<boolean> {
        this.#wakeNotifications();
        const client = await this.#activeClient();
        const res = await client.action("session.reference.unbind", { namespace, reference });
        return res.unbound;
    }

    async listWorkspaces(): Promise<readonly RemoteWorkspaceSummary[]> {
        this.#wakeNotifications();
        const client = await this.#activeClient();
        const res = await client.action("workspace.list", { archived: false });
        const out: RemoteWorkspaceSummary[] = [];
        for (const item of res.workspaces) {
            this.#workspaceNamesById.set(item.id, item.name);
            out.push({
                id: item.id,
                name: item.name,
                projectRoot: item.projectRoot ?? null,
                projectLabel: item.projectLabel ?? null,
            });
        }
        return out;
    }

    async createWorkspace(
        name: string,
        projectRoot?: string,
    ): Promise<RemoteWorkspaceSummary> {
        this.#wakeNotifications();
        const client = await this.#activeClient();
        const res = await client.action("workspace.create", {
            name,
            ...(projectRoot !== undefined ? { projectRoot } : {}),
        });
        this.#workspaceNamesById.set(res.workspaceId, res.workspaceName);
        return {
            id: res.workspaceId,
            name: res.workspaceName,
            projectRoot: res.projectRoot ?? null,
            projectLabel: res.projectLabel ?? null,
        };
    }

    async listSessions(
        workspaceName: string,
        daemonWorkspaceId?: number,
    ): Promise<readonly RemoteSessionSummary[]> {
        this.#wakeNotifications();
        const client = await this.#activeClient();
        const res = await client.action(
            "workspace.sessions",
            { archived: false },
            daemonWorkspaceId !== undefined
                ? { workspaceId: daemonWorkspaceId }
                : { workspace: workspaceName },
        );
        return res.sessions.map((item) => ({ id: item.id, name: item.name }));
    }

    async refreshWorkspaceMcpCatalog(
        workspaceName: string,
        daemonWorkspaceId: number | undefined,
        alias: string,
    ): Promise<boolean> {
        const client = await this.#passiveActionClient();
        const scope =
            daemonWorkspaceId !== undefined
                ? { workspaceId: daemonWorkspaceId }
                : { workspace: workspaceName };
        try {
            await client.action("workspace.mcp.disable", { alias }, scope);
        } catch (error) {
            const status = extractPlurnkProblem(error)?.status;
            if (status === 404 || status === 409) {
                return false;
            }
            throw error;
        }
        try {
            await client.action("workspace.mcp.enable", { alias }, scope);
        } catch {
            await client.action("workspace.mcp.enable", { alias }, scope);
        }
        return true;
    }

    async getStorageStatus(refresh?: boolean): Promise<ServiceStorageStatus> {
        this.#wakeNotifications();
        const client = await this.#passiveActionClient();
        const raw = await client.action(
            "service.storage.status",
            refresh === true ? { refresh: true } : {},
        );
        return Validator.assertServiceStorageStatus(raw);
    }

    async connect(): Promise<void> {
        await this.#waitNotificationsConnected(500);
        await this.#activeClient();
    }

    async stop(): Promise<void> {
        this.#stopped = true;
        for (const resolve of [...this.#connectWaiters]) {
            resolve();
        }
        this.#connectWaiters.clear();
        this.#notifications.close();
        this.#client.close();
        this.#passiveClient.close();
        this.#boundSessions.clear();
        this.#workspaceNamesById.clear();
        this.#deliveredReplyIds.clear();
        this.#deliveredReplyCoords.clear();
        this.#inFlightReplyIds.clear();
        this.#inFlightReplyCoords.clear();
    }

    async #ensureSession(
        workspaceName: string,
        daemonWorkspaceId: number | undefined,
        workspacePath: string | undefined,
        sessionName: string,
        interactive: boolean,
        systemPrompt?: string,
        reference?: SessionExternalReference,
    ): Promise<BoundSession> {
        const trimmedSystemPrompt = systemPrompt?.trim() ?? "";
        const refKey =
            reference !== undefined ? `|ref:${reference.namespace}:${reference.reference}` : "";
        const key = `${daemonWorkspaceId ?? workspaceName}#${sessionName}${refKey}`;
        const existing = this.#boundSessions.get(`${daemonWorkspaceId ?? workspaceName}#${sessionName}`);
        if (
            existing !== undefined &&
            this.#client.connected &&
            (trimmedSystemPrompt.length === 0 || existing.systemPrompt === trimmedSystemPrompt) &&
            (reference === undefined || existing.referenceKey === refKey)
        ) {
            return existing;
        }
        const pending = this.#ensureInFlight.get(key);
        if (pending !== undefined) {
            return await pending;
        }
        const task = (async () => {
            const client = await this.#activeClient();
            const runEnsure = async () =>
                await client.ensureSession({
                    cwd: workspacePath ?? "/",
                    ...(daemonWorkspaceId !== undefined
                        ? { workspaceId: daemonWorkspaceId }
                        : { workspaceName }),
                    sessionName,
                    ...(workspacePath !== undefined ? { projectRoot: workspacePath } : {}),
                    ...(reference !== undefined ? { reference } : {}),
                    interactive,
                    ...(trimmedSystemPrompt.length > 0
                        ? {
                              systemPrompt: {
                                  mode: "append" as const,
                                  content: [{ type: "text" as const, text: trimmedSystemPrompt }],
                              },
                          }
                        : {}),
                });

            let created;
            try {
                created = await runEnsure();
            } catch (error) {
                if (reference !== undefined && extractPlurnkProblem(error)?.status === 409) {
                    await client
                        .action("session.reference.unbind", {
                            namespace: reference.namespace,
                            reference: reference.reference,
                        })
                        .catch(() => undefined);
                    created = await runEnsure();
                } else {
                    throw error;
                }
            }

            if (reference !== undefined && daemonWorkspaceId === undefined) {
                const firstMeta =
                    isRecord(created._meta) && isRecord(created._meta.plurnk)
                        ? created._meta.plurnk
                        : null;
                const firstWs =
                    firstMeta !== null && isRecord(firstMeta.workspace)
                        ? firstMeta.workspace
                        : null;
                if (
                    typeof firstWs?.name === "string" &&
                    firstWs.name.length > 0 &&
                    firstWs.name !== workspaceName
                ) {
                    await client
                        .action("session.reference.unbind", {
                            namespace: reference.namespace,
                            reference: reference.reference,
                        })
                        .catch(() => undefined);
                    created = await runEnsure();
                }
            }

            const meta =
                isRecord(created._meta) && isRecord(created._meta.plurnk)
                    ? created._meta.plurnk
                    : null;
            const workspaceMeta =
                meta !== null && isRecord(meta.workspace) ? meta.workspace : null;
            const sessionMeta = meta !== null && isRecord(meta.session) ? meta.session : null;
            const sessionIdStr =
                "sessionId" in created && typeof created.sessionId === "string"
                    ? created.sessionId
                    : `${daemonWorkspaceId ?? workspaceName}#${sessionName}`;
            const hashIdx = sessionIdStr.indexOf("#");
            const parsedWsId = hashIdx > 0 ? Number(sessionIdStr.slice(0, hashIdx)) : Number.NaN;
            const resolvedWsId =
                typeof workspaceMeta?.id === "number"
                    ? workspaceMeta.id
                    : Number.isSafeInteger(parsedWsId) && parsedWsId > 0
                      ? parsedWsId
                      : null;
            const resolvedWsName =
                typeof workspaceMeta?.name === "string" && workspaceMeta.name.length > 0
                    ? workspaceMeta.name
                    : workspaceName;
            const resolvedSessionId =
                typeof sessionMeta?.id === "number"
                    ? sessionMeta.id
                    : typeof meta?.sessionId === "number"
                      ? meta.sessionId
                      : null;
            const resolvedSessionName =
                typeof sessionMeta?.name === "string" && sessionMeta.name.length > 0
                    ? sessionMeta.name
                    : sessionName;
            if (resolvedWsId === null || resolvedSessionId === null) {
                throw new Error(
                    `Plurnk session/new response for ${workspaceName}#${sessionName} omitted workspace/session IDs.`,
                );
            }
            const bound: BoundSession = {
                workspaceId: resolvedWsId,
                workspaceName: resolvedWsName,
                sessionId: resolvedSessionId,
                sessionName: resolvedSessionName,
                acpSessionId: sessionIdStr,
                systemPrompt: trimmedSystemPrompt,
                referenceKey: refKey,
            };
            this.#workspaceNamesById.set(resolvedWsId, resolvedWsName);
            this.#boundSessions.set(`${resolvedWsId}#${resolvedSessionName}`, bound);
            this.#boundSessions.set(`${resolvedWsName}#${resolvedSessionName}`, bound);
            return bound;
        })().finally(() => {
            this.#ensureInFlight.delete(key);
        });
        this.#ensureInFlight.set(key, task);
        return await task;
    }

    async #resolveSessionFromAcpId(
        acpSessionId: string,
    ): Promise<{ readonly workspaceName: string; readonly sessionName: string } | null> {
        for (const bound of this.#boundSessions.values()) {
            if (bound.acpSessionId === acpSessionId) {
                const liveWs = this.#notifications.watchState.workspaces.get(bound.workspaceId);
                return {
                    workspaceName: liveWs?.name ?? bound.workspaceName,
                    sessionName: bound.sessionName,
                };
            }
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
        const fromWatch = this.#notifications.watchState.workspaces.get(wsIdNum)?.name;
        if (fromWatch !== undefined) {
            return { workspaceName: fromWatch, sessionName };
        }
        const cached = this.#workspaceNamesById.get(wsIdNum);
        if (cached !== undefined) {
            return { workspaceName: cached, sessionName };
        }
        const listed = await this.listWorkspaces().catch(() => []);
        const found = listed.find((ws) => ws.id === wsIdNum);
        return found !== undefined ? { workspaceName: found.name, sessionName } : null;
    }

    async #handlePermissionGate(gate: PermissionGateController): Promise<void> {
        const onProposal = this.#onProposal;
        if (onProposal === undefined) {
            gate.abortOnDisconnect();
            throw RequestError.methodNotFound(methods.client.session.requestPermission);
        }
        const allowOption = gate.request.options.find((opt) => opt.kind === "allow_once");
        const allowAlwaysOption = gate.request.options.find((opt) => opt.kind === "allow_always");
        const rejectOption = gate.request.options.find((opt) => opt.kind === "reject_once");
        if (allowOption === undefined || rejectOption === undefined) {
            gate.abortOnDisconnect();
            throw RequestError.methodNotFound(methods.client.session.requestPermission);
        }
        const resolved = await this.#resolveSessionFromAcpId(gate.sessionId);
        if (resolved === null) {
            gate.abortOnDisconnect();
            throw RequestError.methodNotFound(methods.client.session.requestPermission);
        }

        const abortController = new AbortController();
        gate.onCancelled((reason) => {
            if (!abortController.signal.aborted) {
                abortController.abort(reason);
            }
        });

        const op = gate.proposal?.op ?? null;
        const proposal: AgentProposalRequest = {
            requestId: randomBytes(12).toString("base64url"),
            ownerId: this.#ownerId,
            workspaceId: resolved.workspaceName,
            sessionName: resolved.sessionName,
            title:
                typeof gate.request.title === "string" && gate.request.title.trim().length > 0
                    ? gate.request.title.trim()
                    : (op ?? "Pending action"),
            description:
                typeof gate.request.description === "string"
                    ? gate.request.description.trim()
                    : "",
            op,
            target: resolveProposalTarget(gate),
            logEntryId: gate.proposal?.logEntryId ?? null,
            ...(gate.originMessageId !== undefined
                ? { replyToMessageId: gate.originMessageId }
                : {}),
            ...(allowAlwaysOption !== undefined ? { allowAlwaysAvailable: true } : {}),
            signal: abortController.signal,
            resolve: (decision: "allow" | "allow_always" | "reject"): boolean => {
                if (decision === "allow_always" && allowAlwaysOption !== undefined) {
                    return gate.select(allowAlwaysOption.optionId);
                }
                return gate.select(
                    decision === "reject" ? rejectOption.optionId : allowOption.optionId,
                );
            },
        };

        try {
            await onProposal(proposal);
        } catch (error) {
            this.#onError?.(this.#ownerId, "proposal-delivery", error);
            gate.abortOnDisconnect();
            // Never auto-reject on delivery error; leave the gate open in plurnk-web.
            throw RequestError.methodNotFound(methods.client.session.requestPermission);
        }
    }

    async #handleElicitationGate(gate: ElicitationGateController): Promise<void> {
        const onElicitation = this.#onElicitation;
        if (onElicitation === undefined || gate.sessionId === undefined) {
            gate.abortOnDisconnect();
            throw RequestError.methodNotFound(methods.client.elicitation.create);
        }
        const resolved = await this.#resolveSessionFromAcpId(gate.sessionId);
        if (resolved === null) {
            gate.abortOnDisconnect();
            throw RequestError.methodNotFound(methods.client.elicitation.create);
        }

        const abortController = new AbortController();
        gate.onCancelled((reason) => {
            if (!abortController.signal.aborted) {
                abortController.abort(reason);
            }
        });

        const requestId = randomBytes(12).toString("base64url");
        const message =
            typeof gate.request.message === "string" && gate.request.message.trim().length > 0
                ? gate.request.message.trim()
                : "Input requested";
        const targetActor = extractElicitationTargetActor(gate);

        let elicitation: AgentElicitationRequest;
        if (gate.request.mode === "url") {
            const rawUrl = typeof gate.request.url === "string" ? gate.request.url.trim() : "";
            if (!isSafeHttpsUrl(rawUrl)) {
                gate.abortOnDisconnect();
                throw RequestError.methodNotFound(methods.client.elicitation.create);
            }
            elicitation = {
                kind: "url",
                requestId,
                ownerId: this.#ownerId,
                workspaceId: resolved.workspaceName,
                sessionName: resolved.sessionName,
                elicitationId: gate.id,
                message,
                url: rawUrl,
                ...(gate.originMessageId !== undefined
                    ? { replyToMessageId: gate.originMessageId }
                    : {}),
                ...(targetActor !== undefined ? { targetActor } : {}),
                signal: abortController.signal,
                accept: () => gate.accept(),
                decline: () => gate.decline(),
                cancel: () => gate.cancel(),
            };
        } else {
            const parsedForm =
                gate.request.mode === "form"
                    ? parseTelegramSingleFieldForm(gate.request.requestedSchema)
                    : null;
            if (parsedForm === null) {
                gate.abortOnDisconnect();
                throw RequestError.methodNotFound(methods.client.elicitation.create);
            }
            elicitation = {
                kind: "form",
                requestId,
                ownerId: this.#ownerId,
                workspaceId: resolved.workspaceName,
                sessionName: resolved.sessionName,
                message,
                fieldName: parsedForm.fieldName,
                valueType: parsedForm.valueType,
                ...(parsedForm.choices !== undefined ? { choices: parsedForm.choices } : {}),
                ...(gate.originMessageId !== undefined
                    ? { replyToMessageId: gate.originMessageId }
                    : {}),
                ...(targetActor !== undefined ? { targetActor } : {}),
                signal: abortController.signal,
                accept: (content) => gate.accept({ ...content }),
                decline: () => gate.decline(),
                cancel: () => gate.cancel(),
            };
        }

        try {
            await onElicitation(elicitation);
        } catch (error) {
            this.#onError?.(this.#ownerId, "elicitation-delivery", error);
            gate.abortOnDisconnect();
            throw RequestError.methodNotFound(methods.client.elicitation.create);
        }
    }

    async #handleNotification(envelope: DaemonNotification): Promise<void> {
        if (envelope.event === "storage/changed") {
            if (this.#onStorageChanged !== undefined) {
                await this.#onStorageChanged({
                    ownerId: this.#ownerId,
                    ...envelope.data,
                });
            }
            return;
        }

        if (envelope.event === "workspace/created") {
            if (envelope.data.name.length > 0) {
                this.#workspaceNamesById.set(envelope.data.id, envelope.data.name);
            }
            return;
        }

        if (envelope.event === "workspace/renamed") {
            const { id, name } = envelope.data;
            const previousName = this.#workspaceNamesById.get(id) ?? null;
            if (name.length > 0) {
                this.#workspaceNamesById.set(id, name);
                for (const [key, bound] of [...this.#boundSessions]) {
                    if (bound.workspaceId === id) {
                        this.#boundSessions.delete(key);
                        const updated: BoundSession = { ...bound, workspaceName: name };
                        this.#boundSessions.set(`${id}#${bound.sessionName}`, updated);
                        this.#boundSessions.set(`${name}#${bound.sessionName}`, updated);
                    }
                }
                if (this.#onWorkspaceRenamed !== undefined) {
                    await this.#onWorkspaceRenamed({
                        ownerId: this.#ownerId,
                        daemonWorkspaceId: id,
                        previousName,
                        newName: name,
                    });
                }
            }
            return;
        }

        if (envelope.event === "workspace/deleted") {
            const { id, name, deletedFiles, reclaimedBytes } = envelope.data;
            this.#workspaceNamesById.delete(id);
            for (const [key, bound] of [...this.#boundSessions]) {
                if (bound.workspaceId === id) {
                    this.#boundSessions.delete(key);
                }
            }
            if (this.#onWorkspaceDeleted !== undefined) {
                await this.#onWorkspaceDeleted({
                    ownerId: this.#ownerId,
                    daemonWorkspaceId: id,
                    workspaceId: name,
                    deletedFiles,
                    reclaimedBytes,
                });
            }
            return;
        }

        if (envelope.event === "session/replied") {
            const replied = envelope.data;
            const wsId = replied.workspaceId ?? envelope.workspaceId;
            if (wsId !== null) {
                this.#workspaceNamesById.set(wsId, replied.workspaceName);
            }
            const coordKey =
                replied.reply.coordinate.length > 0
                    ? `${replied.workspaceName}#${replied.sessionName}:${replied.reply.coordinate}`
                    : null;
            if (this.#isReplyHandledOrInFlight(replied.reply.id, coordKey)) {
                return;
            }
            this.#beginReplyInFlight(replied.reply.id, coordKey);
            try {
                let text = replied.reply.excerpt;
                let structuredData: { readonly value: unknown } | null = null;
                if ((replied.reply.continued || replied.hasData === true) && wsId !== null) {
                    const full = await this.#readFullReply(wsId, replied);
                    if (full !== null) {
                        text = full.text;
                        if (Object.hasOwn(full, "data") && full.data !== undefined) {
                            structuredData = { value: full.data };
                        }
                    }
                }
                const descriptors = normalizeRawAttachmentDescriptors(replied.attachments, {
                    sessionName: replied.sessionName,
                    loopId: replied.loopId,
                    entryId: replied.reply.id,
                });
                const downloaded =
                    descriptors.length > 0
                        ? await this.#downloadReplyAttachments(
                              wsId ?? replied.workspaceName,
                              replied.sessionName,
                              descriptors,
                          )
                        : { attachments: [], notes: [] };
                const combinedText =
                    downloaded.notes.length > 0
                        ? [text.trim(), ...downloaded.notes].filter((s) => s.length > 0).join("\n")
                        : text;
                if (
                    structuredData === null &&
                    combinedText.trim().length === 0 &&
                    downloaded.attachments.length === 0
                ) {
                    return;
                }
                if (this.#hasDeliveredReply(replied.reply.id, coordKey)) return;
                this.#rememberDeliveredReply(replied.reply.id, coordKey);

                const targetActorId = extractDirectAcpActorId(replied.target);
                const origin =
                    replied.origin === "model" || replied.origin === "_plurnk"
                        ? replied.origin
                        : undefined;
                const replyToMessageId =
                    targetActorId === undefined
                        ? (replied.originMessageId ?? replied.repliedToMessageIds?.[0])
                        : undefined;
                try {
                    await this.#onReply({
                        ownerId: this.#ownerId,
                        workspaceId: replied.workspaceName,
                        ...(wsId !== null ? { daemonWorkspaceId: wsId } : {}),
                        sessionName: replied.sessionName,
                        text:
                            combinedText.trim().length > 0
                                ? combinedText
                                : structuredData !== null
                                  ? JSON.stringify(structuredData.value, null, 2)
                                  : "",
                        ...(structuredData !== null ? { data: structuredData.value } : {}),
                        ...(downloaded.attachments.length > 0
                            ? { attachments: downloaded.attachments }
                            : {}),
                        ...(targetActorId !== undefined ? { targetActorId } : {}),
                        ...(origin !== undefined ? { origin } : {}),
                        op: replied.op,
                        ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                    });
                } catch (error) {
                    this.#onError?.(this.#ownerId, "reply-delivery", error);
                }
            } finally {
                this.#endReplyInFlight(replied.reply.id, coordKey);
            }
            return;
        }

        if (
            envelope.event === "loop/started" ||
            envelope.event === "loop/parked" ||
            envelope.event === "loop/proposal" ||
            envelope.event === "loop/interaction" ||
            envelope.event === "loop/gate-settled" ||
            envelope.event === "loop/terminated"
        ) {
            if (envelope.workspaceId === null || this.#onLoopState === undefined) return;
            const watchSess = this.#notifications.watchState.sessions.get(
                watchSessionKey(envelope.workspaceId, envelope.data.sessionId),
            );
            if (watchSess !== undefined) {
                const status = projectSessionStatus({
                    lifecycle: watchSess.lifecycle,
                    pendingGateCount: watchSess.gates,
                });
                const activeTyping =
                    status.phase === "running" ||
                    status.phase === "awaiting_model" ||
                    status.phase === "queued";
                this.#onLoopState({
                    ownerId: this.#ownerId,
                    workspaceId: watchSess.workspaceName,
                    sessionName: watchSess.name,
                    state: activeTyping ? "started" : "terminated",
                    phase: status.phase,
                });
                return;
            }
            for (const bound of this.#boundSessions.values()) {
                if (
                    bound.workspaceId === envelope.workspaceId &&
                    bound.sessionId === envelope.data.sessionId
                ) {
                    const fallbackLifecycle =
                        envelope.event === "loop/started" || envelope.event === "loop/gate-settled"
                            ? "running"
                            : envelope.event === "loop/parked"
                              ? "parked"
                              : envelope.event === "loop/terminated"
                                ? "idle"
                                : "running";
                    const fallbackGates =
                        envelope.event === "loop/proposal" || envelope.event === "loop/interaction"
                            ? 1
                            : 0;
                    const status = projectSessionStatus({
                        lifecycle: fallbackLifecycle,
                        pendingGateCount: fallbackGates,
                    });
                    const activeTyping =
                        status.phase === "running" ||
                        status.phase === "awaiting_model" ||
                        status.phase === "queued";
                    this.#onLoopState({
                        ownerId: this.#ownerId,
                        workspaceId: this.#workspaceNamesById.get(bound.workspaceId) ?? bound.workspaceName,
                        sessionName: bound.sessionName,
                        state: activeTyping ? "started" : "terminated",
                        phase: status.phase,
                    });
                    return;
                }
            }
        }
    }

    async #readFullReply(
        workspaceId: number,
        replied: SessionRepliedNotification,
    ): Promise<{ readonly text: string; readonly data?: unknown } | null> {
        try {
            const client = await this.#activeClient();
            const rawRead = await client.action(
                "entry.read",
                { target: replied.uri },
                {
                    workspaceId,
                    workspace: replied.workspaceName,
                    session: replied.sessionName,
                },
            );
            const readRes = Validator.assertEntryReadResult(rawRead);
            if (readRes.status !== 200 || readRes.entry === null) {
                return null;
            }
            const jsonChannel = readRes.entry.channels.json;
            let structuredData: { readonly value: unknown } | null = null;
            if (typeof jsonChannel?.content === "string" && jsonChannel.content.trim().length > 0) {
                try {
                    structuredData = { value: JSON.parse(jsonChannel.content) as unknown };
                } catch {
                    structuredData = null;
                }
            }
            const channel = readRes.entry.channels[""] ?? readRes.entry.channels.body ?? jsonChannel;
            const content =
                typeof channel?.content === "string" && channel.content.trim().length > 0
                    ? channel.content
                    : structuredData !== null
                      ? JSON.stringify(structuredData.value, null, 2)
                      : null;
            if (content === null) {
                return null;
            }
            return {
                text: content,
                ...(structuredData !== null ? { data: structuredData.value } : {}),
            };
        } catch (error) {
            this.#onError?.(this.#ownerId, "reply-read", error);
            return null;
        }
    }

    async #downloadReplyAttachments(
        workspace: string | number,
        sessionName: string,
        descriptors: readonly RawAttachmentDescriptor[],
    ): Promise<{
        readonly attachments: readonly ReplyAttachment[];
        readonly notes: readonly string[];
    }> {
        const attachments: ReplyAttachment[] = [];
        const notes: string[] = [];
        for (const desc of descriptors) {
            try {
                const res = await this.#passiveClient.readEntry({
                    workspace,
                    sessionId: sessionName,
                    target: desc.uri,
                });
                if (res.status !== 200) {
                    notes.push(`[Attachment unavailable: ${desc.name}]`);
                    continue;
                }
                if (res.bytes.byteLength === 0) {
                    notes.push(`[Attachment empty: ${desc.name}]`);
                    continue;
                }
                if (res.bytes.byteLength > this.#maxMediaBytes) {
                    const sizeKb = Math.max(1, Math.round(res.bytes.byteLength / 1024));
                    const limitKb = Math.max(1, Math.round(this.#maxMediaBytes / 1024));
                    notes.push(
                        `[Attachment omitted: ${desc.name} (${sizeKb}KB) — exceeds ${limitKb}KB limit]`,
                    );
                    this.#onError?.(
                        this.#ownerId,
                        "reply-attachment",
                        new Error(
                            `Reply attachment '${desc.name}' (${res.bytes.byteLength} bytes) exceeds limit (${this.#maxMediaBytes} bytes).`,
                        ),
                    );
                    continue;
                }
                const headerMime = stripMimetypeParameters(res.contentType);
                const resolvedMime =
                    headerMime.length > 0 && headerMime !== "application/octet-stream"
                        ? headerMime
                        : (desc.mimeType ?? (headerMime || "application/octet-stream"));
                attachments.push({
                    uri: desc.uri,
                    name: desc.name,
                    mimeType: resolvedMime,
                    bytes: res.bytes,
                });
            } catch (error) {
                this.#onError?.(this.#ownerId, "reply-attachment", error);
                notes.push(`[Attachment unavailable: ${desc.name}]`);
            }
        }
        return { attachments, notes };
    }

    async #handleSessionUpdate(params: UpdateSessionNotification): Promise<void> {
        const update = params.update;
        if (update.sessionUpdate !== "agent_message_chunk") {
            return;
        }
        const plurnkMeta =
            isRecord(update._meta) && isRecord(update._meta.plurnk) ? update._meta.plurnk : null;
        if (plurnkMeta !== null && plurnkMeta.state === "proposed") {
            return;
        }
        const isTextContent =
            isRecord(update.content) &&
            update.content.type === "text" &&
            typeof update.content.text === "string";
        const descriptors =
            plurnkMeta !== null ? normalizeRawAttachmentDescriptors(plurnkMeta.attachments) : [];
        if (!isTextContent && descriptors.length === 0) {
            return;
        }
        const entryId =
            plurnkMeta !== null &&
            typeof plurnkMeta.id === "number" &&
            Number.isSafeInteger(plurnkMeta.id)
                ? plurnkMeta.id
                : null;
        if (
            entryId !== null &&
            (this.#deliveredReplyIds.has(entryId) || this.#inFlightReplyIds.has(entryId))
        ) {
            return;
        }

        const structuredData =
            plurnkMeta !== null &&
            Object.hasOwn(plurnkMeta, "data") &&
            plurnkMeta.data !== undefined
                ? { value: plurnkMeta.data }
                : null;
        const rawText = isTextContent ? (update.content as { readonly text: string }).text : "";
        if (structuredData === null && rawText.trim().length === 0 && descriptors.length === 0) {
            return;
        }
        const op: "send" | "done" | "fail" =
            plurnkMeta?.op === "send" || plurnkMeta?.op === "fail" ? plurnkMeta.op : "done";

        const resolved = await this.#resolveSessionFromAcpId(params.sessionId);
        if (resolved === null) {
            return;
        }
        const coordinate =
            plurnkMeta !== null &&
            typeof plurnkMeta.coordinate === "string" &&
            plurnkMeta.coordinate.length > 0
                ? plurnkMeta.coordinate
                : typeof update.messageId === "string" && update.messageId.length > 0
                  ? update.messageId
                  : null;
        const coordKey =
            coordinate !== null
                ? `${resolved.workspaceName}#${resolved.sessionName}:${coordinate}`
                : null;
        if (this.#isReplyHandledOrInFlight(entryId, coordKey)) {
            return;
        }
        this.#beginReplyInFlight(entryId, coordKey);
        try {
            const wsTarget =
                plurnkMeta !== null &&
                typeof plurnkMeta.workspaceId === "number" &&
                Number.isSafeInteger(plurnkMeta.workspaceId)
                    ? plurnkMeta.workspaceId
                    : resolved.workspaceName;
            const downloaded =
                descriptors.length > 0
                    ? await this.#downloadReplyAttachments(
                          wsTarget,
                          resolved.sessionName,
                          descriptors,
                      )
                    : { attachments: [], notes: [] };
            const combinedText =
                downloaded.notes.length > 0
                    ? [rawText.trim(), ...downloaded.notes].filter((s) => s.length > 0).join("\n")
                    : rawText;
            if (
                structuredData === null &&
                combinedText.trim().length === 0 &&
                downloaded.attachments.length === 0
            ) {
                return;
            }
            if (this.#hasDeliveredReply(entryId, coordKey)) {
                return;
            }
            this.#rememberDeliveredReply(entryId, coordKey);

            const receiptRepliedTo =
                plurnkMeta !== null &&
                isRecord(plurnkMeta.receipt) &&
                Array.isArray(plurnkMeta.receipt.repliedTo)
                    ? plurnkMeta.receipt.repliedTo
                    : null;
            const targetActorId =
                extractDirectAcpActorId(plurnkMeta?.target) ??
                extractDirectAcpActorId(plurnkMeta?.address) ??
                (op === "send" && receiptRepliedTo !== null && receiptRepliedTo.length === 1
                    ? extractDirectAcpActorId(receiptRepliedTo[0])
                    : undefined);
            const origin =
                plurnkMeta?.origin === "model" || plurnkMeta?.origin === "_plurnk"
                    ? plurnkMeta.origin
                    : undefined;

            let replyToMessageId: string | undefined;
            if (targetActorId === undefined) {
                if (plurnkMeta !== null) {
                    if (
                        typeof plurnkMeta.originMessageId === "string" &&
                        plurnkMeta.originMessageId.length > 0
                    ) {
                        replyToMessageId = plurnkMeta.originMessageId;
                    } else if (
                        Array.isArray(plurnkMeta.repliedToMessageIds) &&
                        typeof plurnkMeta.repliedToMessageIds[0] === "string" &&
                        plurnkMeta.repliedToMessageIds[0].length > 0
                    ) {
                        replyToMessageId = plurnkMeta.repliedToMessageIds[0];
                    } else if (
                        typeof plurnkMeta.inReplyTo === "string" &&
                        plurnkMeta.inReplyTo.length > 0
                    ) {
                        replyToMessageId = plurnkMeta.inReplyTo;
                    }
                } else if (typeof update.messageId === "string" && update.messageId.length > 0) {
                    replyToMessageId = update.messageId;
                }
            }

            const text =
                combinedText.trim().length > 0
                    ? combinedText
                    : structuredData !== null
                      ? JSON.stringify(structuredData.value, null, 2)
                      : "";

            try {
                await this.#onReply({
                    ownerId: this.#ownerId,
                    workspaceId: resolved.workspaceName,
                    sessionName: resolved.sessionName,
                    text,
                    ...(structuredData !== null ? { data: structuredData.value } : {}),
                    ...(downloaded.attachments.length > 0
                        ? { attachments: downloaded.attachments }
                        : {}),
                    ...(targetActorId !== undefined ? { targetActorId } : {}),
                    ...(origin !== undefined ? { origin } : {}),
                    op,
                    ...(replyToMessageId !== undefined ? { replyToMessageId } : {}),
                });
            } catch (error) {
                this.#onError?.(this.#ownerId, "reply-delivery", error);
            }
        } finally {
            this.#endReplyInFlight(entryId, coordKey);
        }
    }

    #isReplyHandledOrInFlight(replyId: number | null, coordKey: string | null): boolean {
        if (this.#hasDeliveredReply(replyId, coordKey)) {
            return true;
        }
        if (replyId !== null && this.#inFlightReplyIds.has(replyId)) {
            return true;
        }
        if (coordKey !== null && this.#inFlightReplyCoords.has(coordKey)) {
            return true;
        }
        return false;
    }

    #beginReplyInFlight(replyId: number | null, coordKey: string | null): void {
        if (replyId !== null) {
            this.#inFlightReplyIds.add(replyId);
        }
        if (coordKey !== null) {
            this.#inFlightReplyCoords.add(coordKey);
        }
    }

    #endReplyInFlight(replyId: number | null, coordKey: string | null): void {
        if (replyId !== null) {
            this.#inFlightReplyIds.delete(replyId);
        }
        if (coordKey !== null) {
            this.#inFlightReplyCoords.delete(coordKey);
        }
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

    async appendPassiveStream(
        request: PassiveStreamAppendRequest,
    ): Promise<PassiveStreamResult> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.appendPassiveStream(request);
    }

    async closePassiveStream(request: PassiveStreamCloseRequest): Promise<PassiveStreamResult> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.closePassiveStream(request);
    }

    async setSessionTitle(request: SetSessionTitleRequest): Promise<void> {
        const conn = await this.#getOrCreateConnection(request);
        await conn.setSessionTitle(request);
    }

    async readSessionReference(
        request: SessionReferenceRequest,
    ): Promise<AcpSessionReferenceBinding | null> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.readSessionReference(request.namespace, request.reference);
    }

    async unbindSessionReference(request: SessionReferenceRequest): Promise<boolean> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.unbindSessionReference(request.namespace, request.reference);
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
        return await conn.listSessions(request.workspaceId, request.daemonWorkspaceId);
    }

    async refreshWorkspaceMcpCatalog(request: RefreshWorkspaceMcpRequest): Promise<boolean> {
        const conn = await this.#getOrCreateConnection(request);
        return await conn.refreshWorkspaceMcpCatalog(
            request.workspaceId,
            request.daemonWorkspaceId,
            request.alias,
        );
    }

    async getStorageStatus(
        target: PlurnkTargetCoords,
        options?: { readonly refresh?: boolean },
    ): Promise<ServiceStorageStatus> {
        const conn = await this.#getOrCreateConnection(target);
        return await conn.getStorageStatus(options?.refresh);
    }

    async connectOwner(target: PlurnkTargetCoords): Promise<void> {
        const conn = await this.#getOrCreateConnection(target);
        await conn.connect();
    }

    async #getOrCreateConnection(target: PlurnkTargetCoords): Promise<ServiceConnection> {
        const normalizedOrigin = target.origin.replace(/\/+$/u, "");
        const targetKey =
            target.socketPath !== undefined
                ? `unix:${target.socketPath}|${normalizedOrigin}`
                : normalizedOrigin;
        let conn = this.#connections.get(target.ownerId);
        if (conn !== undefined && conn.targetKey !== targetKey) {
            await conn.stop();
            this.#connections.delete(target.ownerId);
            conn = undefined;
        }
        if (conn === undefined) {
            const fetchImpl =
                target.fetchImpl ??
                (target.socketPath !== undefined
                    ? createUnixSocketFetch(target.socketPath)
                    : (this.#options.fetchImpl ?? globalThis.fetch.bind(globalThis)));
            const authFn =
                target.getAuthToken ??
                (this.#options.getAuthToken !== undefined
                    ? () => this.#options.getAuthToken!(target.ownerId)
                    : undefined);
            conn = new ServiceConnection(
                target.ownerId,
                targetKey,
                normalizedOrigin,
                fetchImpl,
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
