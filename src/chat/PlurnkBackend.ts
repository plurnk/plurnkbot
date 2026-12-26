// {§plurnkbot-backend-seam} {§plurnkbot-chat-bridge}
// Runtime backend seam separating chat/ACP bridge mechanics from single-user vs. multi-tenant hosting.
import { timingSafeEqual } from "node:crypto";
import { validateWorkspaceName } from "@plurnk/plurnk-contracts";
import type { ChatEngine, ChatParticipant } from "./ChatAdapter.ts";

export interface ResolvedPlurnkService {
    readonly origin: string;
    readonly socketPath?: string;
    readonly fetchImpl?: typeof globalThis.fetch;
    readonly workspacePath?: string;
    readonly getAuthToken?: () => Promise<string | null>;
}

export interface QuotaCheckResult {
    readonly overQuota: boolean;
    readonly message?: string;
}

export interface PlurnkBackend {
    /**
     * Authorize a chat participant for bot ownership (DMs, room linking, workspace switching).
     * Return the canonical owning ownerId when permitted, or null to refuse.
     */
    authorizeOwner(participant: ChatParticipant): Promise<string | null>;

    /**
     * Resolve the engine-native userId for an authorized ownerId on a given chat engine
     * (used to deliver proactive DMs, proposals, and elicitations).
     * Defaults to ownerId when omitted (single-engine 1:1 identity).
     */
    resolveOwnerChatUserId?(ownerId: string, engine: ChatEngine): Promise<string | null>;

    /**
     * Ensure the Plurnk service backing `ownerId` is reachable and return connection coordinates.
     * Optional `workspaceId` lets multi-tenant backends provision workspace-specific roots.
     */
    ensureService(ownerId: string, workspaceId?: string): Promise<ResolvedPlurnkService>;

    /**
     * Optional pre-prompt quota check. Single-user backends omit this or return `{ overQuota: false }`.
     */
    checkQuota?(ownerId: string): Promise<QuotaCheckResult>;

    /**
     * Validate a workspace identifier before creating or selecting a new workspace.
     * Returns an error message string when invalid, or null when valid.
     */
    validateWorkspaceId?(workspaceId: string): string | null;

    /**
     * Optional web deep-link URL for a workspace/session (powers "Review in Web" on proposal cards).
     */
    buildWebSessionUrl?(workspaceId: string, sessionName: string): string | null;

    /**
     * Optional web UI home URL referenced in /help and room-link greetings.
     */
    readonly webHomeUrl?: string | null;

    /**
     * Optional recovery hint appended strictly to owner-only storage-quota-exceeded (507) notices.
     * Unset on single-user backends; never shown in group rooms or inline replies.
     */
    readonly ownerStorageExceededHint?: string | null;

    /**
     * Authenticate an inbound loopback `/mcp` Bearer token, returning the owning ownerId or null.
     */
    authenticateMcpToken?(token: string): Promise<string | null>;

    /**
     * When true, chat commands (/workspaces, /bind, /new, /sessions) query live workspaces
     * and sessions directly from plurnk-service via ACP `_plurnk/action`.
     */
    readonly discoverRemoteWorkspaces?: boolean;

    /**
     * Whether unauthorized DM/room-link callers receive a polite refusal message.
     * Defaults to true.
     */
    readonly announceRefusal?: boolean;
}

export function buildWebSessionUrl(
    publicOrigin: string,
    workspaceId: string,
    sessionName: string,
): string {
    const origin = publicOrigin.replace(/\/+$/u, "");
    const encodedWorkspace = workspaceId.split("/").map(encodeURIComponent).join("/");
    return `${origin}/~/${encodedWorkspace}#${encodeURIComponent(sessionName)}`;
}

export interface SingleServiceBackendOptions {
    readonly plurnkUrl: string;
    readonly socketPath?: string;
    readonly ownerIds: readonly string[];
    readonly authToken?: string | null;
    readonly publicUrl?: string | null;
    readonly mcpToken?: string | null;
    readonly discoverRemoteWorkspaces?: boolean;
}

export class SingleServiceBackend implements PlurnkBackend {
    readonly #plurnkUrl: string;
    readonly #socketPath: string | undefined;
    readonly #ownerIds: ReadonlySet<string>;
    readonly #primaryOwnerId: string | null;
    readonly #authToken: string | null;
    readonly #publicUrl: string | null;
    readonly #mcpToken: string | null;
    readonly discoverRemoteWorkspaces: boolean;

    constructor(options: SingleServiceBackendOptions) {
        this.#plurnkUrl = options.plurnkUrl.replace(/\/+$/u, "");
        this.#socketPath = options.socketPath;
        this.#ownerIds = new Set(options.ownerIds);
        this.#primaryOwnerId = options.ownerIds[0] ?? null;
        this.#authToken = options.authToken ?? null;
        this.#publicUrl =
            options.publicUrl !== undefined && options.publicUrl !== null
                ? options.publicUrl.replace(/\/+$/u, "")
                : null;
        this.#mcpToken = options.mcpToken ?? null;
        this.discoverRemoteWorkspaces = options.discoverRemoteWorkspaces ?? true;
    }

    get webHomeUrl(): string | null {
        return this.#publicUrl;
    }

    async authorizeOwner(participant: ChatParticipant): Promise<string | null> {
        return this.#ownerIds.has(participant.userId) ? participant.userId : null;
    }

    async ensureService(_ownerId: string): Promise<ResolvedPlurnkService> {
        const token = this.#authToken;
        return {
            origin: this.#plurnkUrl,
            ...(this.#socketPath !== undefined ? { socketPath: this.#socketPath } : {}),
            ...(token !== null ? { getAuthToken: async () => token } : {}),
        };
    }

    validateWorkspaceId(workspaceId: string): string | null {
        const result = validateWorkspaceName(workspaceId, "workspace");
        if (!result.ok) {
            return `${result.detail} ${result.recovery}`;
        }
        if (workspaceId.length > 255) {
            return "Workspace names must be at most 255 characters.";
        }
        return null;
    }

    buildWebSessionUrl(workspaceId: string, sessionName: string): string | null {
        if (this.#publicUrl === null || !this.#publicUrl.startsWith("https://")) {
            return null;
        }
        return buildWebSessionUrl(this.#publicUrl, workspaceId, sessionName);
    }

    async authenticateMcpToken(token: string): Promise<string | null> {
        if (this.#mcpToken === null || this.#primaryOwnerId === null) {
            return null;
        }
        const expected = Buffer.from(this.#mcpToken, "utf8");
        const candidate = Buffer.from(token, "utf8");
        if (expected.byteLength !== candidate.byteLength || !timingSafeEqual(expected, candidate)) {
            return null;
        }
        return this.#primaryOwnerId;
    }
}
