// {§plurnkbot-backend-seam} {§plurnkbot-telegram-bridge}
// Runtime backend seam separating Telegram/ACP bridge mechanics from single-user vs. multi-tenant hosting.
import { timingSafeEqual } from "node:crypto";
import { isValidWorkspaceId } from "../Config.ts";
import type { TelegramParticipant } from "./TelegramClient.ts";

export interface ResolvedPlurnkService {
    readonly origin: string;
    readonly workspacePath?: string;
    readonly getAuthToken?: () => Promise<string | null>;
}

export interface QuotaCheckResult {
    readonly overQuota: boolean;
    readonly message?: string;
}

export interface PlurnkBackend {
    /**
     * Authorize a Telegram participant for bot ownership (DMs, group linking, workspace switching).
     * Return the owning tgid when permitted, or null to refuse.
     */
    authorizeOwner(participant: TelegramParticipant): Promise<string | null>;

    /**
     * Ensure the Plurnk service backing `ownerTgid` is reachable and return connection coordinates.
     * Optional `workspaceId` lets multi-tenant backends provision workspace-specific roots.
     */
    ensureService(ownerTgid: string, workspaceId?: string): Promise<ResolvedPlurnkService>;

    /**
     * Optional pre-prompt quota check. Single-user backends omit this or return `{ overQuota: false }`.
     */
    checkQuota?(ownerTgid: string): Promise<QuotaCheckResult>;

    /**
     * Validate a workspace identifier before creating or selecting a new workspace.
     * Returns an error message string when invalid, or null when valid.
     */
    validateWorkspaceId?(workspaceId: string): string | null;

    /**
     * Optional web deep-link URL for a workspace/session (powers "Review in Web" on proposal cards).
     * Telegram Bot API requires HTTPS URLs on inline keyboard buttons; return null when unavailable.
     */
    buildWebSessionUrl?(workspaceId: string, sessionName: string): string | null;

    /**
     * Optional web UI home URL referenced in /help and group-link greetings.
     */
    readonly webHomeUrl?: string | null;

    /**
     * Authenticate an inbound loopback `/mcp` Bearer token, returning the owning tgid or null.
     */
    authenticateMcpToken?(token: string): Promise<string | null>;

    /**
     * When true, Telegram commands (/workspaces, /bind, /new, /sessions) query live workspaces
     * and sessions directly from plurnk-service via ACP `_plurnk/action`.
     */
    readonly discoverRemoteWorkspaces?: boolean;

    /**
     * Whether unauthorized DM/group-link callers receive a polite refusal message.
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
    readonly ownerTgids: readonly string[];
    readonly authToken?: string | null;
    readonly publicUrl?: string | null;
    readonly mcpToken?: string | null;
    readonly discoverRemoteWorkspaces?: boolean;
}

export class SingleServiceBackend implements PlurnkBackend {
    readonly #plurnkUrl: string;
    readonly #ownerTgids: ReadonlySet<string>;
    readonly #primaryOwnerTgid: string | null;
    readonly #authToken: string | null;
    readonly #publicUrl: string | null;
    readonly #mcpToken: string | null;
    readonly discoverRemoteWorkspaces: boolean;

    constructor(options: SingleServiceBackendOptions) {
        this.#plurnkUrl = options.plurnkUrl.replace(/\/+$/u, "");
        this.#ownerTgids = new Set(options.ownerTgids);
        this.#primaryOwnerTgid = options.ownerTgids[0] ?? null;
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

    async authorizeOwner(participant: TelegramParticipant): Promise<string | null> {
        return this.#ownerTgids.has(participant.tgid) ? participant.tgid : null;
    }

    async ensureService(_ownerTgid: string): Promise<ResolvedPlurnkService> {
        const token = this.#authToken;
        return {
            origin: this.#plurnkUrl,
            ...(token !== null ? { getAuthToken: async () => token } : {}),
        };
    }

    validateWorkspaceId(workspaceId: string): string | null {
        if (!isValidWorkspaceId(workspaceId)) {
            return "Workspace IDs must start with a letter/digit and use only letters, digits, '.', '_' or '-' (max 63 chars).";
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
        if (this.#mcpToken === null || this.#primaryOwnerTgid === null) {
            return null;
        }
        const expected = Buffer.from(this.#mcpToken, "utf8");
        const candidate = Buffer.from(token, "utf8");
        if (expected.byteLength !== candidate.byteLength || !timingSafeEqual(expected, candidate)) {
            return null;
        }
        return this.#primaryOwnerTgid;
    }
}
