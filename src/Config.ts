// {§plurnkbot-configuration} {§plurnkbot-runner}
// Configuration boundary: every non-secret default lives in .env.defaults and enters
// exclusively through @plurnk/plurnk-meta Knob with zero reader-local defaults.
import { ConfigurationError, Knob } from "@plurnk/plurnk-meta";

export type Environment = Readonly<Record<string, string | undefined>>;
export type TelegramTransportMode = "polling" | "webhook";
export type GroupWakePolicy = "all" | "owners";
export type GroupProposalPolicy = "review" | "reject" | "inherit";

const BOT_HANDLE_PATTERN = /^[A-Za-z][A-Za-z0-9_]{2,31}$/u;
const MCP_ALIAS_PATTERN = /^[a-z][a-z0-9_-]{0,62}$/u;
const TGID_PATTERN = /^[1-9][0-9]{0,19}$/u;
const WORKSPACE_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/u;
const MAX_TCP_PORT = 65535;
const MIN_POLL_TIMEOUT_SEC = 1;
const MAX_POLL_TIMEOUT_SEC = 50;
const MAX_TELEGRAM_MEDIA_BYTES = 20 * 1024 * 1024;

export interface PlurnkbotSecrets {
    readonly telegramBotToken: string | null;
    readonly plurnkAuthToken: string | null;
    readonly mcpToken: string | null;
}

export interface PlurnkbotConfig {
    readonly plurnkUrl: string;
    readonly plurnkPublicUrl: string | null;
    readonly ownerTgids: readonly string[];
    readonly botHandle: string | null;
    readonly telegramApiOrigin: string;
    readonly transport: TelegramTransportMode;
    readonly pollTimeoutSec: number;
    readonly pollDropPending: boolean;
    readonly host: string;
    readonly port: number;
    readonly publicOrigin: string | null;
    readonly telegramSetWebhook: boolean;
    readonly mcpEnabled: boolean;
    readonly mcpAlias: string;
    readonly maxMediaBytes: number;
    readonly allowPublicGroups: boolean;
    readonly groupWake: GroupWakePolicy;
    readonly groupProposals: GroupProposalPolicy;
    readonly stopTimeoutMs: number;
    readonly dbPath: string;
    readonly secrets: PlurnkbotSecrets;
}

export function isValidWorkspaceId(workspaceId: string): boolean {
    return (
        WORKSPACE_ID_PATTERN.test(workspaceId) &&
        workspaceId !== "." &&
        workspaceId !== ".." &&
        !workspaceId.includes("..")
    );
}

function readRequiredText(name: string, env: Environment): string {
    const value = Knob.text(name, env).trim();
    if (value.length === 0) {
        throw new ConfigurationError(name, `${name} must not be empty.`);
    }
    return value;
}

function readOptionalText(name: string, env: Environment): string | null {
    const value = Knob.text(name, env).trim();
    return value.length > 0 ? value : null;
}

function readOptionalSecret(name: string, env: Environment): string | null {
    const raw = env[name];
    if (raw === undefined) return null;
    const trimmed = raw.trim();
    return trimmed.length > 0 ? trimmed : null;
}

function validateHttpOrigin(name: string, raw: string): string {
    let parsed: URL;
    try {
        parsed = new URL(raw);
    } catch (cause) {
        throw new ConfigurationError(
            name,
            `${name} must be a valid http(s) origin; got ${JSON.stringify(raw)}.`,
            { cause },
        );
    }
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
        throw new ConfigurationError(
            name,
            `${name} must use http: or https:; got ${JSON.stringify(parsed.protocol)}.`,
        );
    }
    if (
        parsed.username.length > 0 ||
        parsed.password.length > 0 ||
        (parsed.pathname !== "/" && parsed.pathname !== "") ||
        parsed.search.length > 0 ||
        parsed.hash.length > 0 ||
        raw.endsWith("/")
    ) {
        throw new ConfigurationError(
            name,
            `${name} must be a bare origin without credentials, path, query, hash, or trailing slash; got ${JSON.stringify(raw)}.`,
        );
    }
    return parsed.origin;
}

function readRequiredHttpOrigin(name: string, env: Environment): string {
    return validateHttpOrigin(name, readRequiredText(name, env));
}

function readOptionalHttpOrigin(name: string, env: Environment): string | null {
    const raw = readOptionalText(name, env);
    return raw === null ? null : validateHttpOrigin(name, raw);
}

function readPort(name: string, env: Environment): number {
    const port = Knob.integer(name, 0, env);
    if (port > MAX_TCP_PORT) {
        throw new ConfigurationError(
            name,
            `${name} must be between 0 and ${MAX_TCP_PORT}; got ${port}.`,
        );
    }
    return port;
}

function readOptionalBotHandle(name: string, env: Environment): string | null {
    const raw = readOptionalText(name, env);
    if (raw === null) return null;
    const handle = raw.startsWith("@") ? raw.slice(1) : raw;
    if (!BOT_HANDLE_PATTERN.test(handle)) {
        throw new ConfigurationError(
            name,
            `${name} must be a valid Telegram bot handle; got ${JSON.stringify(raw)}.`,
        );
    }
    return handle;
}

function readOwnerTgids(name: string, env: Environment): readonly string[] {
    const raw = readOptionalText(name, env);
    if (raw === null) return Object.freeze([]);
    const seen = new Set<string>();
    const out: string[] = [];
    for (const part of raw.split(",")) {
        const tgid = part.trim();
        if (tgid.length === 0) continue;
        if (!TGID_PATTERN.test(tgid)) {
            throw new ConfigurationError(
                name,
                `${name} contains invalid Telegram numeric user ID ${JSON.stringify(tgid)}.`,
            );
        }
        if (!seen.has(tgid)) {
            seen.add(tgid);
            out.push(tgid);
        }
    }
    return Object.freeze(out);
}

function readTransportMode(name: string, env: Environment): TelegramTransportMode {
    const raw = readRequiredText(name, env).toLowerCase();
    if (raw === "polling" || raw === "webhook") {
        return raw;
    }
    throw new ConfigurationError(
        name,
        `${name} must be "polling" or "webhook"; got ${JSON.stringify(raw)}.`,
    );
}

function readMcpAlias(name: string, env: Environment): string {
    const raw = readRequiredText(name, env).toLowerCase();
    if (!MCP_ALIAS_PATTERN.test(raw)) {
        throw new ConfigurationError(
            name,
            `${name} must start with a letter and contain only letters, digits, '_' or '-' (max 63 chars); got ${JSON.stringify(raw)}.`,
        );
    }
    return raw;
}

function readMaxMediaBytes(name: string, env: Environment): number {
    const value = Knob.integer(name, 1, env);
    if (value > MAX_TELEGRAM_MEDIA_BYTES) {
        throw new ConfigurationError(
            name,
            `${name} must be between 1 and ${MAX_TELEGRAM_MEDIA_BYTES} bytes; got ${value}.`,
        );
    }
    return value;
}

function readGroupWakePolicy(name: string, env: Environment): GroupWakePolicy {
    const raw = readRequiredText(name, env).toLowerCase();
    if (raw === "all" || raw === "owners") {
        return raw;
    }
    throw new ConfigurationError(
        name,
        `${name} must be "all" or "owners"; got ${JSON.stringify(raw)}.`,
    );
}

function readGroupProposalPolicy(name: string, env: Environment): GroupProposalPolicy {
    const raw = readRequiredText(name, env).toLowerCase();
    if (raw === "review" || raw === "reject" || raw === "inherit") {
        return raw;
    }
    throw new ConfigurationError(
        name,
        `${name} must be "review", "reject", or "inherit"; got ${JSON.stringify(raw)}.`,
    );
}

export function readConfig(env: Environment = process.env): PlurnkbotConfig {
    const plurnkUrl = readRequiredHttpOrigin("PLURNK_URL", env);
    const plurnkPublicUrl = readOptionalHttpOrigin("PLURNK_PUBLIC_URL", env);
    const ownerTgids = readOwnerTgids("PLURNKBOT_OWNER_TGIDS", env);
    const botHandle = readOptionalBotHandle("PLURNKBOT_BOT_HANDLE", env);
    const telegramApiOrigin = readRequiredHttpOrigin("PLURNKBOT_TELEGRAM_API_ORIGIN", env);
    const transport = readTransportMode("PLURNKBOT_TRANSPORT", env);
    const pollTimeoutSec = Knob.integer("PLURNKBOT_POLL_TIMEOUT_SEC", MIN_POLL_TIMEOUT_SEC, env);
    if (pollTimeoutSec > MAX_POLL_TIMEOUT_SEC) {
        throw new ConfigurationError(
            "PLURNKBOT_POLL_TIMEOUT_SEC",
            `PLURNKBOT_POLL_TIMEOUT_SEC must be between ${MIN_POLL_TIMEOUT_SEC} and ${MAX_POLL_TIMEOUT_SEC}; got ${pollTimeoutSec}.`,
        );
    }
    const pollDropPending = Knob.flag("PLURNKBOT_POLL_DROP_PENDING", env);
    const host = readRequiredText("PLURNKBOT_HOST", env);
    const port = readPort("PLURNKBOT_PORT", env);
    const publicOrigin = readOptionalHttpOrigin("PLURNKBOT_PUBLIC_ORIGIN", env);
    const telegramSetWebhook = Knob.flag("PLURNKBOT_TELEGRAM_SET_WEBHOOK", env);
    const mcpEnabled = Knob.flag("PLURNKBOT_MCP_ENABLED", env);
    const mcpAlias = readMcpAlias("PLURNKBOT_MCP_ALIAS", env);
    const maxMediaBytes = readMaxMediaBytes("PLURNKBOT_MAX_MEDIA_BYTES", env);
    const allowPublicGroups = Knob.flag("PLURNKBOT_ALLOW_PUBLIC_GROUPS", env);
    const groupWake = readGroupWakePolicy("PLURNKBOT_GROUP_WAKE", env);
    const groupProposals = readGroupProposalPolicy("PLURNKBOT_GROUP_PROPOSALS", env);
    const stopTimeoutMs = Knob.integer("PLURNKBOT_STOP_TIMEOUT_MS", 1, env);
    const dbPath = readRequiredText("PLURNKBOT_DB_PATH", env);

    if (transport === "webhook" && publicOrigin === null) {
        throw new ConfigurationError(
            "PLURNKBOT_PUBLIC_ORIGIN",
            "PLURNKBOT_PUBLIC_ORIGIN is required when PLURNKBOT_TRANSPORT=webhook.",
        );
    }

    const secrets: PlurnkbotSecrets = Object.freeze({
        telegramBotToken: readOptionalSecret("TELEGRAM_BOT_TOKEN", env),
        plurnkAuthToken: readOptionalSecret("PLURNK_AUTH_TOKEN", env),
        mcpToken: readOptionalSecret("PLURNKBOT_MCP_TOKEN", env),
    });

    return Object.freeze({
        plurnkUrl,
        plurnkPublicUrl,
        ownerTgids,
        botHandle,
        telegramApiOrigin,
        transport,
        pollTimeoutSec,
        pollDropPending,
        host,
        port,
        publicOrigin,
        telegramSetWebhook,
        mcpEnabled,
        mcpAlias,
        maxMediaBytes,
        allowPublicGroups,
        groupWake,
        groupProposals,
        stopTimeoutMs,
        dbPath,
        secrets,
    });
}
