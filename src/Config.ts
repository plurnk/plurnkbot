// {§plurnkbot-configuration} {§plurnkbot-runner}
// Configuration boundary: every non-secret default lives in .env.defaults and enters
// exclusively through @plurnk/plurnk-meta Knob with zero reader-local defaults.
import { isValidWorkspaceName } from "@plurnk/plurnk-contracts";
import { ConfigurationError, Knob } from "@plurnk/plurnk-meta";

export type Environment = Readonly<Record<string, string | undefined>>;
export type TelegramTransportMode = "polling" | "webhook";
export type GroupWakePolicy = "all" | "owners";
export type GroupProposalPolicy = "review" | "reject" | "inherit";

const TRANSPORT_MODES: readonly TelegramTransportMode[] = ["polling", "webhook"];
const GROUP_WAKE_POLICIES: readonly GroupWakePolicy[] = ["all", "owners"];
const GROUP_PROPOSAL_POLICIES: readonly GroupProposalPolicy[] = ["review", "reject", "inherit"];
const BOT_HANDLE_PATTERN = /^[A-Za-z][A-Za-z0-9_]{2,31}$/u;
const MCP_ALIAS_PATTERN = /^[a-z][a-z0-9_-]{0,62}$/u;
const TGID_PATTERN = /^[1-9][0-9]{0,19}$/u;
const MAX_TCP_PORT = 65535;
const MIN_POLL_TIMEOUT_SEC = 1;
const MAX_POLL_TIMEOUT_SEC = 50;
const MAX_TELEGRAM_MEDIA_BYTES = 20 * 1024 * 1024;
const MAX_WORKSPACE_NAME_LENGTH = 255;
const MAX_TYPING_INITIAL_DELAY_MS = 10_000;
const MIN_TYPING_INTERVAL_MS = 1_000;
const MAX_TYPING_INTERVAL_MS = 60_000;
const MAX_P2_RESERVE_TOKENS = 25;
const MAX_WAKE_DEBOUNCE_MS = 10_000;
const MAX_STREAM_BATCH_MS = 10_000;
const MAX_STREAM_BATCH_LINES = 200;
const MAX_DELETE_BATCH_MS = 5_000;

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
    readonly allowPublicRooms: boolean;
    readonly allowPublicGroups: boolean;
    readonly groupWake: GroupWakePolicy;
    readonly groupProposals: GroupProposalPolicy;
    readonly typingInitialDelayMs: number;
    readonly typingIntervalMs: number;
    readonly rateLimitP2Reserve: number;
    readonly wakeDebounceMs: number;
    readonly streamBatchMs: number;
    readonly streamBatchMaxLines: number;
    readonly telegramHttp2: boolean;
    readonly deleteBatchMs: number;
    readonly stopTimeoutMs: number;
    readonly dbPath: string;
    readonly secrets: PlurnkbotSecrets;
}

export function isValidWorkspaceId(workspaceId: string): boolean {
    return (
        workspaceId.length <= MAX_WORKSPACE_NAME_LENGTH && isValidWorkspaceName(workspaceId)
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
    const items = Knob.list(name, env);
    const seen = new Set<string>();
    const out: string[] = [];
    for (const tgid of items) {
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

function readBoundedInt(name: string, min: number, max: number, env: Environment): number {
    const value = Knob.integer(name, min, env);
    if (value > max) {
        throw new ConfigurationError(
            name,
            `${name} must be between ${min} and ${max}; got ${value}.`,
        );
    }
    return value;
}

export function readConfig(env: Environment = process.env): PlurnkbotConfig {
    const plurnkUrl = readRequiredHttpOrigin("PLURNK_URL", env);
    const plurnkPublicUrl = readOptionalHttpOrigin("PLURNK_PUBLIC_URL", env);
    const ownerTgids = readOwnerTgids("PLURNKBOT_OWNER_TGIDS", env);
    const botHandle = readOptionalBotHandle("PLURNKBOT_BOT_HANDLE", env);
    const telegramApiOrigin = readRequiredHttpOrigin("PLURNKBOT_TELEGRAM_API_ORIGIN", env);
    const transport = Knob.choice("PLURNKBOT_TRANSPORT", TRANSPORT_MODES, env);
    const pollTimeoutSec = readBoundedInt(
        "PLURNKBOT_POLL_TIMEOUT_SEC",
        MIN_POLL_TIMEOUT_SEC,
        MAX_POLL_TIMEOUT_SEC,
        env,
    );
    const pollDropPending = Knob.flag("PLURNKBOT_POLL_DROP_PENDING", env);
    const host = readRequiredText("PLURNKBOT_HOST", env);
    const port = readPort("PLURNKBOT_PORT", env);
    const publicOrigin = readOptionalHttpOrigin("PLURNKBOT_PUBLIC_ORIGIN", env);
    const telegramSetWebhook = Knob.flag("PLURNKBOT_TELEGRAM_SET_WEBHOOK", env);
    const mcpEnabled = Knob.flag("PLURNKBOT_MCP_ENABLED", env);
    const mcpAlias = readMcpAlias("PLURNKBOT_MCP_ALIAS", env);
    const maxMediaBytes = readMaxMediaBytes("PLURNKBOT_MAX_MEDIA_BYTES", env);
    const allowPublicRooms =
        Knob.flag("PLURNKBOT_ALLOW_PUBLIC_ROOMS", env) ||
        Knob.flag("PLURNKBOT_ALLOW_PUBLIC_GROUPS", env);
    const allowPublicGroups = allowPublicRooms;
    const groupWake = Knob.choice("PLURNKBOT_GROUP_WAKE", GROUP_WAKE_POLICIES, env);
    const groupProposals = Knob.choice("PLURNKBOT_GROUP_PROPOSALS", GROUP_PROPOSAL_POLICIES, env);
    const typingInitialDelayMs = readBoundedInt(
        "PLURNKBOT_TYPING_INITIAL_DELAY_MS",
        0,
        MAX_TYPING_INITIAL_DELAY_MS,
        env,
    );
    const typingIntervalMs = readBoundedInt(
        "PLURNKBOT_TYPING_INTERVAL_MS",
        MIN_TYPING_INTERVAL_MS,
        MAX_TYPING_INTERVAL_MS,
        env,
    );
    const rateLimitP2Reserve = readBoundedInt(
        "PLURNKBOT_RATE_LIMIT_P2_RESERVE",
        0,
        MAX_P2_RESERVE_TOKENS,
        env,
    );
    const wakeDebounceMs = readBoundedInt(
        "PLURNKBOT_WAKE_DEBOUNCE_MS",
        0,
        MAX_WAKE_DEBOUNCE_MS,
        env,
    );
    const streamBatchMs = readBoundedInt(
        "PLURNKBOT_STREAM_BATCH_MS",
        0,
        MAX_STREAM_BATCH_MS,
        env,
    );
    const streamBatchMaxLines = readBoundedInt(
        "PLURNKBOT_STREAM_BATCH_MAX_LINES",
        1,
        MAX_STREAM_BATCH_LINES,
        env,
    );
    const telegramHttp2 = Knob.flag("PLURNKBOT_TELEGRAM_HTTP2", env);
    const deleteBatchMs = readBoundedInt(
        "PLURNKBOT_DELETE_BATCH_MS",
        0,
        MAX_DELETE_BATCH_MS,
        env,
    );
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
        allowPublicRooms,
        allowPublicGroups,
        groupWake,
        groupProposals,
        typingInitialDelayMs,
        typingIntervalMs,
        rateLimitP2Reserve,
        wakeDebounceMs,
        streamBatchMs,
        streamBatchMaxLines,
        telegramHttp2,
        deleteBatchMs,
        stopTimeoutMs,
        dbPath,
        secrets,
    });
}
