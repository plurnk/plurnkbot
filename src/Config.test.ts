import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ConfigurationError } from "@plurnk/plurnk-meta";
import { isValidWorkspaceId, readConfig } from "./Config.ts";

describe("{§plurnkbot-configuration} Configuration boundary", () => {
    it("{§plurnkbot-configuration} reads clean defaults from .env.defaults for single-user polling", () => {
        const config = readConfig({
            ...process.env,
            PLURNKBOT_OWNER_TGIDS: "1001, 2002, 1001",
            PLURNKBOT_BOT_HANDLE: "@my_local_bot",
            TELEGRAM_BOT_TOKEN: "123456:secret-token",
            PLURNK_AUTH_TOKEN: "plurnk-secret",
            PLURNKBOT_MCP_TOKEN: "mcp-secret",
        });

        assert.equal(config.plurnkUrl, "http://127.0.0.1:1066");
        assert.equal(config.plurnkPublicUrl, null);
        assert.deepEqual(config.ownerTgids, ["1001", "2002"]);
        assert.equal(config.botHandle, "my_local_bot");
        assert.equal(config.transport, "polling");
        assert.equal(config.pollTimeoutSec, 30);
        assert.equal(config.pollDropPending, false);
        assert.equal(config.mcpEnabled, false);
        assert.equal(config.mcpAlias, "plurnkbot");
        assert.equal(config.maxMediaBytes, 10 * 1024 * 1024);
        assert.equal(config.allowPublicRooms, false);
        assert.equal(config.allowPublicGroups, false);
        const publicConfig = readConfig({
            ...process.env,
            PLURNKBOT_ALLOW_PUBLIC_ROOMS: "1",
        });
        assert.equal(publicConfig.allowPublicRooms, true);
        assert.equal(publicConfig.allowPublicGroups, true);
        assert.equal(config.groupWake, "all");
        assert.equal(config.groupProposals, "review");
        assert.equal(config.typingInitialDelayMs, 400);
        assert.equal(config.typingIntervalMs, 4800);
        assert.equal(config.rateLimitP2Reserve, 8);
        assert.equal(config.wakeDebounceMs, 800);
        assert.equal(config.streamBatchMs, 500);
        assert.equal(config.streamBatchMaxLines, 25);
        assert.equal(config.telegramHttp2, true);
        assert.equal(config.deleteBatchMs, 250);
        assert.equal(config.secrets.telegramBotToken, "123456:secret-token");
        assert.equal(config.secrets.plurnkAuthToken, "plurnk-secret");
        assert.equal(config.secrets.mcpToken, "mcp-secret");
    });

    it("{§plurnkbot-configuration} rejects invalid origins, handles, owner IDs, poll timeouts, and missing webhook origin", () => {
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNK_URL: "http://127.0.0.1:1066/trailing",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNK_PUBLIC_URL: "ftp://example.com",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_OWNER_TGIDS: "not-a-number",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_BOT_HANDLE: "1bad",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_TRANSPORT: "sse",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_POLL_TIMEOUT_SEC: "99",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_TRANSPORT: "webhook",
                    PLURNKBOT_PUBLIC_ORIGIN: "",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_PORT: "70000",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_MCP_ALIAS: "9bad/alias",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_MAX_MEDIA_BYTES: String(25 * 1024 * 1024),
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_GROUP_WAKE: "admins",
                }),
            ConfigurationError,
        );
        assert.throws(
            () =>
                readConfig({
                    ...process.env,
                    PLURNKBOT_GROUP_PROPOSALS: "accept",
                }),
            ConfigurationError,
        );

        const hardened = readConfig({
            ...process.env,
            PLURNKBOT_ALLOW_PUBLIC_GROUPS: "1",
            PLURNKBOT_GROUP_WAKE: "owners",
            PLURNKBOT_GROUP_PROPOSALS: "reject",
        });
        assert.equal(hardened.allowPublicGroups, true);
        assert.equal(hardened.groupWake, "owners");
        assert.equal(hardened.groupProposals, "reject");

        const inherited = readConfig({
            ...process.env,
            PLURNKBOT_GROUP_PROPOSALS: "inherit",
        });
        assert.equal(inherited.groupProposals, "inherit");
    });

    it("{§plurnkbot-configuration} validates workspace identifiers safely using canonical plurnk-contracts rules", () => {
        assert.equal(isValidWorkspaceId("plurnkbot"), true);
        assert.equal(isValidWorkspaceId("plurnk.web"), true);
        assert.equal(isValidWorkspaceId("tg-100123"), true);
        assert.equal(isValidWorkspaceId("team/backend"), true);
        assert.equal(isValidWorkspaceId("foo..bar"), true);
        assert.equal(isValidWorkspaceId(""), false);
        assert.equal(isValidWorkspaceId("12345"), false);
        assert.equal(isValidWorkspaceId("."), false);
        assert.equal(isValidWorkspaceId(".."), false);
        assert.equal(isValidWorkspaceId("a/../b"), false);
    });
});
