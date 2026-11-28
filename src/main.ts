#!/usr/bin/env node
// {§plurnkbot-runner}
// Standalone CLI entrypoint for @plurnk/plurnkbot.
import { readConfig } from "./Config.ts";
import Plurnkbot from "./Plurnkbot.ts";

if (process.argv.includes("--help") || process.argv.includes("-h")) {
    process.stdout.write(
        [
            "plurnkbot — Self-hosted Telegram bot for Plurnk",
            "",
            "Required environment variables:",
            "  TELEGRAM_BOT_TOKEN      Bot token from @BotFather",
            "  PLURNKBOT_OWNER_TGIDS   Comma-separated authorized numeric Telegram user ID(s)",
            "",
            "Common optional environment variables:",
            "  PLURNK_URL              Target plurnk-service origin (default: http://127.0.0.1:1066)",
            "  PLURNK_AUTH_TOKEN       Optional bearer token for authenticated plurnk-service",
            "  PLURNK_PUBLIC_URL       Optional https:// plurnk-web origin for Review-in-Web buttons",
            "  PLURNKBOT_BOT_HANDLE    Bot username without @ (auto-discovered via getMe when empty)",
            "  PLURNKBOT_TRANSPORT     polling (default) or webhook",
            "  PLURNKBOT_MCP_ENABLED          1 to expose loopback /mcp tools (requires PLURNKBOT_MCP_TOKEN)",
            "  PLURNKBOT_ALLOW_PUBLIC_GROUPS  1 to allow public @username groups (default: 0)",
            "  PLURNKBOT_GROUP_WAKE           Group wake policy: all (default) or owners",
            "  PLURNKBOT_GROUP_PROPOSALS      Group workspace proposals: review (default), reject, or inherit",
            "  PLURNKBOT_DB_PATH              SQLite state path (default: data/plurnkbot.db)",
            "",
        ].join("\n"),
    );
    process.exit(0);
}

const config = readConfig();
const app = new Plurnkbot({
    config,
    onDiagnostic(event) {
        process.stderr.write(`${JSON.stringify(event)}\n`);
    },
});
const summary = await app.start();
process.stdout.write(
    `Plurnkbot @${summary.botHandle} started (${summary.transport}) -> ${config.plurnkUrl}\n`,
);
if (summary.httpUrl !== null) {
    process.stdout.write(`HTTP listener: ${summary.httpUrl}\n`);
}
if (summary.mcpUrl !== null) {
    process.stdout.write(
        `MCP server: ${summary.mcpUrl} (configure PLURNK_MCP_${config.mcpAlias} with X-Plurnk-Workspace=\${PLURNK_WORKSPACE} and Bearer $PLURNKBOT_MCP_TOKEN)\n`,
    );
}

const shutdown = async (signal: string): Promise<void> => {
    process.stdout.write(`Received ${signal}; stopping Plurnkbot...\n`);
    await app.stop();
    process.exit(0);
};

process.once("SIGINT", () => {
    void shutdown("SIGINT");
});
process.once("SIGTERM", () => {
    void shutdown("SIGTERM");
});
