# plurnkbot

Self-hosted Telegram bot and embeddable Telegram-to-Plurnk ACP bridge for [`plurnk-service`](https://github.com/plurnk/plurnk-service).

Talk to your own Plurnk workspaces from Telegram DMs, private groups, and Forum Topics — with zero public domain, TLS certificate, or reverse proxy required.

## Features

- **2-minute personal setup:** Connects straight to your existing `plurnk-service` (`http://127.0.0.1:1066`) over Telegram long-polling (`getUpdates`) — works behind NAT on a laptop, homelab, or VPS.
- **Native workspace & group binding:**
  - `/workspaces` in DM discovers your live Plurnk workspaces (`workspace.list`) with 1-tap inline switching.
  - `/bind` in any Telegram group lets you attach that group to an existing Plurnk workspace (e.g. a repo workspace) via inline buttons, or create a new one.
  - `/sessions` switches the active DM session (`#dm`, `#main`, etc.) on the fly.
- **Forum Topics ↔ Plurnk sessions:** Enable Topics in a Telegram group and each topic maps 1:1 to a dedicated Plurnk session (`#topic-<id>`), with topic titles carried into context.
- **Inline proposal approvals:** Approve or reject gated Plurnk actions directly inside Telegram (`✅ Approve` / `❌ Reject`, plus optional `🌐 Review in Web`), raced natively with `plurnk-web`.
- **Multimodal media & lazy voice/image recall:** Photos, voice notes (`audio/ogg`), audio files, PDFs, static stickers, and text documents sent in DMs, `@mentions`, or replied-to wakes flow natively over ACP `session/prompt` into `session://<session>/attachments/...`. Untagged group media is indexed with zero downloads or daemon wakes and linked in `session://<session>/transcript/YYYY-MM-DD.jsonl` as lazy MCP resource URIs (`<plurnkbot:///resources/...>`) fetched on demand only when the model reads them.
- **Telegram-native polish:** Safe Markdown → HTML formatting, continuous topic-aware typing indicators, `👀` wake reactions, full-chat transcript hoovering into `session://<session>/transcript/YYYY-MM-DD.jsonl`, and structured durable actor attribution.
- **Optional proactive MCP tools & media resources:** Expose loopback `/mcp` (`send_message`, `react`, `room_info`, plus chat-scoped `telegram://media/{messageId}` resources) so Plurnk agents can proactively message, react, or lazily inspect earlier group media.
- **Embeddable library:** Exported with clean `PlurnkBackend` and `TelegramStateStore` seams for multi-tenant or custom deployments.

## Quickstart

### 1. Create a Telegram bot

1. Message `@BotFather` and run `/newbot` to get your `TELEGRAM_BOT_TOKEN`.
2. *(Recommended for group chats)* In `@BotFather`, run `/setprivacy` → choose your bot → **Disable** so Plurnk can join groups as a regular non-admin member, wake on `@mentions`, and hoover untagged group messages into the room transcript (it still only wakes and runs inference when mentioned, replied to, or commanded).
   - *Permissions note:* Telegram displays *"This bot is able to manage a group or channel"* for any bot with BotFather's **Allow Groups** enabled, even when zero admin rights are requested. `plurnkbot` requests **no** default admin permissions and contains zero moderation API calls (it cannot delete, ban, pin, or alter group settings).
   - If you prefer to leave Privacy Mode **Enabled** for per-group opt-in, Telegram restricts regular-member bots to `/commands` and direct replies (blocking untagged chatter and plain `@mentions`); promoting the bot to admin with all destructive permissions unchecked restores full room visibility. `plurnkbot` detects `can_read_all_group_messages` via `getMe` and adjusts its group disclosure honestly in either mode.
3. Find your numeric Telegram user ID (e.g. via `@userinfobot`).

### 2. Run against your local `plurnk-service`

```bash
npm install
npm run build

export TELEGRAM_BOT_TOKEN="123456:your-bot-token"
export PLURNKBOT_OWNER_TGIDS="123456789"
npm start
```

That's it:
- Connects to `PLURNK_URL=http://127.0.0.1:1066` by default.
- Auto-discovers your bot's `@username` via Telegram `getMe`.
- Uses long-polling (`PLURNKBOT_TRANSPORT=polling`) with no open listening ports.
- Refuses DMs and group links from any Telegram ID not listed in `PLURNKBOT_OWNER_TGIDS`.

### 3. Optional: Enable proactive MCP tools

Enable the loopback-only `/mcp` server so Plurnk can call `send_message`, `react`, and `room_info`:

```bash
export PLURNKBOT_MCP_ENABLED=1
export PLURNKBOT_MCP_TOKEN="choose-a-strong-random-token"
```

Then configure `plurnk-service` with:

```bash
PLURNK_MCP_plurnkbot='{"type":"streamable-http","url":"http://127.0.0.1:3500/mcp","headers":{"Authorization":"Bearer YOUR_MCP_TOKEN","X-Plurnk-Workspace":"${PLURNK_WORKSPACE}"}}'
```

## Configuration

Every non-secret default is documented in [`.env.defaults`](.env.defaults). Put non-secret overrides in `.env` and secrets (`TELEGRAM_BOT_TOKEN`, optional `PLURNK_AUTH_TOKEN`, `PLURNKBOT_MCP_TOKEN`) in a `0600` `.env.keys` file or your shell environment.

Run `node dist/main.js --help` for a summary of environment variables.

## Development & Verification

```bash
npm install
npm test
```

## License

[MIT](LICENSE)
