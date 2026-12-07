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
- **Inline mode (`@yourbot <query>`):** Ask Plurnk from *any* Telegram chat with zero-wake typing previews, read-only `#inline` session isolation (with Telegram's 4,096-character single-message constraint communicated natively via ACP v2 `systemPrompt` → `session://inline/AGENTS.md`), in-place `editMessageText` updates, tag-safe HTML truncation, and optional website deep-link buttons.
- **Private-DM proposal approvals:** Approve or reject gated Plurnk actions directly inside your private Telegram DM (`✅ Approve` / `❌ Reject`, plus optional `🌐 Review in Web`), raced natively with `plurnk-web` — group chats see only a neutral status line with zero leaked command details or approval buttons.
- **Multimodal media & lazy voice/image recall:** Photos, voice notes (`audio/ogg`), audio files, PDFs, static stickers, and text documents sent in DMs, `@mentions`, or replied-to wakes flow natively over ACP `session/prompt` into `session://<session>/attachments/...`. Untagged group media is indexed with zero downloads or daemon wakes and linked in the room's Passive Stream (`telegram:///<session>.jsonl`) as lazy MCP resource URIs (`<plurnkbot:///resources/...>`) fetched on demand only when the model reads them.
- **Telegram-native polish:** Safe Markdown → HTML formatting, continuous topic-aware typing indicators, `👀` wake reactions, full-chat Passive Stream transcript hoovering (`telegram:///<session>.jsonl`), built-in Bot API pacing + `429 retry_after` backoff, and structured durable actor attribution.
- **Optional proactive & deputized MCP tools:** Expose loopback `/mcp` so Plurnk agents can proactively message, publish to broadcast channels, manage Forum Topics, handle join requests, or moderate rooms — dynamically filtered per workspace to the exact admin checkboxes granted to the bot in Telegram (`[]` on unlinked workspaces, base chat tools in DMs/non-admin groups, and owner-DM `review` / standing `allow_always` gates on `host` effects).
- **Engine-neutral embeddable library:** Exported with clean `ChatAdapter`, `ChatBridge`, `PlurnkBackend`, and `ChatStateStore` seams (with `TelegramAdapter` built in) for multi-engine, multi-tenant, or custom deployments.

## Quickstart

### 1. Create a Telegram bot

1. Message `@BotFather` and run `/newbot` to get your `TELEGRAM_BOT_TOKEN`.
2. *(Recommended for group chats)* In `@BotFather`, run `/setprivacy` → choose your bot → **Disable** so Plurnk can join groups as a regular non-admin member, wake on `@mentions`, and hoover untagged group messages into the room transcript (it still only wakes and runs inference when mentioned, replied to, or commanded).
   - *Permissions note:* Telegram displays *"This bot is able to manage a group or channel"* for any bot with BotFather's **Allow Groups** enabled, even when zero admin rights are requested. `plurnkbot` requests **no** default admin permissions; when `/mcp` is enabled, it dynamically advertises only the tools matching the specific Telegram admin checkboxes you explicitly grant in a given room or channel, gated by private-DM `review` proposals (`PLURNKBOT_GROUP_PROPOSALS=review`).
   - If you prefer to leave Privacy Mode **Enabled** for per-group opt-in, Telegram restricts regular-member bots to `/commands` and direct replies (blocking untagged chatter and plain `@mentions`); promoting the bot to admin with all destructive permissions unchecked restores full room visibility. `plurnkbot` detects `can_read_all_group_messages` via `getMe` and adjusts its group disclosure honestly in either mode.
3. *(Optional for inline mode in any chat)* In `@BotFather`, enable `/setinline` (e.g. placeholder `🐹 Ask plurnk anything!`) and set `/setinlinefeedback` → **100%** so Telegram delivers `chosen_inline_result` with `inline_message_id`.
4. Find your numeric Telegram user ID (e.g. via `@userinfobot`).

### 2. Run against your local `plurnk-service`

```bash
export TELEGRAM_BOT_TOKEN="123456:your-bot-token"
export PLURNKBOT_OWNER_TGIDS="123456789"
npx @plurnk/plurnkbot
```

Or install globally:

```bash
npm install -g @plurnk/plurnkbot
plurnkbot --help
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

Then configure `plurnk-service` with either an `.env` declaration or an XDG `~/.config/plurnk/mcp.d/10-plurnkbot.json` drop-in:

```bash
PLURNK_MCP_plurnkbot='{"type":"streamable-http","url":"http://127.0.0.1:3500/mcp","headers":{"Authorization":"Bearer YOUR_MCP_TOKEN","X-Plurnk-Workspace":"${PLURNK_WORKSPACE}"}}'
```

## Security & Trust Boundaries

> **Warning:** Self-hosted `plurnkbot` bridges Telegram straight into your local `plurnk-service` daemon with whatever host capabilities (`sh`/`js`/`python3`, local filesystem access, local `stdio` MCP servers) that daemon exposes. **Connect your personal full-authority daemon only to your private DM and private groups whose members you trust.**

### Built-in bridge guardrails

- **Owner-only DMs & admin-gated groups:** Direct messages and group linking/rebinding (`/bind`) are restricted to `PLURNKBOT_OWNER_TGIDS`, and group admins must remain admins (demotion pauses delivery automatically).
- **Public `@username` groups blocked by default (`PLURNKBOT_ALLOW_PUBLIC_GROUPS=0`):** Public Telegram supergroups with a `@username` handle are refused on join and `/bind`, and any private group later converted to a public `@username` group is immediately paused.
- **Private-DM-only approval cards:** `✅ Approve` / `❌ Reject` buttons and command/target descriptions are sent **only** to the owner's private DM (start a DM with `/start` first). Group chats receive only a neutral `⏳ Waiting for owner approval in private DM…` status line, and approval callbacks reject both non-owners and non-DM chats.
- **No accidental YOLO in groups (`PLURNKBOT_GROUP_PROPOSALS=review`):** Every prompt targeting a **group-bound workspace** — whether triggered from the group or from your DM after `/use` — stamps per-loop `proposalPolicy: "review"` (or `"reject"` for strictly read-only groups), overriding daemon-wide `PLURNK_SERVICE_PROPOSALS=accept`. Your personal non-group DM workspaces still inherit your daemon/workspace policy cleanly.
- **Optional owner-only group wakes (`PLURNKBOT_GROUP_WAKE=owners`):** Defaults to `all` (any member of a bound private group can `@mention` or reply to wake the model). Set `PLURNKBOT_GROUP_WAKE=owners` to restrict wakes (and LLM credit spend) strictly to the workspace owner while still streaming room transcripts passively.

### Honest caveats (what bridge defaults do *not* stop)

- **Standing `allow_always` rules:** Under `review`, workspace-level standing `allow_always` rules in `plurnk-service` still auto-accept. Avoid `/bind`-ing a group chat to an existing personal repo workspace that has standing `allow_always` approvals (or set `PLURNKBOT_GROUP_PROPOSALS=reject`).
- **Ungated `read` effects & data exfiltration:** `plurnk-service` executes `read`-effect operations (`PLURNK_SERVICE_EFFECT_READ=accept`) without proposals — including files already in workspace `members`, read-only local `stdio` MCP tools (mail, GitHub, calendar, filesystem), and outbound `https://` `GET` requests. A prompt-injected group message could cause the model to read sensitive data and reply in the room or exfiltrate it over `GET`.
- **Indirect prompt injection via room transcripts:** Even with `PLURNKBOT_GROUP_WAKE=owners`, untagged messages from group members are hoovered into the room's Passive Stream (`telegram:///<session>.jsonl`) and can be read by the model when you prompt that workspace. Treat every group message as untrusted input.
- **Private invite links:** Telegram's Bot API exposes `chat.username` on public supergroups, not whether a private group's invite link (`t.me/+...`) has been shared publicly. Keep private-group invite links private.

### Hardening for semi-trusted or community groups

If you want a Telegram bot in a group with untrusted participants, point `plurnkbot` at a **dedicated, confined `plurnk-service` daemon** rather than your personal workstation daemon — combining headless workspace confinement (`PLURNK_SERVICE_PROJECT_ROOT_BASE=none`), `PLURNK_SERVICE_PROPOSALS=review`, `PLURNK_MCP_WORKSPACE_TRANSPORTS=streamable-http`, `PLURNK_MCP_PUBLIC_ONLY=1`, `PLURNK_SCHEMES_HTTP_PUBLIC_ONLY=1`, `PLURNK_SKILLS_WORKSPACE_SOURCES=mcp`, `PLURNK_SKILLS_PUBLIC_ONLY=1`, schedule cadence/count bounds (`PLURNK_SCHEDULE_MIN_INTERVAL_SEC`, `PLURNK_SCHEDULE_MAX_PER_WORKSPACE`, `PLURNK_SCHEDULE_MAX_TOTAL`), and OS-level isolation as documented in `plurnk-service`'s `ASSURANCE.md`.

## Configuration

Every non-secret default is documented in [`.env.defaults`](.env.defaults). Put non-secret overrides in `.env` and secrets (`TELEGRAM_BOT_TOKEN`, optional `PLURNK_AUTH_TOKEN`, `PLURNKBOT_MCP_TOKEN`) in a `0600` `.env.keys` file or your shell environment.

Run `plurnkbot --help` (or `node dist/main.js --help`) for a summary of environment variables.

## Development & Verification

```bash
npm install
npm test
```

## License

[MIT](LICENSE)
