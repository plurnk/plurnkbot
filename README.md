# Plurnkbot

> Self-hosted Telegram bridge and embeddable chat-to-ACPv2 library for [`plurnk-service`](https://github.com/plurnk/plurnk-service). Hosted multi-tenant instance: [`@plurnkbot`](https://plurnk.ai).

- **No public ingress required.** Connects to your local `plurnk-service` (`http://127.0.0.1:1066`) over outbound Telegram long-polling (`getUpdates`) or optional webhooks.
- **Rooms, topics, and inline queries.** Bind DMs and private groups to Plurnk workspaces (`/workspaces`, `/bind`, `/sessions`), map Forum Topics 1:1 to sessions, and query `@yourbot` inline from any chat.
- **Multimodal & ambient context.** Photos, audio, voice notes, PDFs, and text attachments flow over ACPv2; ambient room chatter and media index passively without waking inference until `@mentioned`, replied to, or commanded.
- **Owner-DM approvals & optional `/mcp`.** Proposal cards (`Approve` / `Reject` / `Review in Web`) route strictly to the owner's private DM, and an optional loopback `/mcp` server exposes permission-matched chat and moderation tools.
- **Embeddable TypeScript library.** Engine-neutral `ChatBridge`, `ChatAdapter`, `PlurnkBackend`, and `ChatStateStore` seams with a built-in Telegram adapter.

## Get started

1. Create a bot with `@BotFather` (`/newbot`) to obtain `TELEGRAM_BOT_TOKEN`, and note your numeric Telegram user ID.
   - *Group chats:* Run `/setprivacy` → **Disable** in `@BotFather` so the bot can observe `@mentions` and room context without admin rights.
   - *Inline queries (optional):* Enable `/setinline` and `/setinlinefeedback` (`100%`).
2. Run against a local `plurnk-service`:

```sh
export TELEGRAM_BOT_TOKEN="123456:your-bot-token"
export PLURNKBOT_OWNER_TGIDS="123456789"
npx @plurnk/plurnkbot
```

Or install globally (`npm install -g @plurnk/plurnkbot && plurnkbot --help`).

### Optional: Proactive `/mcp` tools

Expose loopback `/mcp` so Plurnk sessions can message, react, or manage topics within granted room permissions:

```sh
export PLURNKBOT_MCP_ENABLED=1
export PLURNKBOT_MCP_TOKEN="replace-with-random-token"
```

Register the server in `plurnk-service` (e.g. `~/.config/plurnk/mcp.d/10-plurnkbot.json` or `PLURNK_MCP_plurnkbot`):

```sh
PLURNK_MCP_plurnkbot='{"type":"streamable-http","url":"http://127.0.0.1:3500/mcp","headers":{"Authorization":"Bearer ${PLURNKBOT_MCP_TOKEN}","X-Plurnk-Workspace":"${PLURNK_WORKSPACE}"}}'
```

## Security boundaries

`plurnkbot` bridges chat rooms into whatever capabilities the target `plurnk-service` daemon exposes. Connect a full-authority workstation daemon only to your own DM and trusted private groups; use an isolated, confined `plurnk-service` instance ([`ASSURANCE.md`](https://github.com/plurnk/plurnk-service/blob/main/ASSURANCE.md)) for untrusted rooms.

| Control | Default |
| --- | --- |
| Owner-gated DMs & `/bind` | Only `PLURNKBOT_OWNER_TGIDS` may DM the bot or bind rooms (requires room admin). |
| Public rooms blocked | `PLURNKBOT_ALLOW_PUBLIC_ROOMS=0` refuses and pauses public `@username` groups/channels. |
| Private-DM approvals | Proposal details and approval buttons deliver only to the owner's private DM, never to group chats. |
| Group proposal override | `PLURNKBOT_GROUP_PROPOSALS=review` overrides daemon-wide `accept` on group-bound workspaces (`reject` for read-only; avoid workspaces with standing `allow_always` rules). |
| Group wake policy | `PLURNKBOT_GROUP_WAKE=all` (`owners` restricts model wakes to owners while keeping passive transcripts; treat room transcripts as untrusted input since `read` effects run ungated). |

When room admins configure workspace-scoped BYOK model or MCP credentials on a shared daemon, confine the host `plurnk-service` environment with `PLURNK_PROVIDERS_PUBLIC_ONLY=1`, `PLURNK_PROVIDERS_HTTPS_ONLY=1`, `PLURNK_MCP_PUBLIC_ONLY=1`, `PLURNK_MCP_HTTPS_ONLY=1`, `PLURNK_MCP_WORKSPACE_TRANSPORTS=streamable-http`, and `!<HOST_DEFAULT_KEY>` exclusions in `PLURNK_SERVICE_CLIENT_CONFIG` (host-tier `PLURNK_MCP_plurnkbot` on loopback remains exempt).

## Configuration & documentation

Non-secret defaults live in [`.env.defaults`](.env.defaults) (`plurnkbot --help`). Put local overrides in `.env` and secrets (`TELEGRAM_BOT_TOKEN`, `PLURNK_AUTH_TOKEN`, `PLURNKBOT_MCP_TOKEN`) in your shell environment or a `0600` `.env.keys` file.

- [Specification](SPEC.md) and [architecture](ARCHITECTURE.md)

## Development

```sh
npm install
npm test
```

## License

[MIT](LICENSE).
