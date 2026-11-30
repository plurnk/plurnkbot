# @plurnk/plurnkbot Architecture

`@plurnk/plurnkbot` is designed as **two things that reinforce each other**:

1. **A dead-simple self-hosted Telegram bot** for your own `plurnk-service` daemon — run with `TELEGRAM_BOT_TOKEN` + `PLURNKBOT_OWNER_TGIDS`, using `getUpdates` long-polling behind NAT with zero public domain, reverse proxy, or container orchestration required.
2. **A clean, embeddable TypeScript library** parameterized over two narrow seams (`PlurnkBackend` and `TelegramStateStore`) so hosted or multi-tenant platforms can embed the exact same Telegram bridge, ACP client, transcript store, formatting engine, and `/mcp` server without forking.

## Data Flow

```mermaid
flowchart LR
    TG["Telegram Bot API"]
    Poller["TelegramPoller (getUpdates)<br/>or Webhook POST /webhooks/telegram"]
    Bridge["TelegramBridge<br/>commands · topics · proposals · typing"]
    Store["TelegramStateStore<br/>(SqliteTelegramStateStore)"]
    Backend["PlurnkBackend<br/>(SingleServiceBackend)"]
    ACP["PlurnkAcpBridge<br/>ACP v2 + /notifications SSE"]
    MCP["PlurnkbotMcpServer<br/>Loopback POST /mcp"]
    PS["plurnk-service<br/>(e.g. 127.0.0.1:1066)"]

    TG <--> Poller <--> Bridge
    Bridge <--> Store
    Bridge --> Backend
    Bridge <--> ACP <--> PS
    PS -. "optional proactive tools" .-> MCP --> TG
    MCP <--> Store
```

## Module Responsibilities

- **`src/Config.ts` + `.env.defaults`**: Pure `@plurnk/plurnk-meta` `Knob` configuration authority for standalone mode.
- **`src/telegram/TelegramClient.ts`**: Telegram Bot HTTP API client (`getMe`, `getUpdates`, `deleteWebhook`, `setWebhook`, `setMyCommands`, `sendMessage`, `editMessageText`, `answerCallbackQuery`, `sendChatAction`, `setMessageReaction`, `getChatMember`, `getChatAdministrators`, `getFile` + streaming bounded `downloadFile`), HKDF webhook verification, update and media parser (`photo`, `voice`, `audio`, `document`, static `sticker`, plus `reply_to_message` media), and safe HTML fallback.
- **`src/telegram/TelegramPoller.ts`**: Long-polling loop with offset tracking, exponential backoff, and clean `AbortSignal` teardown.
- **`src/telegram/TelegramFormatting.ts`**: Deterministic Markdown → Telegram HTML converter.
- **`src/telegram/TelegramStateStore.ts`**: Storage seam + built-in `@possumtech/sqlrite` store backed by `migrations/001-initial.sql`, `migrations/002-telegram-media.sql`, and `sql/telegram.sql`.
- **`src/telegram/PlurnkBackend.ts`**: Runtime seam + built-in `SingleServiceBackend`.
- **`src/telegram/NotificationsClient.ts`**: Reconnecting Watch-mode SSE consumer for `GET /notifications` (`notifications/snapshot`, `Last-Event-ID` replay, `session/replied`) with optional bearer auth and reply-body extraction helpers.
- **`src/telegram/PlurnkAcpBridge.ts`**: ACP v2 client managing persistent connections per owner, `session/new`, multimodal `session/prompt` (`text`, `image`, `audio`, `resource`, optional `_meta.plurnk.reply` / `wake` / `proposalPolicy` / `interactive`), live `session/update` (`agent_message_chunk`) speech delivery with 1:1 `repliedToMessageIds` threading and unified Watch `session/replied` deduplication, `session/requestPermission` and owner-DM `elicitation/create` (`form` + `url` / `elicitation/complete`) racing, and `_plurnk/action` verbs (`op.exec`, `entry.read`, `log.read`, `workspace.list`, `workspace.create`, `workspace.sessions`).
- **`src/telegram/TranscriptStore.ts`**: Durable SqlRite JSONL transcript spooling (including compact media metadata and lazy MCP resource links) and batched ACP `session://<session>/transcript/YYYY-MM-DD.jsonl` flushing returning durable per-day counts (zero volatile in-memory preview ring buffers).
- **`src/telegram/TelegramBridge.ts`**: Update deduplication, per-chat/session serialization, lowercase `<botHandle>_<title>` group & `<botHandle>` DM workspace naming with disambiguation, public `@username` group refusal (`PLURNKBOT_ALLOW_PUBLIC_GROUPS=0`), group wake policy (`PLURNKBOT_GROUP_WAKE`), group-bound workspace proposal policy (`PLURNKBOT_GROUP_PROPOSALS`), 64-byte-safe inline menus, `/workspaces`, `/use`, `/sessions`, `/session`, `/new`, `/bind`, `/status`, `/help`, forum topic routing, wake-time & reply-to media attachment forwarding, lazy untagged media indexing, private-DM-only approval cards with neutral group placeholders, typing heartbeats, and explicit wake/DM error replies.
- **`src/mcp/PlurnkbotMcpServer.ts`**: Optional loopback-only Streamable HTTP `/mcp` server exposing tools (`send_message`, `react`, `room_info`) and workspace-scoped lazy media MCP resources (`telegram://media/{messageId}`).
- **`src/Plurnkbot.ts` + `src/main.ts`**: Standalone composition root and CLI executable.

## Security & Trust Boundaries

`@plurnk/plurnkbot` is a Telegram-to-ACP bridge — the connected `plurnk-service` daemon owns filesystem, subprocess, network, and MCP authority. To keep personal-daemon convenience from leaking into shared rooms, `TelegramBridge` enforces four bridge-layer guardrails by default:

1. **Owner-only DMs & admin-verified group links:** Direct messages are restricted to `PLURNKBOT_OWNER_TGIDS`; group linking and `/bind` require an owner who is also a Telegram group admin (with continuous demotion checks).
2. **Private-DM-only approval cards:** Inline `✅ Approve` / `❌ Reject` buttons and command/target descriptions are sent exclusively to the owner's private DM (`chatId = ownerTgid`). Group chats receive only a neutral status placeholder (`⏳ Waiting for owner approval in private DM…`) with zero approval callbacks and zero leaked host details.
3. **Group-bound proposal isolation (`PLURNKBOT_GROUP_PROPOSALS=review`):** Any prompt targeting a workspace bound to a Telegram group — whether triggered in the group or via DM `/use` — stamps per-loop `_meta.plurnk.proposalPolicy` (`review` by default, or `reject`), overriding daemon-wide `PLURNK_SERVICE_PROPOSALS=accept` while preserving normal policy inheritance on personal non-group DMs.
4. **Public-group blocking (`PLURNKBOT_ALLOW_PUBLIC_GROUPS=0`) & wake gating (`PLURNKBOT_GROUP_WAKE`):** Public `@username` supergroups are refused at join, `/bind`, and live ingestion. Operators who want to bound LLM usage in shared private groups may additionally set `PLURNKBOT_GROUP_WAKE=owners`.

Because group transcripts (`session://<session>/transcript/YYYY-MM-DD.jsonl`) contain untrusted room chatter and `plurnk-service` executes `read`-effect operations (existing workspace members, read-only MCPs, `https://` `GET`) and standing `allow_always` rules without per-turn proposals, deployments serving untrusted or semi-trusted groups should still point at a dedicated, confined `plurnk-service` daemon rather than a full-authority personal workstation daemon.
