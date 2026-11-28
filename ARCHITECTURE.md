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
- **`src/telegram/PlurnkAcpBridge.ts`**: ACP v2 client managing persistent connections per owner, `session/new`, multimodal `session/prompt` (`text`, `image`, `audio`, `resource`), `session/requestPermission` racing, `session/replied` delivery with deduplication, and `_plurnk/action` verbs (`op.exec`, `entry.read`, `log.read`, `workspace.list`, `workspace.create`, `workspace.sessions`).
- **`src/telegram/TranscriptStore.ts`**: Full-chat JSONL transcript spooling (including compact media metadata and lazy MCP resource links) and ACP `session://` flushing.
- **`src/telegram/TelegramBridge.ts`**: Update deduplication, per-chat/session serialization, lowercase `<botHandle>_<title>` group & `<botHandle>` DM workspace naming with disambiguation, 64-byte-safe inline menus, `/workspaces`, `/use`, `/sessions`, `/session`, `/new`, `/bind`, `/status`, `/help`, forum topic routing, wake-time & reply-to media attachment forwarding, lazy untagged media indexing, inline approval lifecycle, typing heartbeats, and explicit wake/DM error replies.
- **`src/mcp/PlurnkbotMcpServer.ts`**: Optional loopback-only Streamable HTTP `/mcp` server exposing tools (`send_message`, `react`, `room_info`) and workspace-scoped lazy media MCP resources (`telegram://media/{messageId}`).
- **`src/Plurnkbot.ts` + `src/main.ts`**: Standalone composition root and CLI executable.
