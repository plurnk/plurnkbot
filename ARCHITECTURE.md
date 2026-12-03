# @plurnk/plurnkbot Architecture

`@plurnk/plurnkbot` is designed as **two things that reinforce each other**:

1. **A dead-simple self-hosted chat bot** for your own `plurnk-service` daemon — shipping with a first-party Telegram adapter (`TELEGRAM_BOT_TOKEN` + `PLURNKBOT_OWNER_TGIDS`) using `getUpdates` long-polling behind NAT with zero public domain, reverse proxy, or container orchestration required.
2. **An engine-neutral, embeddable TypeScript library** parameterized over three narrow seams (`ChatAdapter`, `PlurnkBackend`, and `ChatStateStore`) so hosted platforms or alternative chat engines (Discord, Slack, Matrix, Signal, etc.) reuse the exact same ACP bridge, transcript spooler, proposal/elicitation workflow, and `/mcp` server without forking.

## Data Flow

```mermaid
flowchart LR
    Platform["Chat Engine<br/>(Telegram · Discord · Matrix · Slack)"]
    Adapter["ChatAdapter<br/>(src/adapters/telegram/TelegramAdapter)"]
    Bridge["ChatBridge<br/>commands · threads · proposals · typing"]
    Store["ChatStateStore<br/>(SqliteChatStateStore)"]
    Backend["PlurnkBackend<br/>(SingleServiceBackend)"]
    ACP["PlurnkAcpBridge<br/>ACP v2 + /notifications SSE"]
    MCP["PlurnkbotMcpServer<br/>Loopback POST /mcp"]
    PS["plurnk-service<br/>(e.g. 127.0.0.1:1066)"]

    Platform <--> Adapter <--> Bridge
    Bridge <--> Store
    Bridge --> Backend
    Bridge <--> ACP <--> PS
    PS -. "optional proactive tools & chat://media" .-> MCP --> Adapter
    MCP <--> Store
```

## Module Responsibilities

- **`src/Config.ts` + `.env.defaults`**: Pure `@plurnk/plurnk-meta` `Knob` configuration authority for standalone mode.
- **`src/chat/ChatAdapter.ts`**: Engine-neutral adapter contract (`ChatAdapter`, `ChatCapabilities`, `ChatInboundEvent`, `ChatParticipant`, `ChatRoomProfile`, `ChatMediaItem`, `ChatButtonGrid`, MIME predicates).
- **`src/chat/ChatStateStore.ts`**: Storage seam + built-in `@possumtech/sqlrite` store backed by `migrations/001-initial.sql` and `sql/chat.sql` (engine-scoped `(engine, room_id)` bindings, opaque string `owner_id` / `thread_id` / `message_id` / `event_id`, `chat_topics`, `chat_media`, `chat_events`, and `transcript_spool`).
- **`src/chat/PlurnkBackend.ts`**: Runtime seam (`authorizeOwner`, `resolveOwnerChatUserId`, `ensureService`, `authenticateMcpToken`, `buildWebSessionUrl`) + built-in `SingleServiceBackend`.
- **`src/chat/NotificationsClient.ts`**: Reconnecting passive Watch-mode SSE consumer for `GET /notifications?passive=1` (`notifications/snapshot`, `Last-Event-ID` replay, `session/replied`, `workspace/deleted`).
- **`src/chat/PlurnkAcpBridge.ts`**: Engine-neutral passive ACP v2 client (`/acp?passive=1`) managing persistent connections per owner, `session/new`, multimodal `session/prompt`, live `session/update` (`agent_message_chunk`) speech delivery with 1:1 `replyToMessageId` threading and unified Watch `session/replied` deduplication, `session/requestPermission` and owner-DM `elicitation/create` racing, direct HTTP `GET /storage` probes, and `_plurnk/action` verbs (`entry.write`, `entry.find`, `entry.read`, `workspace.list`, `workspace.create`, `workspace.sessions`, `service.storage.reclaim`).
- **`src/chat/TranscriptStore.ts`**: Durable SqlRite JSONL transcript spooling (including compact media metadata and lazy `chat://media/...` MCP resource links) and batched ACP `session://<session>/transcript/YYYY-MM-DD.jsonl` flushing.
- **`src/chat/ChatBridge.ts`**: Engine-neutral bridge coordinator: event deduplication, per-room/session serialization, workspace naming & disambiguation, public-room refusal, wake/proposal policies, `/workspaces`, `/use`, `/sessions`, `/session`, `/new`, `/bind`, `/status`, `/storage`, `/help`, thread-to-`#topic-<id>` routing, lazy/native media handling, private-DM-only Markdown approval & elicitation cards with neutral room placeholders, typing heartbeats, and explicit error replies.
- **`src/adapters/telegram/`**: First-party Telegram implementation (`TelegramAdapter`, `TelegramClient`, `TelegramPoller`, `TelegramFormatting`) encapsulating Bot API HTTP calls, Markdown → Telegram HTML conversion, 64-byte `callback_data` compaction, Privacy Mode disclosures, and HKDF-verified webhook ingress.
- **`src/mcp/PlurnkbotMcpServer.ts`**: Optional loopback-only Streamable HTTP `/mcp` server exposing tools (`send_message`, `react`, `room_info`) and workspace-scoped lazy media MCP resources (`chat://media/{messageId}`).
- **`src/Plurnkbot.ts` + `src/main.ts`**: Standalone composition root and CLI executable.

## Security & Trust Boundaries

`@plurnk/plurnkbot` is a chat-to-ACP bridge — the connected `plurnk-service` daemon owns filesystem, subprocess, network, and MCP authority. `ChatBridge` enforces four bridge-layer guardrails by default:

1. **Owner-only DMs & admin-verified room links:** Direct messages require `backend.authorizeOwner`; room linking and `/bind` require an owner who is also a room administrator (`adapter.getMemberRole`, with continuous demotion checks).
2. **Private-DM-only approval cards:** Inline `✅ Approve` / `❌ Reject` buttons and command/target descriptions are sent exclusively to the owner's private DM via `adapter.sendDirectMessage`. Group rooms receive only a neutral status placeholder (`⏳ Waiting for owner approval in private DM…`) with zero approval callbacks and zero leaked host details.
3. **Room-bound proposal isolation (`PLURNKBOT_GROUP_PROPOSALS=review`):** Any prompt targeting a workspace bound to a group room — whether triggered in the room or via DM `/use` — stamps per-loop `_meta.plurnk.proposalPolicy` (`review` by default, or `reject`), overriding daemon-wide `PLURNK_SERVICE_PROPOSALS=accept` while preserving normal policy inheritance on personal non-room DMs.
4. **Public-room blocking (`PLURNKBOT_ALLOW_PUBLIC_GROUPS=0`) & wake gating (`PLURNKBOT_GROUP_WAKE`):** Public rooms with public handles are refused at join, `/bind`, and live ingestion. Operators who want to bound LLM usage in shared private rooms may additionally set `PLURNKBOT_GROUP_WAKE=owners`.
