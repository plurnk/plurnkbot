# @plurnk/plurnkbot Architecture

`@plurnk/plurnkbot` is designed as **two things that reinforce each other**:

1. **A dead-simple self-hosted chat bot** for your own `plurnk-service` daemon — shipping with a first-party Telegram adapter (`TELEGRAM_BOT_TOKEN` + `PLURNKBOT_OWNER_TGIDS`) using `getUpdates` long-polling behind NAT with zero public domain, reverse proxy, or container orchestration required.
2. **An engine-neutral, embeddable TypeScript library** parameterized over three narrow seams (`ChatAdapter`, `PlurnkBackend`, and `ChatStateStore`) so hosted platforms or alternative chat engines (Discord, Slack, Matrix, Signal, etc.) reuse the exact same ACP bridge, Passive Stream publisher, proposal/elicitation workflow, and `/mcp` server without forking.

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

- **`src/Config.ts` + `.env.defaults`**: Pure `@plurnk/plurnk-meta` `Knob` configuration authority for standalone mode (using canonical `@plurnk/plurnk-contracts` `isValidWorkspaceName`).
- **`src/chat/ChatAdapter.ts`**: Engine-neutral adapter contract (`ChatAdapter`, `ChatCapabilities`, `ChatInboundEvent`, `ChatParticipant`, `ChatRoomProfile`, `ChatMediaItem`, `ChatButtonGrid`, MIME predicates backed by `@plurnk/plurnk-contracts` `MimetypeTaxonomy`).
- **`src/chat/ChatStateStore.ts`**: Storage seam + built-in `@possumtech/sqlrite` store backed by `migrations/001-initial.sql` and `sql/chat.sql`. Retains bot-local `(engine, room_id) → (owner_id, workspace_id, daemon_workspace_id, active)` routing, `dm_preferences`, `chat_topics` (cold title/closed lookup without waking hibernated daemons), `chat_media` (FK-scoped `(workspace_id, message_id) → media_ref` index so untrusted MCP callers can never fetch arbitrary platform file IDs), and `(engine, event_id)` deduplication, while registering external room/thread identities on the daemon via `session.reference.*`.
- **`src/chat/PlurnkBackend.ts`**: Runtime seam (`authorizeOwner`, `resolveOwnerChatUserId`, `ensureService` supporting TCP or `AF_UNIX` `socketPath` via `@plurnk/plurnk-contracts/port` `createUnixSocketFetch`, `authenticateMcpToken`, `buildWebSessionUrl`) + built-in `SingleServiceBackend`.
- **`src/chat/PlurnkAcpBridge.ts`**: Engine-neutral passive ACP v2 + `/notifications` Watch bridge built directly on `@plurnk/plurnk-acp/client` (`PlurnkAcpClient`, `PermissionGateController`, `ElicitationGateController`) and `@plurnk/plurnk-contracts` (`NotificationsClient`, `WatchState`, `Problems.fromError`, `projectSessionStatus`, `parseElicitationSchema`). Manages interactive and session-free passive ACP clients per owner (`/acp?passive=1`), `session.reference.*` external bindings (`ensureSession` `reference` + `session.reference.{read,unbind}`), multimodal `session/prompt` (native `image`, native `audio`, and `resource` blocks), live `session/update` (`agent_message_chunk`) speech delivery with 1:1 `originMessageId` threading and unified Watch `session/replied` deduplication, `session/set_title`, `session/requestPermission` and owner-DM `elicitation/create` racing (distinguishing transient `"disconnected"` blips from `"remote_cancelled"`), `storage/changed` and `service/hibernating` lifecycle events, and `_plurnk/action` verbs (`stream.append`, `stream.close`, `entry.read`, `workspace.list`, `workspace.create`, `workspace.sessions`, `service.storage.status`).
- **`src/chat/TranscriptRecord.ts`**: Pure JSONL room-transcript record formatting (including compact media metadata and lazy `chat://media/...` MCP resource links via `@plurnk/plurnk-contracts` `buildMcpResourceUri`) and Passive Stream URI derivation (`<engine>:///<sessionName>.jsonl`).
- **`src/chat/ChatBridge.ts`**: Engine-neutral bridge coordinator: event deduplication, per-room/session serialization, workspace naming & disambiguation, external `workspace/renamed` & `workspace/deleted` reconciliation, public-room refusal, wake/proposal policies, `/workspaces`, `/use`, `/sessions`, `/session`, `/new`, `/bind`, `/status`, `/help` (plus unlisted read-only `/storage`), thread-to-`#topic-<id>` routing + `session/set_title` + `stream.close` on topic closure, Passive Stream chatter ingestion, lazy/native media handling, private-DM-only Markdown approval & elicitation cards with reconnect rebinding and neutral room placeholders, rate-limited owner-DM `507` quota notifications, `projectSessionStatus`-driven typing heartbeats, and audience-safe error replies.
- **`src/adapters/telegram/`**: First-party Telegram implementation (`TelegramAdapter`, `TelegramClient`, `TelegramHttp2Pool`, `TelegramRateLimiter`, `TelegramPoller`, `TelegramFormatting`) encapsulating Bot API HTTP/2 session multiplexing, P0/P1/P2 priority pacing with P2 cosmetic sugar shedding, batched `deleteMessages` coalescing, Markdown → Telegram HTML conversion, 64-byte `callback_data` compaction, Privacy Mode disclosures, and HKDF-verified webhook ingress with `200 OK` response-body piggybacking.
- **`src/mcp/PlurnkbotMcpServer.ts`**: Optional loopback-only Streamable HTTP `/mcp` server built on `@modelcontextprotocol/server` (`createMcpHandler` + `McpServer` + `ResourceTemplate`), exposing engine-neutral chat, channel, forum, and moderation tools dynamically filtered and schema-projected per workspace (`[]` for unbound/paused workspaces, 1:1 DM tools without `room_info`/`threadId` for personal workspaces, `isForum`-gated topic tools and `threadId` properties, and live permission-granted tools refreshed via `workspace.mcp.{disable,enable}` on `my_chat_member`) with lean domain-only receipts plus workspace-scoped lazy media MCP resources (`chat://media/{messageId}`).
- **`src/Plurnkbot.ts` + `src/main.ts`**: Standalone composition root (using `@plurnk/plurnk-contracts/port` `writeHttpProblem` + `InFlightTracker`) and CLI executable.

## Security & Trust Boundaries

`@plurnk/plurnkbot` is a chat-to-ACP bridge — the connected `plurnk-service` daemon owns filesystem, subprocess, network, and MCP authority. `ChatBridge` enforces four bridge-layer guardrails by default:

1. **Owner-only DMs & admin-verified room links:** Direct messages require `backend.authorizeOwner`; room linking and `/bind` require an owner who is also a room administrator (`adapter.getMemberRole`, with continuous demotion checks).
2. **Private-DM-only approval cards:** Inline `✅ Approve` / `❌ Reject` buttons and command/target descriptions are sent exclusively to the owner's private DM via `adapter.sendDirectMessage`. Group rooms receive only a neutral status placeholder (`⏳ Waiting for owner approval in private DM…`) with zero approval callbacks and zero leaked host details.
3. **Room-bound proposal isolation (`PLURNKBOT_GROUP_PROPOSALS=review`):** Any prompt targeting a workspace bound to a group room — whether triggered in the room or via DM `/use` — stamps per-loop `_meta.plurnk.proposalPolicy` (`review` by default, or `reject`), overriding daemon-wide `PLURNK_SERVICE_PROPOSALS=accept` while preserving normal policy inheritance on personal non-room DMs.
4. **Public-room blocking (`PLURNKBOT_ALLOW_PUBLIC_GROUPS=0`) & wake gating (`PLURNKBOT_GROUP_WAKE`):** Public rooms with public handles are refused at join, `/bind`, and live ingestion. Operators who want to bound LLM usage in shared private rooms may additionally set `PLURNKBOT_GROUP_WAKE=owners`.
