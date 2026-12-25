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
    ACP["PlurnkAcpBridge<br/>ACPv2 + /notifications SSE"]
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

| Module | Responsibility |
| --- | --- |
| `src/Config.ts`, `.env.defaults` | Standalone configuration authority and workspace-name validation. |
| `src/chat/ChatAdapter.ts` | Engine-neutral chat adapter contract: capabilities, inbound events, participants, room profiles, media items, and button grids. |
| `src/chat/ChatStateStore.ts` | SQLite routing and deduplication seam (`migrations/`, `sql/chat.sql`): `(engine, room_id)` workspace bindings, DM preferences, cold topic metadata, workspace-scoped `chat_media` references, and `(engine, event_id)` deduplication. |
| `src/chat/PlurnkBackend.ts` | Daemon transport and auth seam (`SingleServiceBackend` over TCP or `AF_UNIX`, owner authorization, `/mcp` token checks, and web session URLs). |
| `src/chat/PlurnkAcpBridge.ts` | Engine-neutral ACPv2 and `/notifications` Watch client: session external-reference bindings, multimodal `session/prompt`, threaded speech and Watch deduplication, permission/elicitation racing, and Passive Stream / workspace actions. |
| `src/chat/TranscriptRecord.ts` | Pure JSONL room-transcript formatting, compact media metadata, `chat://media/{messageId}` resource URIs, and `<engine>:///<sessionName>.jsonl` stream paths. |
| `src/chat/ChatBridge.ts` | Engine-neutral bridge coordinator: room/session serialization, commands (`/workspaces`, `/use`, `/sessions`, `/session`, `/new`, `/bind`, `/status`, `/help`, `/storage`), topic-to-session lifecycle, wake and proposal policies, private-DM approval/elicitation cards, typing heartbeats, and audience-safe errors. |
| `src/adapters/telegram/` | First-party Telegram adapter: HTTP/2 Bot API client, priority rate limiting, batched deletions, Markdown-to-HTML formatting, 64-byte callback compaction, long-polling, and HKDF-verified webhooks. |
| `src/mcp/PlurnkbotMcpServer.ts` | Optional loopback Streamable HTTP `/mcp` server projecting permission-matched chat, forum, channel, and moderation tools per workspace plus `chat://media/{messageId}` resources. |
| `src/Plurnkbot.ts`, `src/main.ts` | Standalone composition root, graceful shutdown tracker, and CLI executable. |

## Security & Trust Boundaries

`@plurnk/plurnkbot` is a chat-to-ACP bridge — the connected `plurnk-service` daemon owns filesystem, subprocess, network, and MCP authority. `ChatBridge` enforces four bridge-layer guardrails by default:

1. **Owner-only DMs & admin-verified room links:** Direct messages require `backend.authorizeOwner`; room linking and `/bind` require an owner who is also a room administrator (`adapter.getMemberRole`, with continuous demotion checks).
2. **Private-DM-only approval cards:** Inline `✅ Approve` / `❌ Reject` buttons and command/target descriptions are sent exclusively to the owner's private DM via `adapter.sendDirectMessage`. Group rooms stay uncluttered when DM delivery succeeds (receiving a button-free `/start` DM hint only if DM delivery fails) with zero approval callbacks and zero leaked host details.
3. **Room-bound proposal isolation (`PLURNKBOT_GROUP_PROPOSALS=review`):** Any prompt targeting a workspace bound to a group room — whether triggered in the room or via DM `/use` — stamps per-loop `_meta.plurnk.proposalPolicy` (`review` by default, or `reject`), overriding daemon-wide `PLURNK_SERVICE_PROPOSALS=accept` while preserving normal policy inheritance on personal non-room DMs.
4. **Public-room blocking (`PLURNKBOT_ALLOW_PUBLIC_ROOMS=0`) & wake gating (`PLURNKBOT_GROUP_WAKE`):** Public rooms with public handles are refused at join, `/bind`, and live ingestion. Operators who want to bound LLM usage in shared private rooms may additionally set `PLURNKBOT_GROUP_WAKE=owners`.
