# @plurnk/plurnkbot Specification

This document is the normative contract for `@plurnk/plurnkbot`, the open-source self-hosted chat bot and embeddable chat-to-Plurnk ACP bridge (shipping with a first-party Telegram adapter under an engine-neutral `ChatAdapter` seam). Every `{§...}` requirement below is witness-checked against source and tests by `plurnk-spec-check`.

---

## §plurnkbot-configuration Configuration Boundary

Every non-secret default lives in `.env.defaults` and enters exclusively through `@plurnk/plurnk-meta` `Knob` with zero reader-local fallbacks:

| Knob | Default | Contract |
| --- | --- | --- |
| `PLURNK_URL` | `http://127.0.0.1:1066` | Bare `http:` or `https:` origin of the target `plurnk-service` daemon (no path, query, credentials, or trailing slash). |
| `PLURNK_PUBLIC_URL` | *(empty)* | Optional bare `http:` or `https:` origin of `plurnk-web`. Inline keyboard "Review in Web" buttons are rendered only when this is an `https:` origin. |
| `PLURNKBOT_OWNER_TGIDS` | *(empty)* | Comma-separated numeric Telegram user IDs authorized to own/administer the bot in standalone mode. Non-numeric entries fail fast with `ConfigurationError`. |
| `PLURNKBOT_BOT_HANDLE` | *(empty)* | Optional bot username (leading `@` stripped). When empty, startup auto-discovers the handle via Telegram `getMe`. |
| `PLURNKBOT_TELEGRAM_API_ORIGIN` | `https://api.telegram.org` | Bare `http:` or `https:` Telegram Bot API origin. |
| `PLURNKBOT_TRANSPORT` | `polling` | Ingress transport mode: `polling` (`getUpdates` long-polling, works behind NAT) or `webhook`. |
| `PLURNKBOT_POLL_TIMEOUT_SEC` | `30` | Long-polling timeout in seconds (`1..50`). |
| `PLURNKBOT_POLL_DROP_PENDING` | `0` | Whether `deleteWebhook` drops pending updates when switching to polling (`0` or `1`). |
| `PLURNKBOT_HOST` / `PLURNKBOT_PORT` | `127.0.0.1` / `3500` | Local bind address and port (`0..65535`) for webhook and/or loopback `/mcp` HTTP routes. |
| `PLURNKBOT_PUBLIC_ORIGIN` | *(empty)* | Bare external `http:` or `https:` origin required when `PLURNKBOT_TRANSPORT=webhook`. |
| `PLURNKBOT_TELEGRAM_SET_WEBHOOK` | `0` | Whether webhook startup registers `${PLURNKBOT_PUBLIC_ORIGIN}/webhooks/telegram` with Telegram (`0` or `1`). |
| `PLURNKBOT_MCP_ENABLED` | `0` | Whether to expose the loopback-only Streamable HTTP `/mcp` server (`0` or `1`). |
| `PLURNKBOT_MCP_ALIAS` | `plurnkbot` | Lowercase MCP alias (`^[a-z][a-z0-9_-]{0,62}$`) configured in `plurnk-service` (`PLURNK_MCP_<alias>`) used to emit lazy `<alias>:///resources/...` URIs for hoovered room media when MCP is enabled. |
| `PLURNKBOT_MAX_MEDIA_BYTES` | `10485760` | Maximum chat media download size in bytes (`1..20971520`). |
| `PLURNKBOT_ALLOW_PUBLIC_GROUPS` | `0` | Whether public rooms with a public `@handle` may be linked or kept active (`0` or `1`). Default `0` refuses public rooms on join, `/bind`, and live messages. |
| `PLURNKBOT_GROUP_WAKE` | `all` | Who may trigger model wakes in a bound room via `@mention`, reply-to-bot, or command: `all` (any room member) or `owners` (strictly the bound workspace's authorized owner; non-owner messages still spool silently). |
| `PLURNKBOT_GROUP_PROPOSALS` | `review` | Per-loop `_meta.plurnk.proposalPolicy` (`review`, `reject`, or `inherit`) stamped on prompts targeting any room-bound workspace (whether triggered from the room or from the owner's DM via `/use`): `review` (overrides daemon `accept`), `reject` (vetoes all gated effects), or `inherit` (defer to daemon/workspace policy). Personal non-room DM workspaces always inherit the user's policy. |
| `PLURNKBOT_STOP_TIMEOUT_MS` | `10000` | Positive graceful shutdown drain budget in milliseconds. |
| `PLURNKBOT_DB_PATH` | `data/plurnkbot.db` | Local SQLite database storing workspace bindings, topics, DM preferences, transcript spools, media indexes, and event deduplication. |

Secrets (`TELEGRAM_BOT_TOKEN`, optional `PLURNK_AUTH_TOKEN`, and `PLURNKBOT_MCP_TOKEN`) enter exclusively via process environment or gitignored `0600` `.env.keys`, never `.env.defaults` or source code, and are redacted from error messages.

---

## §plurnkbot-runner Standalone Runner and HTTP Lifecycle

| Contract | Requirement |
| --- | --- |
| Default zero-port polling | When `PLURNKBOT_TRANSPORT=polling` and `PLURNKBOT_MCP_ENABLED=0`, startup opens no listening TCP socket, clears any stale webhook via `deleteWebhook`, and runs `TelegramPoller` with exponential backoff and immediate `AbortSignal` cancellation on shutdown. |
| Pluggable `ChatAdapter` | `Plurnkbot` accepts any engine-neutral `ChatAdapter` directly (bypassing Telegram startup) or constructs the built-in `TelegramAdapter` automatically in standalone Telegram mode. |
| Webhook / MCP HTTP listener | Opened only when webhook ingress or `PLURNKBOT_MCP_ENABLED=1` is active. Serves `GET /health`, optional `POST /webhooks/telegram`, and optional loopback-only `/mcp`. Returns RFC 9457 Problem Details (`application/problem+json`) for errors (`404`, `405`, `503` during drain). |
| Handle auto-discovery & commands | Resolves `botHandle` from `PLURNKBOT_BOT_HANDLE` or adapter discovery (`getMe`), then registers `DEFAULT_PRIVATE_BOT_COMMANDS` (`private`) and `DEFAULT_GROUP_BOT_COMMANDS` (`group`). |
| Graceful shutdown | `stop()` aborts polling, flips HTTP health/routes to `503`, drains in-flight HTTP and chat tasks within `PLURNKBOT_STOP_TIMEOUT_MS`, closes ACP/SSE connections, and closes SQLite cleanly. |

---

## §plurnkbot-backend-seam Plurnk Runtime, Adapter, and State Seams

`@plurnk/plurnkbot` separates chat-engine wire protocols, bridge mechanics, and hosting topology through three public TypeScript contracts:

| Seam | Contract |
| --- | --- |
| `ChatAdapter` | Isolates platform-specific messaging (`sendMessage`, `sendDirectMessage`, `editMessage`, `answerInteraction`, `sendTyping`, `react`, `getMemberRole`, `listRoomAdmins`, `downloadMedia`, `registerCommands`, `isValidMessageId`, join/role disclosure formatting, callback compaction, and webhook/polling ingress). Ships with `TelegramAdapter` under `src/adapters/telegram/`. |
| `PlurnkBackend` | Abstracts owner authorization (`authorizeOwner`), optional canonical-to-chat user resolution (`resolveOwnerChatUserId`), Plurnk daemon coordinates + optional bearer auth (`ensureService`), optional quota enforcement (`checkQuota`), workspace ID validation (`validateWorkspaceId`), optional web deep-links (`buildWebSessionUrl`, `webHomeUrl`), optional `/mcp` bearer verification (`authenticateMcpToken`), and remote ACP workspace discovery (`discoverRemoteWorkspaces`). |
| `SingleServiceBackend` | Built-in single-user implementation targeting one `PLURNK_URL`, restricting ownership to `ownerIds`, enabling live remote `workspace.list` / `workspace.create` / `workspace.sessions`, emitting HTTPS-only web deep-links, and verifying `PLURNKBOT_MCP_TOKEN` in constant time. |
| `ChatStateStore` | Abstracts engine-scoped persistence of workspace bindings (`engine`, `ownerId`, `roomId`), DM preferences (`activeWorkspaceId`, `activeSessionName`), opaque-ID thread topics (`chat_topics`), transcript spool rows, room-scoped media metadata (`chat_media`), and `(engine, event_id)` deduplication (`chat_events`). Built-in `SqliteChatStateStore` enforces SQL-only boundaries via `@possumtech/sqlrite` (`migrations/`, `sql/`). |

---

## §plurnkbot-chat-bridge Engine-Neutral Chat Bridge, ACP Transport, and Interactivity

| Contract | Requirement |
| --- | --- |
| Ingress deduplication & serialization | Adapters normalize raw webhooks/polling updates into `ChatInboundEvent` batches passed to `ChatBridge.ingestEvents(engine, eventId, events)`, deduplicating `(engine, event_id)` in durable state and serializing per-room/session work. `TelegramAdapter` handles HKDF-verified `X-Telegram-Bot-Api-Secret-Token` webhooks and 64-byte `callback_data` compaction transparently. |
| Room binding & admin safety | Joining a room requires an authorized owner who is also a room administrator (`getMemberRole`). When `PLURNKBOT_ALLOW_PUBLIC_GROUPS=0`, public rooms with a public handle are refused on join and `/bind`, and any previously bound private room that later acquires a public handle is immediately paused (`active = 0`) with a single notice. New room bindings derive a lowercase `<botHandle>_<title>` workspace ID (NFKD ASCII slug capped at 63 chars, falling back to `<botHandle>_<roomSlug>`, gently disambiguated `_2`, `_3`, … against local and live remote workspaces). Re-adding the bot to an existing room owned by the same admin preserves its existing workspace ID instead of creating a duplicate. Join disclosures delegate to `adapter.formatJoinDisclosure` (reflecting Telegram Privacy Mode truthfully in `TelegramAdapter`), and in-place bot role changes never re-run room linking. Owner demotion pauses live delivery (`active = 0`) both on real-time `member_updated` events and via cached lazy `getMemberRole` verification on room wakes (60s TTL, fail-open on transient API errors). Room ID migrations preserve the binding. |
| Live workspace & session binding | Fresh DM sessions default to a `<botHandle>` workspace (`#dm`), while preserving any existing user workspaces. In single-user mode (`discoverRemoteWorkspaces: true`), `/workspaces` merges live `plurnk-service` workspaces (`workspace.list`) with local bindings; `/bind [workspaceId]` lets an authorized room admin attach any room directly to an existing workspace via inline picker or explicit ID; `/sessions` and `/session <name>` switch the active DM session (default `#dm`); `/storage` and `/storage reclaim` in owner DM call `_plurnk/action` `service.storage.status` and `service.storage.reclaim` directly with zero LLM tokens (working identically under delegated bridge auth). `buildWebSessionUrl` encodes `/`-delimited workspace segments matching `plurnk-web`. |
| Threads ↔ Plurnk sessions | Room messages carrying an opaque `threadId: string` map losslessly to Plurnk session `#topic-<threadId>` (or base64url-encoded `#topic-u_<b64>` for non-identifier thread IDs); main/unthreaded room messages remain `#chat`. Implicit Telegram topic-root `reply_to_message` pointers harvest topic titles without triggering false reply-to-bot wakes. |
| Transcript hoovering & durable actors | Every message in a bound room (including captionless photos, voice notes, audio clips, PDFs, static stickers, and documents) is spooled durably in SqlRite without waking the model or downloading binary bytes; media metadata maps `(workspace_id, message_id) → media_ref` in durable state and emits compact `media` entries (with lazy `<mcpAlias>:///resources/chat%3A%2F%2Fmedia%2F<messageId>%2F<fileName>` URIs when MCP is enabled) inside `session://<session>/transcript/YYYY-MM-DD.jsonl` (`application/jsonl`, 0-token lazy pull queryable via negative tail ranges, JSONPath `$`, and XPath `//`). Waking room prompts never stuff third-party untrusted message bodies into the waking speaker's turn (zero in-memory preview ring buffers); instead they carry pure structural provenance — optional thread `Topic`, optional causal `Replying to message <id>` (+ speaker identity when replying), and `Transcript: session://<session>/transcript/YYYY-MM-DD.jsonl` with the durable newly-flushed message count and tail-range hint. On wake or DM turn, direct media attachments (plus media attached to a replied-to message) within `PLURNKBOT_MAX_MEDIA_BYTES` are downloaded via `adapter.downloadMedia` (enforcing streaming byte limits and token redaction) and forwarded as standard ACP v2 `session/prompt` `image` / `audio` / `resource` content blocks so `plurnk-service` stages them natively under `session://<session>/attachments/...`; oversized, unsupported, or failed downloads degrade cleanly to textual notes without dropping the turn. Prompts carry structured `_meta.plurnk.actor = { id, handle?, name? }` and support optional `_meta.plurnk.reply` / `_meta.plurnk.wake`. If backend startup (`ensureService`) or prompt dispatch fails during a room wake or DM turn, typing stops immediately, `onError` fires, and a concise user-facing error reply is posted (including `507` storage quota guidance) so reactions never hang silently. |
| ACP speech streaming & Watch fallback | `PlurnkAcpBridge` subscribes active ACP sessions to `session/update` (`agent_message_chunk`), delivering intermediate `send` and terminal `done`/`fail` speech directly without `log.read` round-trips (ignoring proposed rows and non-speech ops such as bodied `wait`) and threading exact 1:1 `replyToMessageId` via `_meta.plurnk.repliedToMessageIds` / `inReplyTo` and opaque `buildPromptMessageId` encoding. `NotificationsClient` subscribes to `GET /notifications` in Watch mode (`workspace/created`, `workspace/renamed`, `session/created`, `session/replied`, `loop/started`, `loop/terminated`) with `Last-Event-ID` resume for workspace/session catalog state, typing heartbeats, and disconnected/scheduled `session/replied` fallback (resolving `continued === true` bodies via `log.read`), deduplicating across both ACP and Watch streams by log entry ID and coordinate. |
| Inline proposal approvals, elicitations & room policy | `PlurnkAcpBridge` forwards optional per-loop `_meta.plurnk.proposalPolicy` (`PLURNKBOT_GROUP_PROPOSALS`, applied to every prompt targeting a room-bound workspace whether from the room or from the owner's DM, while personal non-room DMs inherit daemon/workspace policy) and races both `session/requestPermission` and owner-DM `elicitation/create` (`mode: "form"` single-field enum/`oneOf`/boolean/free-text questions and `mode: "url"` HTTPS links such as MCP OAuth, advertising `interactive: true` on owner DMs while keeping rooms `interactive: false`) alongside `plurnk-web` (never auto-rejecting on delivery errors). `ChatBridge` renders Markdown approval cards with inline **Approve / Reject** buttons (plus **Review in Web** only for HTTPS URLs) exclusively to the owner's private DM via `adapter.sendDirectMessage`, posting only a neutral button-free status placeholder in group rooms (`⏳ Waiting for owner approval in private DM…`, or a button-free `/start` DM hint if DM initiation fails). Owner-DM elicitations render compact choice keyboards (`elic:c:*`), free-text reply capture (with `/cancel` and command passthrough), or HTTPS URL links (`mode: "url"`), collapsing via `adapter.editMessage` on settlement, `elicitation/complete`, web resolution, or abort. Proposal and elicitation interactions strictly verify engine, `actor.userId === ownerChatUserId`, and `roomId === record.roomId`. |
| Formatting & live feedback | `ChatBridge` emits engine-neutral Markdown; `TelegramAdapter` converts Markdown to safe Telegram HTML (`markdownToTelegramHtml`, preserving code blocks and `snake_case` identifiers) with automatic plain-text fallback on HTTP `400` entity parse errors and 4,096-character chunking. Active loops maintain a 4s thread-aware `typing` heartbeat (`loop/started` → `loop/terminated`/`done`/`fail`) and acknowledge room wakes with a best-effort `👀` reaction when supported by the adapter. |

---

## §plurnkbot-mcp Loopback MCP Server

`PlurnkbotMcpServer` exposes Streamable HTTP MCP (`2025-03-26`) at `POST /mcp` (and `DELETE /mcp`) under strict boundary enforcement:

| Contract | Requirement |
| --- | --- |
| Loopback & auth boundary | Rejects non-loopback peers or forwarded proxy headers (`X-Forwarded-*`, `Forwarded`) with `404`. Authenticates `Authorization: Bearer <token>` via `authenticateToken` (`401` on failure) and requires `X-Plurnk-Workspace`. |
| Workspace & thread scoping | Resolves the bound workspace strictly for the authenticated owner and scopes `send_message`, `react`, and `room_info` to that workspace's bound chat adapter, room (or DM via `sendDirectMessage`), and optional session thread (`#topic-<id>`, resolved from `params._meta.plurnkSession` or fallback `X-Plurnk-Session` header). Advertises standard MCP tool annotations (`readOnlyHint: true` on `room_info`; `readOnlyHint: false` on `send_message` and `react`) so read-only room inspection never triggers host-effect proposal gates. Records outbound room messages in the room transcript. |
| Lazy media MCP resources | Advertises `capabilities.resources`, serves `resources/templates/list` (`chat://media/{messageId}`), `resources/list` (recent media metadata for the bound active workspace), and `resources/read` (`chat://media/<messageId>[/<fileName>]`). Strictly looks up `(workspace_id, message_id)` in durable state (never accepting arbitrary engine file references), enforces `PLURNKBOT_MAX_MEDIA_BYTES`, downloads on demand via `adapter.downloadMedia`, and returns base64 `blob` for binary media (`image/*`, `audio/*`, `application/pdf`, etc.) or UTF-8 `text` for textual documents. |
