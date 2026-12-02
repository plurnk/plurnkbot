# @plurnk/plurnkbot Specification

This document is the normative contract for `@plurnk/plurnkbot`, the open-source self-hosted Telegram bot and embeddable Telegram-to-Plurnk ACP bridge. Every `{§...}` requirement below is witness-checked against source and tests by `plurnk-spec-check`.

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
| `PLURNKBOT_MCP_ALIAS` | `plurnkbot` | Lowercase MCP alias (`^[a-z][a-z0-9_-]{0,62}$`) configured in `plurnk-service` (`PLURNK_MCP_<alias>`) used to emit lazy `<alias>:///resources/...` URIs for hoovered group media when MCP is enabled. |
| `PLURNKBOT_MAX_MEDIA_BYTES` | `10485760` | Maximum Telegram media download size in bytes (`1..20971520`, bounded by Telegram Bot API's 20 MiB `getFile` ceiling). |
| `PLURNKBOT_ALLOW_PUBLIC_GROUPS` | `0` | Whether public Telegram supergroups with a `@username` handle may be linked or kept active (`0` or `1`). Default `0` refuses public `@username` groups on join, `/bind`, and live messages. |
| `PLURNKBOT_GROUP_WAKE` | `all` | Who may trigger model wakes in a bound group via `@mention`, reply-to-bot, or command: `all` (any group member) or `owners` (strictly the bound workspace's `ownerTgid`; non-owner messages still spool silently). |
| `PLURNKBOT_GROUP_PROPOSALS` | `review` | Per-loop `_meta.plurnk.proposalPolicy` stamped on prompts targeting any group-bound workspace (whether triggered from the group or from the owner's DM via `/use`): `review` (overrides daemon `accept`), `reject` (vetoes all gated effects), or `inherit` (defer to daemon/workspace policy). Personal non-group DM workspaces always inherit the user's policy. |
| `PLURNKBOT_STOP_TIMEOUT_MS` | `10000` | Positive graceful shutdown drain budget in milliseconds. |
| `PLURNKBOT_DB_PATH` | `data/plurnkbot.db` | Local SQLite database storing Telegram chat bindings, topics, DM preferences, transcript spools, and update deduplication. |

Secrets (`TELEGRAM_BOT_TOKEN`, optional `PLURNK_AUTH_TOKEN`, and `PLURNKBOT_MCP_TOKEN`) enter exclusively via process environment or gitignored `0600` `.env.keys`, never `.env.defaults` or source code, and are redacted from error messages.

---

## §plurnkbot-runner Standalone Runner and HTTP Lifecycle

| Contract | Requirement |
| --- | --- |
| Default zero-port polling | When `PLURNKBOT_TRANSPORT=polling` and `PLURNKBOT_MCP_ENABLED=0`, startup opens no listening TCP socket, clears any stale webhook via `deleteWebhook`, and runs `TelegramPoller` with exponential backoff and immediate `AbortSignal` cancellation on shutdown. |
| Webhook / MCP HTTP listener | Opened only when `PLURNKBOT_TRANSPORT=webhook` or `PLURNKBOT_MCP_ENABLED=1`. Serves `GET /health`, optional `POST /webhooks/telegram`, and optional loopback-only `/mcp`. Returns RFC 9457 Problem Details (`application/problem+json`) for errors (`404`, `405`, `503` during drain). |
| Handle auto-discovery & commands | Resolves `botHandle` from `PLURNKBOT_BOT_HANDLE` or Telegram `getMe`, then registers `DEFAULT_PRIVATE_BOT_COMMANDS` (`all_private_chats`) and `DEFAULT_GROUP_BOT_COMMANDS` (`all_group_chats`) via `setMyCommands`. |
| Graceful shutdown | `stop()` aborts polling, flips HTTP health/routes to `503`, drains in-flight HTTP and Telegram tasks within `PLURNKBOT_STOP_TIMEOUT_MS`, closes ACP/SSE connections, and closes SQLite cleanly. |

---

## §plurnkbot-backend-seam Plurnk Runtime and State Seams

`@plurnk/plurnkbot` separates Telegram/ACP bridge mechanics from hosting topology through two public TypeScript contracts:

| Seam | Contract |
| --- | --- |
| `PlurnkBackend` | Abstracts owner authorization (`authorizeOwner`), Plurnk daemon coordinates + optional bearer auth (`ensureService`), optional quota enforcement (`checkQuota`), workspace ID validation (`validateWorkspaceId`), optional web deep-links (`buildWebSessionUrl`, `webHomeUrl`), optional `/mcp` bearer verification (`authenticateMcpToken`), and remote ACP workspace discovery (`discoverRemoteWorkspaces`). |
| `SingleServiceBackend` | Built-in single-user implementation targeting one `PLURNK_URL`, restricting ownership to `PLURNKBOT_OWNER_TGIDS`, enabling live remote `workspace.list` / `workspace.create` / `workspace.sessions`, emitting HTTPS-only web deep-links, and verifying `PLURNKBOT_MCP_TOKEN` in constant time. |
| `TelegramStateStore` | Abstracts persistence of workspace bindings, DM preferences (`activeWorkspaceId`, `activeSessionName`), forum topics, transcript spool rows, chat-scoped Telegram media metadata (`telegram_media`), and update deduplication. Built-in `SqliteTelegramStateStore` enforces SQL-only boundaries via `@possumtech/sqlrite` (`migrations/`, `sql/`). |

---

## §plurnkbot-telegram-bridge Telegram Bridge, ACP Transport, and Interactivity

| Contract | Requirement |
| --- | --- |
| Ingress deduplication & serialization | Both `handleWebhook` (HKDF-verified via `X-Telegram-Bot-Api-Secret-Token` with `timingSafeEqual`) and `TelegramPoller` funnel raw Telegram updates through `ingestUpdate()`, deduplicating `update_id` in durable state and serializing per-chat/session work. |
| Group binding & admin safety | Joining a group requires an authorized owner who is also a Telegram group administrator (`getChatMember`). When `PLURNKBOT_ALLOW_PUBLIC_GROUPS=0`, public Telegram supergroups with a `@username` handle are refused on join and `/bind`, and any previously bound private group that later acquires a public `@username` is immediately paused (`active = 0`) with a single notice. New group bindings derive a lowercase `<botHandle>_<title>` workspace ID (NFKD ASCII slug capped at 63 chars, falling back to `<botHandle>_<digits>` when title has no alphanumeric characters, gently disambiguated `_2`, `_3`, … against local and live remote workspaces). Re-adding the bot to an existing group owned by the same admin preserves its existing workspace ID instead of creating a duplicate. Join disclosures truthfully reflect Telegram message visibility (`getMe().can_read_all_group_messages` + `my_chat_member` role) and `PLURNKBOT_GROUP_WAKE` (`all` vs. `owners`), and in-place bot promotions/demotions never re-run group linking. Owner demotion pauses live delivery (`active = 0`) both on real-time `chat_member` updates and via cached lazy `getChatMember` verification on group wakes (60s TTL, fail-open on transient API errors) so non-admin bots still enforce admin revocation. Supergroup chat migrations preserve the binding. |
| Live workspace & session binding | Fresh DM sessions default to a `<botHandle>` workspace (`#dm`), while preserving any existing user workspaces. In single-user mode (`discoverRemoteWorkspaces: true`), `/workspaces` merges live `plurnk-service` workspaces (`workspace.list`) with local bindings; `/bind [workspaceId]` lets an authorized group admin attach any group directly to an existing workspace via inline picker or explicit ID; `/sessions` and `/session <name>` switch the active DM session (default `#dm`); `/storage` and `/storage reclaim` in owner DM call `_plurnk/action` `service.storage.status` and `service.storage.reclaim` directly with zero LLM tokens (working identically under delegated bridge auth). Inline keyboard `callback_data` automatically compacts targets exceeding Telegram's 64-byte UTF-8 ceiling into bounded opaque tokens, and `buildWebSessionUrl` encodes `/`-delimited workspace segments matching `plurnk-web`. |
| Forum topics ↔ Plurnk sessions | Group messages with `is_topic_message: true` and `message_thread_id = T` map to Plurnk session `#topic-<T>` (main/General chat remains `#chat`). Implicit Telegram topic-root `reply_to_message` pointers harvest topic titles without triggering false reply-to-bot wakes. |
| Transcript hoovering & durable actors | Every message in a bound group (including captionless photos, voice notes, audio clips, PDFs, static stickers, and documents) is spooled durably in SqlRite without waking the model or downloading binary bytes; media metadata maps `(workspace_id, message_id) → file_id` in durable state and emits compact `media` entries (with lazy `<mcpAlias>:///resources/telegram%3A%2F%2Fmedia%2F<messageId>%2F<fileName>` URIs when MCP is enabled) inside `session://<session>/transcript/YYYY-MM-DD.jsonl` (`application/jsonl`, 0-token lazy pull queryable via negative tail ranges, JSONPath `$`, and XPath `//`). Waking group prompts never stuff third-party untrusted message bodies into the waking speaker's turn (zero in-memory preview ring buffers); instead they carry pure structural provenance — optional forum `Topic`, optional causal `Replying to message <id>` (+ speaker identity when replying), and `Transcript: session://<session>/transcript/YYYY-MM-DD.jsonl` with the durable newly-flushed message count and tail-range hint. On wake (mention, reply-to-bot, or command) or DM turn, direct media attachments (plus media attached to a replied-to message) within `PLURNKBOT_MAX_MEDIA_BYTES` are downloaded via `getFile` (enforcing streaming byte limits and token redaction) and forwarded as standard ACP v2 `session/prompt` `image` / `audio` / `resource` content blocks so `plurnk-service` stages them natively under `session://<session>/attachments/...`; oversized, unsupported, or failed downloads degrade cleanly to textual notes without dropping the turn. Prompts carry structured `_meta.plurnk.actor = { id, handle?, name? }` and support optional `_meta.plurnk.reply` / `_meta.plurnk.wake` for directed non-obligating messages. If backend startup (`ensureService`) or prompt dispatch fails during a group wake or DM turn, typing stops immediately, `onError` fires, and a concise user-facing error reply is posted in Telegram so `👀` reactions never hang silently. |
| ACP speech streaming & Watch fallback | `PlurnkAcpBridge` subscribes active ACP sessions to `session/update` (`agent_message_chunk`), delivering intermediate `send` and terminal `done`/`fail` speech directly without `log.read` round-trips (ignoring proposed rows and non-speech ops such as bodied `wait`) and threading exact 1:1 Telegram `replyToMessageId` via `_meta.plurnk.repliedToMessageIds` / `inReplyTo`. `NotificationsClient` subscribes to `GET /notifications` in Watch mode (`workspace/created`, `workspace/renamed`, `session/created`, `session/replied`, `loop/started`, `loop/terminated`) with `Last-Event-ID` resume for workspace/session catalog state, typing heartbeats, and disconnected/scheduled `session/replied` fallback (resolving `continued === true` bodies via `log.read`), deduplicating across both ACP and Watch streams by log entry ID and coordinate. |
| Inline proposal approvals, elicitations & group policy | `PlurnkAcpBridge` forwards optional per-loop `_meta.plurnk.proposalPolicy` (`PLURNKBOT_GROUP_PROPOSALS`, applied to every prompt targeting a group-bound workspace whether from the group chat or from the owner's DM, while personal non-group DMs inherit daemon/workspace policy) and races both `session/requestPermission` and owner-DM `elicitation/create` (`mode: "form"` single-field enum/`oneOf`/boolean/free-text questions and `mode: "url"` HTTPS links such as MCP OAuth, advertising `interactive: true` on owner DMs while keeping groups `interactive: false`) alongside `plurnk-web` (never auto-rejecting on delivery errors). `TelegramBridge` sends proposal details and inline **Approve / Reject** buttons (plus **Review in Web** only for HTTPS URLs) exclusively to the owner's private DM (`chatId = ownerTgid`), posting only a neutral button-free status placeholder in group chats (`⏳ Waiting for owner approval in private DM…`, or a button-free `/start` DM hint if DM initiation fails). Owner-DM elicitations render compact choice keyboards (`elic:c:*`), free-text reply capture (with `/cancel` and command passthrough), or HTTPS URL links (`mode: "url"`), collapsing via `editMessageText` on settlement, `elicitation/complete`, web resolution, or abort. Proposal and elicitation callbacks strictly verify both `callback_query.from.id === ownerTgid` and `chatId === ownerTgid`. |
| Formatting & live feedback | Outbound replies convert Markdown to safe Telegram HTML (`markdownToTelegramHtml`, preserving code blocks and `snake_case` identifiers) with automatic plain-text fallback on HTTP `400` entity parse errors and 4,096-character chunking. Active loops maintain a 4s topic-aware `typing` heartbeat (`loop/started` → `loop/terminated`/`done`/`fail`) and acknowledge group wakes with a best-effort `👀` reaction. |

---

## §plurnkbot-mcp Loopback MCP Server

`PlurnkbotMcpServer` exposes Streamable HTTP MCP (`2025-03-26`) at `POST /mcp` (and `DELETE /mcp`) under strict boundary enforcement:

| Contract | Requirement |
| --- | --- |
| Loopback & auth boundary | Rejects non-loopback peers or forwarded proxy headers (`X-Forwarded-*`, `Forwarded`) with `404`. Authenticates `Authorization: Bearer <token>` via `authenticateToken` (`401` on failure) and requires `X-Plurnk-Workspace`. |
| Workspace & topic scoping | Resolves the bound workspace strictly for the authenticated owner and scopes `send_message`, `react`, and `room_info` to that workspace's Telegram chat and optional session topic thread (`#topic-<T>`, resolved from `params._meta.plurnkSession` or fallback `X-Plurnk-Session` header). Advertises standard MCP tool annotations (`readOnlyHint: true` on `room_info`; `readOnlyHint: false` on `send_message` and `react`) so read-only room inspection never triggers host-effect proposal gates. Records outbound group messages in the room transcript. |
| Lazy media MCP resources | Advertises `capabilities.resources`, serves `resources/templates/list` (`telegram://media/{messageId}`), `resources/list` (recent media metadata for the bound active workspace), and `resources/read` (`telegram://media/<messageId>[/<fileName>]`). Strictly looks up `(workspace_id, message_id)` in durable state (never accepting arbitrary Telegram `file_id`s), enforces `PLURNKBOT_MAX_MEDIA_BYTES`, downloads on demand via Telegram `getFile`, and returns base64 `blob` for binary media (`image/*`, `audio/*`, `application/pdf`, etc.) or UTF-8 `text` for textual documents. |
