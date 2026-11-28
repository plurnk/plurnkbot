-- MIGRATE: 1 initialSchema
CREATE TABLE workspaces (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner_tgid TEXT NOT NULL CHECK (
        length(owner_tgid) BETWEEN 1 AND 20
        AND owner_tgid GLOB '[1-9]*'
        AND owner_tgid NOT GLOB '*[^0-9]*'
    ),
    workspace_id TEXT NOT NULL CHECK (
        length(workspace_id) BETWEEN 1 AND 63
    ),
    label TEXT NOT NULL CHECK (
        length(trim(label)) BETWEEN 1 AND 160
        AND label = trim(label)
    ),
    kind TEXT NOT NULL CHECK (kind IN ('personal', 'group')),
    chat_id TEXT UNIQUE CHECK (
        chat_id IS NULL
        OR (length(chat_id) BETWEEN 1 AND 32 AND chat_id = trim(chat_id))
    ),
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    last_hoovered_at INTEGER,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (owner_tgid, workspace_id)
) STRICT;

CREATE INDEX workspaces_owner_tgid ON workspaces(owner_tgid);

CREATE TABLE dm_preferences (
    owner_tgid TEXT PRIMARY KEY CHECK (
        length(owner_tgid) BETWEEN 1 AND 20
        AND owner_tgid GLOB '[1-9]*'
        AND owner_tgid NOT GLOB '*[^0-9]*'
    ),
    active_workspace_id TEXT NOT NULL CHECK (
        length(active_workspace_id) BETWEEN 1 AND 63
    ),
    active_session_name TEXT NOT NULL DEFAULT 'dm' CHECK (
        length(active_session_name) BETWEEN 1 AND 64
    ),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
) STRICT;

CREATE TABLE telegram_topics (
    workspace_id INTEGER NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    thread_id INTEGER NOT NULL CHECK (thread_id > 0),
    title TEXT NOT NULL CHECK (
        length(trim(title)) BETWEEN 1 AND 160
        AND title = trim(title)
    ),
    closed INTEGER NOT NULL DEFAULT 0 CHECK (closed IN (0, 1)),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (workspace_id, thread_id)
) STRICT;

CREATE TABLE transcript_spool (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    workspace_id INTEGER NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    session_name TEXT NOT NULL DEFAULT 'chat' CHECK (length(session_name) BETWEEN 1 AND 64),
    day TEXT NOT NULL CHECK (length(day) = 10),
    line TEXT NOT NULL CHECK (length(line) > 0),
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
) STRICT;

CREATE INDEX transcript_spool_workspace_session_id
    ON transcript_spool(workspace_id, session_name, id);

CREATE TABLE telegram_updates (
    update_id INTEGER PRIMARY KEY CHECK (update_id >= 0),
    received_at INTEGER NOT NULL CHECK (received_at >= 0)
) STRICT;
