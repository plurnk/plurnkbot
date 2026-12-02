-- MIGRATE: 1 initialSchema
CREATE TABLE workspaces (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner_id TEXT NOT NULL CHECK (
        length(trim(owner_id)) BETWEEN 1 AND 128
        AND owner_id = trim(owner_id)
    ),
    workspace_id TEXT NOT NULL CHECK (
        length(workspace_id) BETWEEN 1 AND 63
    ),
    label TEXT NOT NULL CHECK (
        length(trim(label)) BETWEEN 1 AND 160
        AND label = trim(label)
    ),
    kind TEXT NOT NULL CHECK (kind IN ('personal', 'group')),
    engine TEXT NOT NULL CHECK (
        length(trim(engine)) BETWEEN 1 AND 32
        AND engine = trim(engine)
    ),
    room_id TEXT CHECK (
        room_id IS NULL
        OR (length(trim(room_id)) BETWEEN 1 AND 128 AND room_id = trim(room_id))
    ),
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    last_hoovered_at INTEGER,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (owner_id, workspace_id),
    UNIQUE (engine, room_id)
) STRICT;

CREATE INDEX workspaces_owner_id ON workspaces(owner_id);

CREATE TABLE dm_preferences (
    owner_id TEXT PRIMARY KEY CHECK (
        length(trim(owner_id)) BETWEEN 1 AND 128
        AND owner_id = trim(owner_id)
    ),
    active_workspace_id TEXT NOT NULL CHECK (
        length(active_workspace_id) BETWEEN 1 AND 63
    ),
    active_session_name TEXT NOT NULL DEFAULT 'dm' CHECK (
        length(active_session_name) BETWEEN 1 AND 64
    ),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
) STRICT;

CREATE TABLE chat_topics (
    workspace_id INTEGER NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    thread_id TEXT NOT NULL CHECK (
        length(trim(thread_id)) BETWEEN 1 AND 128
        AND thread_id = trim(thread_id)
    ),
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

CREATE TABLE chat_events (
    engine TEXT NOT NULL CHECK (
        length(trim(engine)) BETWEEN 1 AND 32
        AND engine = trim(engine)
    ),
    event_id TEXT NOT NULL CHECK (
        length(trim(event_id)) BETWEEN 1 AND 128
        AND event_id = trim(event_id)
    ),
    received_at INTEGER NOT NULL CHECK (received_at >= 0),
    PRIMARY KEY (engine, event_id)
) STRICT;

CREATE INDEX chat_events_engine_received
    ON chat_events(engine, received_at DESC, event_id DESC);

CREATE TABLE chat_media (
    workspace_id INTEGER NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    message_id TEXT NOT NULL CHECK (
        length(trim(message_id)) BETWEEN 1 AND 128
        AND message_id = trim(message_id)
    ),
    session_name TEXT NOT NULL DEFAULT 'chat' CHECK (length(session_name) BETWEEN 1 AND 64),
    media_ref TEXT NOT NULL CHECK (length(media_ref) BETWEEN 1 AND 512),
    kind TEXT NOT NULL CHECK (
        kind IN ('photo', 'voice', 'audio', 'image', 'pdf', 'document', 'sticker')
    ),
    mime_type TEXT NOT NULL CHECK (length(mime_type) BETWEEN 1 AND 128),
    file_name TEXT NOT NULL CHECK (length(file_name) BETWEEN 1 AND 255),
    size_bytes INTEGER CHECK (size_bytes IS NULL OR size_bytes >= 0),
    duration_sec INTEGER CHECK (duration_sec IS NULL OR duration_sec >= 0),
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (workspace_id, message_id)
) STRICT;

CREATE INDEX chat_media_workspace_created
    ON chat_media(workspace_id, created_at DESC, message_id DESC);
