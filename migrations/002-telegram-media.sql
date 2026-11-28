-- MIGRATE: 2 telegramMedia
CREATE TABLE telegram_media (
    workspace_id INTEGER NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    message_id TEXT NOT NULL CHECK (
        length(message_id) BETWEEN 1 AND 32
        AND message_id NOT GLOB '*[^0-9]*'
    ),
    session_name TEXT NOT NULL DEFAULT 'chat' CHECK (length(session_name) BETWEEN 1 AND 64),
    file_id TEXT NOT NULL CHECK (length(file_id) BETWEEN 1 AND 512),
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

CREATE INDEX telegram_media_workspace_created
    ON telegram_media(workspace_id, created_at DESC, message_id DESC);
