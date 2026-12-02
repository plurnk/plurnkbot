-- PREP: upsertWorkspace
INSERT INTO workspaces (
    owner_id,
    workspace_id,
    label,
    kind,
    engine,
    room_id,
    active
)
VALUES (
    $ownerId,
    $workspaceId,
    $label,
    $kind,
    $engine,
    $roomId,
    $active
)
ON CONFLICT(owner_id, workspace_id) DO UPDATE SET
    label = excluded.label,
    kind = excluded.kind,
    engine = excluded.engine,
    room_id = COALESCE(excluded.room_id, workspaces.room_id),
    active = excluded.active,
    updated_at = datetime('now')
RETURNING
    id,
    owner_id,
    workspace_id,
    label,
    kind,
    engine,
    room_id,
    active,
    last_hoovered_at;

-- PREP: getWorkspaceByRoom
SELECT
    id,
    owner_id,
    workspace_id,
    label,
    kind,
    engine,
    room_id,
    active,
    last_hoovered_at
FROM workspaces
WHERE engine = $engine
  AND room_id = $roomId;

-- PREP: getWorkspaceByOwnerAndId
SELECT
    id,
    owner_id,
    workspace_id,
    label,
    kind,
    engine,
    room_id,
    active,
    last_hoovered_at
FROM workspaces
WHERE owner_id = $ownerId
  AND workspace_id = $workspaceId;

-- PREP: listWorkspacesByOwner
SELECT
    id,
    owner_id,
    workspace_id,
    label,
    kind,
    engine,
    room_id,
    active,
    last_hoovered_at
FROM workspaces
WHERE owner_id = $ownerId
ORDER BY active DESC, kind ASC, id ASC;

-- PREP: deactivateWorkspaceByRoom
UPDATE workspaces
SET
    active = 0,
    updated_at = datetime('now')
WHERE engine = $engine
  AND room_id = $roomId
RETURNING
    id,
    owner_id,
    workspace_id,
    label,
    kind,
    engine,
    room_id,
    active,
    last_hoovered_at;

-- PREP: detachRoomFromWorkspace
UPDATE workspaces
SET
    room_id = NULL,
    active = 0,
    updated_at = datetime('now')
WHERE engine = $engine
  AND room_id = $roomId;

-- PREP: migrateWorkspaceRoom
UPDATE workspaces
SET
    room_id = $newRoomId,
    updated_at = datetime('now')
WHERE engine = $engine
  AND room_id = $oldRoomId
RETURNING
    id,
    owner_id,
    workspace_id,
    label,
    kind,
    engine,
    room_id,
    active,
    last_hoovered_at;

-- PREP: deleteWorkspaceByOwnerAndId
DELETE FROM workspaces
WHERE owner_id = $ownerId
  AND workspace_id = $workspaceId
RETURNING
    id,
    owner_id,
    workspace_id,
    label,
    kind,
    engine,
    room_id,
    active,
    last_hoovered_at;

-- PREP: touchWorkspaceHoovered
UPDATE workspaces
SET
    last_hoovered_at = $hooveredAt,
    updated_at = datetime('now')
WHERE id = $id;

-- PREP: clearDmPreferenceForWorkspace
DELETE FROM dm_preferences
WHERE owner_id = $ownerId
  AND active_workspace_id = $workspaceId;

-- PREP: setDmActiveWorkspace
INSERT INTO dm_preferences (
    owner_id,
    active_workspace_id,
    active_session_name
)
VALUES (
    $ownerId,
    $activeWorkspaceId,
    'dm'
)
ON CONFLICT(owner_id) DO UPDATE SET
    active_workspace_id = excluded.active_workspace_id,
    active_session_name = CASE
        WHEN dm_preferences.active_workspace_id = excluded.active_workspace_id
            THEN dm_preferences.active_session_name
        ELSE 'dm'
    END,
    updated_at = datetime('now')
RETURNING
    owner_id,
    active_workspace_id,
    active_session_name;

-- PREP: setDmActiveSession
UPDATE dm_preferences
SET
    active_session_name = $activeSessionName,
    updated_at = datetime('now')
WHERE owner_id = $ownerId
RETURNING
    owner_id,
    active_workspace_id,
    active_session_name;

-- PREP: getDmPreferenceByOwner
SELECT
    owner_id,
    active_workspace_id,
    active_session_name
FROM dm_preferences
WHERE owner_id = $ownerId;

-- PREP: insertTranscriptSpool
INSERT INTO transcript_spool (
    workspace_id,
    session_name,
    day,
    line
)
VALUES (
    $workspaceId,
    $sessionName,
    $day,
    $line
)
RETURNING
    id,
    session_name,
    day,
    line;

-- PREP: listTranscriptSpool
SELECT
    id,
    session_name,
    day,
    line
FROM transcript_spool
WHERE workspace_id = $workspaceId
  AND session_name = $sessionName
ORDER BY id ASC;

-- PREP: listAllTranscriptSpool
SELECT
    id,
    session_name,
    day,
    line
FROM transcript_spool
WHERE workspace_id = $workspaceId
ORDER BY id ASC;

-- PREP: deleteTranscriptSpoolUpTo
DELETE FROM transcript_spool
WHERE workspace_id = $workspaceId
  AND session_name = $sessionName
  AND day = $day
  AND id <= $maxId;

-- PREP: trimTranscriptSpool
DELETE FROM transcript_spool
WHERE workspace_id = $workspaceId
  AND session_name = $sessionName
  AND id NOT IN (
      SELECT id
      FROM transcript_spool
      WHERE workspace_id = $workspaceId
        AND session_name = $sessionName
      ORDER BY id DESC
      LIMIT $maxRows
  );

-- PREP: upsertChatTopic
INSERT INTO chat_topics (
    workspace_id,
    thread_id,
    title,
    closed
)
VALUES (
    $workspaceId,
    $threadId,
    $title,
    $closed
)
ON CONFLICT(workspace_id, thread_id) DO UPDATE SET
    title = excluded.title,
    closed = excluded.closed,
    updated_at = datetime('now')
RETURNING
    workspace_id,
    thread_id,
    title,
    closed;

-- PREP: updateChatTopicClosed
UPDATE chat_topics
SET
    closed = $closed,
    updated_at = datetime('now')
WHERE workspace_id = $workspaceId
  AND thread_id = $threadId
RETURNING
    workspace_id,
    thread_id,
    title,
    closed;

-- PREP: getChatTopic
SELECT
    workspace_id,
    thread_id,
    title,
    closed
FROM chat_topics
WHERE workspace_id = $workspaceId
  AND thread_id = $threadId;

-- PREP: recordChatEvent
INSERT OR IGNORE INTO chat_events (
    engine,
    event_id,
    received_at
)
VALUES (
    $engine,
    $eventId,
    $receivedAt
)
RETURNING event_id;

-- PREP: trimChatEvents
DELETE FROM chat_events
WHERE engine = $engine
  AND event_id NOT IN (
      SELECT event_id
      FROM chat_events
      WHERE engine = $engine
      ORDER BY received_at DESC, event_id DESC
      LIMIT $maxRows
  );

-- PREP: upsertChatMedia
INSERT INTO chat_media (
    workspace_id,
    message_id,
    session_name,
    media_ref,
    kind,
    mime_type,
    file_name,
    size_bytes,
    duration_sec
)
VALUES (
    $workspaceId,
    $messageId,
    $sessionName,
    $mediaRef,
    $kind,
    $mimeType,
    $fileName,
    $sizeBytes,
    $durationSec
)
ON CONFLICT(workspace_id, message_id) DO UPDATE SET
    session_name = excluded.session_name,
    media_ref = excluded.media_ref,
    kind = excluded.kind,
    mime_type = excluded.mime_type,
    file_name = excluded.file_name,
    size_bytes = excluded.size_bytes,
    duration_sec = excluded.duration_sec,
    created_at = datetime('now')
RETURNING
    workspace_id,
    message_id,
    session_name,
    media_ref,
    kind,
    mime_type,
    file_name,
    size_bytes,
    duration_sec,
    created_at;

-- PREP: getChatMedia
SELECT
    workspace_id,
    message_id,
    session_name,
    media_ref,
    kind,
    mime_type,
    file_name,
    size_bytes,
    duration_sec,
    created_at
FROM chat_media
WHERE workspace_id = $workspaceId
  AND message_id = $messageId;

-- PREP: listChatMedia
SELECT
    workspace_id,
    message_id,
    session_name,
    media_ref,
    kind,
    mime_type,
    file_name,
    size_bytes,
    duration_sec,
    created_at
FROM chat_media
WHERE workspace_id = $workspaceId
ORDER BY created_at DESC, rowid DESC
LIMIT $limit;

-- PREP: trimChatMedia
DELETE FROM chat_media
WHERE workspace_id = $workspaceId
  AND message_id NOT IN (
      SELECT message_id
      FROM chat_media
      WHERE workspace_id = $workspaceId
      ORDER BY created_at DESC, rowid DESC
      LIMIT $maxRows
  );
