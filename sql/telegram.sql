-- PREP: upsertWorkspace
INSERT INTO workspaces (
    owner_tgid,
    workspace_id,
    label,
    kind,
    chat_id,
    active
)
VALUES (
    $ownerTgid,
    $workspaceId,
    $label,
    $kind,
    $chatId,
    $active
)
ON CONFLICT(owner_tgid, workspace_id) DO UPDATE SET
    label = excluded.label,
    kind = excluded.kind,
    chat_id = COALESCE(excluded.chat_id, workspaces.chat_id),
    active = excluded.active,
    updated_at = datetime('now')
RETURNING
    id,
    owner_tgid,
    workspace_id,
    label,
    kind,
    chat_id,
    active,
    last_hoovered_at;

-- PREP: getWorkspaceByChatId
SELECT
    id,
    owner_tgid,
    workspace_id,
    label,
    kind,
    chat_id,
    active,
    last_hoovered_at
FROM workspaces
WHERE chat_id = $chatId;

-- PREP: getWorkspaceByOwnerAndId
SELECT
    id,
    owner_tgid,
    workspace_id,
    label,
    kind,
    chat_id,
    active,
    last_hoovered_at
FROM workspaces
WHERE owner_tgid = $ownerTgid
  AND workspace_id = $workspaceId;

-- PREP: listWorkspacesByOwner
SELECT
    id,
    owner_tgid,
    workspace_id,
    label,
    kind,
    chat_id,
    active,
    last_hoovered_at
FROM workspaces
WHERE owner_tgid = $ownerTgid
ORDER BY active DESC, kind ASC, id ASC;

-- PREP: deactivateWorkspaceByChatId
UPDATE workspaces
SET
    active = 0,
    updated_at = datetime('now')
WHERE chat_id = $chatId
RETURNING
    id,
    owner_tgid,
    workspace_id,
    label,
    kind,
    chat_id,
    active,
    last_hoovered_at;

-- PREP: detachChatIdFromWorkspace
UPDATE workspaces
SET
    chat_id = NULL,
    active = 0,
    updated_at = datetime('now')
WHERE chat_id = $chatId;

-- PREP: migrateWorkspaceChatId
UPDATE workspaces
SET
    chat_id = $newChatId,
    updated_at = datetime('now')
WHERE chat_id = $oldChatId
RETURNING
    id,
    owner_tgid,
    workspace_id,
    label,
    kind,
    chat_id,
    active,
    last_hoovered_at;

-- PREP: touchWorkspaceHoovered
UPDATE workspaces
SET
    last_hoovered_at = $hooveredAt,
    updated_at = datetime('now')
WHERE id = $id;

-- PREP: setDmActiveWorkspace
INSERT INTO dm_preferences (
    owner_tgid,
    active_workspace_id,
    active_session_name
)
VALUES (
    $ownerTgid,
    $activeWorkspaceId,
    'dm'
)
ON CONFLICT(owner_tgid) DO UPDATE SET
    active_workspace_id = excluded.active_workspace_id,
    updated_at = datetime('now')
RETURNING
    owner_tgid,
    active_workspace_id,
    active_session_name;

-- PREP: setDmActiveSession
UPDATE dm_preferences
SET
    active_session_name = $activeSessionName,
    updated_at = datetime('now')
WHERE owner_tgid = $ownerTgid
RETURNING
    owner_tgid,
    active_workspace_id,
    active_session_name;

-- PREP: getDmPreferenceByOwner
SELECT
    owner_tgid,
    active_workspace_id,
    active_session_name
FROM dm_preferences
WHERE owner_tgid = $ownerTgid;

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

-- PREP: upsertTelegramTopic
INSERT INTO telegram_topics (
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

-- PREP: updateTelegramTopicClosed
UPDATE telegram_topics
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

-- PREP: getTelegramTopic
SELECT
    workspace_id,
    thread_id,
    title,
    closed
FROM telegram_topics
WHERE workspace_id = $workspaceId
  AND thread_id = $threadId;

-- PREP: recordTelegramUpdate
INSERT OR IGNORE INTO telegram_updates (
    update_id,
    received_at
)
VALUES (
    $updateId,
    $receivedAt
)
RETURNING update_id;

-- PREP: trimTelegramUpdates
DELETE FROM telegram_updates
WHERE update_id NOT IN (
    SELECT update_id
    FROM telegram_updates
    ORDER BY update_id DESC
    LIMIT $maxRows
);

-- PREP: upsertTelegramMedia
INSERT INTO telegram_media (
    workspace_id,
    message_id,
    session_name,
    file_id,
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
    $fileId,
    $kind,
    $mimeType,
    $fileName,
    $sizeBytes,
    $durationSec
)
ON CONFLICT(workspace_id, message_id) DO UPDATE SET
    session_name = excluded.session_name,
    file_id = excluded.file_id,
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
    file_id,
    kind,
    mime_type,
    file_name,
    size_bytes,
    duration_sec,
    created_at;

-- PREP: getTelegramMedia
SELECT
    workspace_id,
    message_id,
    session_name,
    file_id,
    kind,
    mime_type,
    file_name,
    size_bytes,
    duration_sec,
    created_at
FROM telegram_media
WHERE workspace_id = $workspaceId
  AND message_id = $messageId;

-- PREP: listTelegramMedia
SELECT
    workspace_id,
    message_id,
    session_name,
    file_id,
    kind,
    mime_type,
    file_name,
    size_bytes,
    duration_sec,
    created_at
FROM telegram_media
WHERE workspace_id = $workspaceId
ORDER BY created_at DESC, CAST(message_id AS INTEGER) DESC
LIMIT $limit;

-- PREP: trimTelegramMedia
DELETE FROM telegram_media
WHERE workspace_id = $workspaceId
  AND message_id NOT IN (
      SELECT message_id
      FROM telegram_media
      WHERE workspace_id = $workspaceId
      ORDER BY created_at DESC, CAST(message_id AS INTEGER) DESC
      LIMIT $maxRows
  );
