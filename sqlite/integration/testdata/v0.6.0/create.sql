INSERT INTO "sagas" (saga, id, saga_version, state, data, visit, effect_done, attempts,
	error, cause, status, wake, retry_at, deadline, owner, lease_until, epoch, seen, inbox, last_seq,
	revision, created_at, updated_at)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, '', NULL, 0, 0, '[]', 0, 1, ?15, ?15)
ON CONFLICT (saga, id) DO NOTHING
RETURNING saga, id, saga_version, state, data, visit, effect_done, attempts,
	error, cause, status, wake, retry_at, deadline, owner, lease_until, epoch,
	seen, revision, created_at, updated_at, inbox
