UPDATE "sagas" SET owner = ?1, lease_until = ?3, epoch = epoch + 1, revision = revision + 1
WHERE rowid IN (
	SELECT r.rowid FROM json_each(?2) v CROSS JOIN "sagas" r ON r.saga = v.key
	WHERE r.status = 0 AND r.due <= ?4 AND r.saga_version <= v.value
		AND (r.owner = '' OR r.lease_until <= ?4)
	ORDER BY r.wake, r.saga, r.id -- NULLs first
	LIMIT ?5
)
RETURNING saga, id, saga_version, state, data, visit, effect_done, attempts,
	error, cause, status, wake, retry_at, deadline, owner, lease_until, epoch,
	seen, revision, created_at, updated_at, inbox
