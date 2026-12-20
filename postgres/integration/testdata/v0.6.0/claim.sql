WITH versions AS (
	SELECT key AS saga, value::bigint AS version FROM jsonb_each_text($2::jsonb)
), due AS (
	SELECT r.saga, r.id FROM "sagas" r JOIN versions v ON v.saga = r.saga
	WHERE r.status = 0 AND r.due <= now() AND r.saga_version <= v.version
		AND (r.owner = '' OR r.lease_until <= now())
	ORDER BY r.wake NULLS FIRST, r.saga, r.id
	LIMIT $4
	FOR UPDATE OF r SKIP LOCKED
), claimed AS (
	UPDATE "sagas" r SET owner = $1, lease_until = now() + $3::bigint * interval '1 microsecond',
		epoch = r.epoch + 1, revision = r.revision + 1
	FROM due WHERE r.saga = due.saga AND r.id = due.id
	RETURNING r.*
)
SELECT r.saga, r.id, r.saga_version, r.state, r.data, r.visit, r.effect_done, r.attempts,
	r.error, r.cause, r.status, r.wake, r.retry_at, r.deadline, r.owner, r.lease_until, r.epoch,
	r.seen, r.revision, r.created_at, r.updated_at, r.inbox FROM claimed r ORDER BY r.wake NULLS FIRST, r.saga, r.id
