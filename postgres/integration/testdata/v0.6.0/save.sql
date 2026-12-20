UPDATE "sagas" r SET saga_version = GREATEST(r.saga_version, $3), state = $4, data = $5,
	visit = $6, effect_done = $7, attempts = $8, error = $9, cause = $10, status = $11, wake = $12,
	retry_at = $13, deadline = $14, seen = $15,
	owner = CASE WHEN $16 = '' THEN '' ELSE r.owner END,
	lease_until = CASE WHEN $16 = '' THEN NULL ELSE r.lease_until END,
	inbox = (SELECT COALESCE(jsonb_agg(e ORDER BY (e->>'seq')::bigint), '[]'::jsonb)
		FROM jsonb_array_elements(r.inbox) e
		WHERE NOT ($18::jsonb @> to_jsonb((e->>'seq')::bigint))),
	revision = r.revision + 1, updated_at = now()
WHERE r.saga = $1 AND r.id = $2 AND r.epoch = $17
RETURNING r.saga, r.id, r.saga_version, r.state, r.data, r.visit, r.effect_done, r.attempts,
	r.error, r.cause, r.status, r.wake, r.retry_at, r.deadline, r.owner, r.lease_until, r.epoch,
	r.seen, r.revision, r.created_at, r.updated_at, r.inbox
