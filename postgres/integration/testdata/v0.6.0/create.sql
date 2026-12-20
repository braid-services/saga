INSERT INTO "sagas" AS r (saga, id, saga_version, state, data, visit, effect_done, attempts,
	error, cause, status, wake, retry_at, deadline, owner, lease_until, epoch, seen, inbox, last_seq,
	revision, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, '', NULL, 0, 0, '[]', 0, 1, now(), now())
ON CONFLICT (saga, id) DO NOTHING
RETURNING r.saga, r.id, r.saga_version, r.state, r.data, r.visit, r.effect_done, r.attempts,
	r.error, r.cause, r.status, r.wake, r.retry_at, r.deadline, r.owner, r.lease_until, r.epoch,
	r.seen, r.revision, r.created_at, r.updated_at, r.inbox
