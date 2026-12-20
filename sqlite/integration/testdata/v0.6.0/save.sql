UPDATE "sagas" SET saga_version = max(saga_version, ?3), state = ?4, data = ?5,
	visit = ?6, effect_done = ?7, attempts = ?8, error = ?9, cause = ?10, status = ?11, wake = ?12,
	retry_at = ?13, deadline = ?14, seen = ?15,
	owner = CASE WHEN ?16 = '' THEN '' ELSE owner END,
	lease_until = CASE WHEN ?16 = '' THEN NULL ELSE lease_until END,
	inbox = (SELECT json_group_array(json(value)) FROM (
		SELECT e.value FROM json_each(inbox) e
		WHERE e.value->>'seq' NOT IN (SELECT value FROM json_each(?18)) ORDER BY e.key)),
	revision = revision + 1, updated_at = ?19
WHERE saga = ?1 AND id = ?2 AND epoch = ?17
RETURNING saga, id, saga_version, state, data, visit, effect_done, attempts,
	error, cause, status, wake, retry_at, deadline, owner, lease_until, epoch,
	seen, revision, created_at, updated_at, inbox
