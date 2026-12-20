WITH run AS (
	SELECT status, jsonb_array_length(inbox) AS n FROM "sagas" WHERE saga = $1 AND id = $2
), added AS (
	UPDATE "sagas" SET
		inbox = inbox || jsonb_build_array(jsonb_build_object('seq', GREATEST(last_seq, seen) + 1,
			'event', $3::text, 'payload', translate(encode($4::bytea, 'base64'), E'\n', ''), 'version', $5::bigint)),
		last_seq = GREATEST(last_seq, seen) + 1, saga_version = GREATEST(saga_version, $5::bigint),
		revision = revision + 1, updated_at = now()
	WHERE saga = $1 AND id = $2 AND status <> 1 AND jsonb_array_length(inbox) < $6
	RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM added), EXISTS (SELECT 1 FROM run), COALESCE((SELECT status FROM run), 0),
	COALESCE((SELECT n FROM run), 0)
