UPDATE "sagas" SET
	inbox = json_insert(inbox, '$[#]', json_set(?3, '$.seq', max(last_seq, seen) + 1)),
	last_seq = max(last_seq, seen) + 1, saga_version = max(saga_version, ?4),
	revision = revision + 1, updated_at = ?5
WHERE saga = ?1 AND id = ?2 AND status <> 1 AND json_array_length(inbox) < ?6
