UPDATE "sagas" SET status = 0, attempts = 0, wake = ?3, retry_at = NULL,
	revision = revision + 1, updated_at = ?3
WHERE saga = ?1 AND id = ?2 AND status = 2
