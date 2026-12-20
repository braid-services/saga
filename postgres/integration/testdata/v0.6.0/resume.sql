WITH run AS (
	SELECT 1 FROM "sagas" WHERE saga = $1 AND id = $2
), up AS (
	UPDATE "sagas" SET status = 0, attempts = 0, wake = now(), retry_at = NULL,
		revision = revision + 1, updated_at = now()
	WHERE saga = $1 AND id = $2 AND status = 2
)
SELECT count(*) FROM run
