CREATE TABLE IF NOT EXISTS "sagas_schema" (version integer NOT NULL);
CREATE TABLE IF NOT EXISTS "sagas" (
	-- Ordered by their bytes, as Go orders strings.
	saga         text COLLATE "C" NOT NULL,
	id           text COLLATE "C" NOT NULL,
	saga_version bigint NOT NULL,
	state        text NOT NULL,
	data         bytea,
	visit        bigint NOT NULL,
	effect_done  boolean NOT NULL,
	attempts     bigint NOT NULL,
	error        text NOT NULL,
	cause        text NOT NULL,
	status       smallint NOT NULL,
	wake         timestamptz,
	retry_at     timestamptz,
	deadline     timestamptz,
	owner        text NOT NULL,
	lease_until  timestamptz,
	epoch        bigint NOT NULL,
	seen         bigint NOT NULL,
	-- The signals waiting, a JSON array of {seq, event, payload, version},
	-- payload in base64; and the Seq last given.
	inbox        jsonb NOT NULL,
	last_seq     bigint NOT NULL,
	revision     bigint NOT NULL,
	created_at   timestamptz NOT NULL,
	updated_at   timestamptz NOT NULL,
	-- When the run is due: at once if the newest signal waiting is past
	-- what its owner has seen, else at its wake.
	due          timestamptz GENERATED ALWAYS AS
		(CASE WHEN (inbox->-1->>'seq')::bigint > seen THEN '-infinity'::timestamptz ELSE wake END) STORED,
	PRIMARY KEY (saga, id)
);
CREATE INDEX IF NOT EXISTS "sagas_due" ON "sagas" (saga, due) WHERE status = 0;
INSERT INTO "sagas_schema" VALUES (1);
