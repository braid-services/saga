CREATE TABLE "sagas_schema" (version INTEGER NOT NULL) STRICT;
CREATE TABLE "sagas" (
	saga         TEXT NOT NULL,
	id           TEXT NOT NULL,
	saga_version INTEGER NOT NULL,
	state        TEXT NOT NULL,
	data         BLOB,
	visit        INTEGER NOT NULL,
	effect_done  INTEGER NOT NULL,
	attempts     INTEGER NOT NULL,
	error        TEXT NOT NULL,
	cause        TEXT NOT NULL,
	status       INTEGER NOT NULL,
	-- Times are microseconds since 1970, NULL for never.
	wake         INTEGER,
	retry_at     INTEGER,
	deadline     INTEGER,
	owner        TEXT NOT NULL,
	lease_until  INTEGER,
	epoch        INTEGER NOT NULL,
	seen         INTEGER NOT NULL,
	-- The signals waiting, a JSON array of {seq, event, payload, version},
	-- payload in base64; and the Seq last given.
	inbox        TEXT NOT NULL,
	last_seq     INTEGER NOT NULL,
	revision     INTEGER NOT NULL,
	created_at   INTEGER NOT NULL,
	updated_at   INTEGER NOT NULL,
	-- When the run is due: at once if the newest signal waiting is past
	-- what its owner has seen, else at its wake.
	due          INTEGER GENERATED ALWAYS AS
		(CASE WHEN json_extract(inbox, '$[#-1].seq') > seen THEN 0 ELSE wake END) STORED,
	PRIMARY KEY (saga, id)
) STRICT;
CREATE INDEX "sagas_due" ON "sagas" (saga, due) WHERE status = 0;
INSERT INTO "sagas_schema" VALUES (1);
