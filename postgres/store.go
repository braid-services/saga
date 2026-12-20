// Package postgres keeps the runs of braid.services/saga in PostgreSQL: Store is
// a saga.Store, in one table, a row per run, its inbox on the row.
//
//	db, err := sql.Open("pgx", dsn) // any driver for PostgreSQL
//	store, err := postgres.NewStore(db, "braid_sagas")
//	err = store.Migrate(ctx) // or apply store.Schema() with your migrations
//	eng, err := saga.Start(node, saga.Config{Store: store}, orders)
//
// It takes a *sql.DB the application opens, with the driver, credentials and
// pool it chooses. Every change to a run is one statement on its row, so a
// run's state and its signals change together. A statement that changes a
// run waits for one that holds its row, and works on what that one wrote;
// Claim skips such a run instead. Create, Claim and Save return the row as
// they left it.
//
// Leases and due times are read on the database's clock, which every engine
// shares; the times an engine sets, a run's Wake among them, are its own. A
// timer of an engine whose clock is set apart from the database's fires that
// much early or late; a lease is safe all the same, since an engine counts
// its own lease from before it asked for it.
package postgres

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"braid.services/saga"
)

// Store is a saga.Store in PostgreSQL. Engines on several nodes, and
// programs that share the database, share the runs.
type Store struct {
	db *sql.DB
	q  queries
}

var _ saga.Store = (*Store)(nil)

// table is what a table name may be: short enough for the index's name made
// from it. The schema is the search_path's.
var table = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,55}$`)

// NewStore returns the store kept in the table name of db. It does not
// touch the database: Migrate, or the application's own migrations applying
// Schema, creates the table.
func NewStore(db *sql.DB, name string) (*Store, error) {
	if !table.MatchString(name) {
		return nil, fmt.Errorf("saga/postgres: %q is not a table name: lower case letters, digits and _, at most 56", name)
	}
	return &Store{db: db, q: newQueries(name)}, nil
}

// Schema is the SQL that makes the store's tables as this version of the
// package wants them, each statement ending in a semicolon: for an
// application that applies it with its own migrations.
func (s *Store) Schema() string {
	var b strings.Builder
	b.WriteString(s.q.version + ";\n")
	for _, step := range s.q.steps {
		for _, stmt := range step {
			b.WriteString(stmt + ";\n")
		}
	}
	fmt.Fprintf(&b, "INSERT INTO %s VALUES (%d);\n", s.q.versionTable, len(s.q.steps))
	return b.String()
}

// Migrate brings the store's tables to what this version of the package
// wants: it makes them, or takes them on from where an earlier version
// left them, by the version kept beside them. Programs that start at once
// may each call it: they take turns.
func (s *Store) Migrate(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wrap("migrate", err)
	}
	if err = s.migrate(ctx, tx); err != nil {
		_ = tx.Rollback()
		return wrap("migrate", err)
	}
	return wrap("migrate", tx.Commit())
}

func (s *Store) migrate(ctx context.Context, tx *sql.Tx) error {
	// Each step runs only if those before it went well.
	var err error
	do := func(step func() error) {
		if err == nil {
			err = step()
		}
	}
	exec := func(query string, args ...any) func() error {
		return func() error {
			_, err := tx.ExecContext(ctx, query, args...)
			return err
		}
	}
	// The lock is held to the end of the transaction.
	do(exec(`SELECT pg_advisory_xact_lock(hashtext($1))`, "braid.services/saga/postgres "+s.q.versionTable))
	var made bool
	do(func() error {
		return tx.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, s.q.versionTable).Scan(&made)
	})
	var at int
	if made {
		do(func() error {
			return tx.QueryRowContext(ctx, `SELECT COALESCE(max(version), 0) FROM `+s.q.versionTable).Scan(&at)
		})
	}
	// Tables as current as this version wants, or a later version's, are
	// left as they are: a program that may not create tables starts on
	// them all the same.
	if err != nil || at >= len(s.q.steps) {
		return err
	}
	if !made {
		do(exec(s.q.version))
	}
	for _, step := range s.q.steps[at:] {
		for _, stmt := range step {
			do(exec(stmt))
		}
	}
	do(exec(`DELETE FROM ` + s.q.versionTable))
	do(exec(`INSERT INTO `+s.q.versionTable+` VALUES ($1)`, len(s.q.steps)))
	return err
}

// columns of a run, in the order scanRun reads them.
const columns = `r.saga, r.id, r.saga_version, r.state, r.data, r.visit, r.effect_done, r.attempts,
	r.error, r.cause, r.status, r.priority, r.place, r.under, r.wake, r.retry_at, r.deadline, r.owner,
	r.lease_until, r.epoch, r.seen, r.revision, r.created_at, r.updated_at, r.inbox`

// queries are a store's. The names a query gives end in $, which no table's
// may have, so that none hides the store's table.
type queries struct {
	// version makes the table that keeps how many steps were taken; steps
	// are the migrations, in order, each its statements.
	version, versionTable                                         string
	steps                                                         [][]string
	create, get, list, claim, save, renew, signal, status, resume string
	// silence is how long the server waits for a transaction's next statement.
	// lock takes the limits of a claim, and again is the claim's Again; keep,
	// hold, name and raise take sagas under limits from older programs.
	silence, lock, again, keep, hold, name, raise string
}

func newQueries(name string) queries {
	t := `"` + name + `"`
	active, done, stuck := strconv.Itoa(int(saga.Active)), strconv.Itoa(int(saga.Done)), strconv.Itoa(int(saga.Stuck))
	lowest, highest := strconv.Itoa(int(saga.Lowest)), strconv.Itoa(int(saga.Highest))
	versions, limits, sagas := `"`+name+`_schema"`, `"`+name+`$limits"`, `"`+name+`$sagas"`

	// How often a run was saved or resumed, its creation included: a claim adds
	// one to its epoch too, and a signal to its last_seq.
	const saves = `revision - epoch - last_seq`

	// What the claims have in common. $1 is a JSON object of the sagas'
	// versions, and $2 one of the limits, each {slots, spacing}.
	const (
		now   = `statement_timestamp()`
		given = `WITH versions$ AS (
	SELECT key AS saga, value::bigint AS version FROM jsonb_each_text($1::jsonb)
), known$ AS (
	SELECT key AS name, (value->>'slots')::bigint AS slots,
		(value->>'spacing')::bigint * interval '1 microsecond' AS spacing
	FROM jsonb_each($2::jsonb)
)`
	)
	// The limit's spacing keeps its slots back. A slot given further ahead than
	// that was given by a clock since set back, and is no bar.
	apart := `(l.given + k.spacing > ` + now + ` AND l.given <= ` + now + ` + k.spacing)`
	unowned := `(r.owner = '' OR r.lease_until <= ` + now + `)`
	held := `(SELECT count(*) FROM ` + t + ` h WHERE h.under = l.name AND h.under <> '' AND h.owner <> '' AND h.lease_until > ` + now + `)`
	waits := `r.status = ` + active + ` AND r.under = l.name AND r.under <> '' AND r.saga = v.saga AND r.ready <= ` + now + `
				AND r.saga_version <= v.version AND (r.due IS NULL OR r.due > ` + now + `)`

	return queries{
		version:      `CREATE TABLE IF NOT EXISTS ` + versions + ` (version integer NOT NULL)`,
		versionTable: versions,
		steps: [][]string{{
			`CREATE TABLE IF NOT EXISTS ` + t + ` (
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
)`,
			`CREATE INDEX IF NOT EXISTS "` + name + `_due" ON ` + t + ` (saga, due) WHERE status = ` + active,
		}, {
			`ALTER TABLE ` + t + `
	ADD COLUMN priority smallint NOT NULL DEFAULT 0,
	ADD COLUMN since    timestamptz,
	ADD COLUMN limited  text COLLATE "C" NOT NULL DEFAULT '',
	-- How often the run had been saved or resumed when since and limited were
	-- written: a program that knows of neither leaves them behind.
	ADD COLUMN noted    bigint NOT NULL DEFAULT 0`,
			`ALTER TABLE ` + t + `
	-- The limit the run waits for a slot of, or holds one of while it has an
	-- owner; '' for none.
	ADD COLUMN under text COLLATE "C" GENERATED ALWAYS AS
		(CASE WHEN noted = ` + saves + ` THEN limited ELSE '' END) STORED,
	-- The run's place: its since, or, as a program that writes none left it,
	-- when it became due.
	ADD COLUMN place timestamptz GENERATED ALWAYS AS
		(LEAST(CASE WHEN noted = ` + saves + ` THEN since END, wake,
			CASE WHEN (inbox->-1->>'seq')::bigint > seen THEN updated_at END)) STORED,
	-- When a run that waits for a slot may have one.
	ADD COLUMN ready timestamptz GENERATED ALWAYS AS
		(COALESCE(GREATEST(lease_until, retry_at), '-infinity'::timestamptz)) STORED`,
			// The runs that are due, or will be; those with a signal to see; those
			// that wait for a slot; and those that hold one.
			`DROP INDEX "` + name + `_due"`,
			`CREATE INDEX "` + name + `_due" ON ` + t + ` (saga, priority, place, id, due)
	WHERE status = ` + active + ` AND due IS NOT NULL`,
			`CREATE INDEX "` + name + `$signalled" ON ` + t + ` (saga, priority DESC, place, id)
	WHERE status = ` + active + ` AND due = '-infinity'`,
			`CREATE INDEX "` + name + `$slots" ON ` + t + ` (under, saga, priority DESC, place, id, ready)
	WHERE status = ` + active + ` AND under <> ''`,
			`CREATE INDEX "` + name + `$held" ON ` + t + ` (under, lease_until) WHERE under <> '' AND owner <> ''`,
			// Every limit a run has waited for, and when a slot of it was last
			// given. Claims under a limit take turns on its row.
			`CREATE TABLE ` + limits + ` (
	name  text COLLATE "C" PRIMARY KEY,
	given timestamptz
)`,
			// The sagas that came under a limit, and the least version of their
			// runs since, which a program that knows of no limit does not reach.
			`CREATE TABLE ` + sagas + ` (
	saga    text COLLATE "C" PRIMARY KEY,
	version bigint NOT NULL,
	-- The last version that claimed, and the limits of its states: the same,
	-- at each from the least on.
	met     bigint NOT NULL,
	states  jsonb NOT NULL
)`,
			// Read by the trigger, as whoever begins a run.
			`GRANT SELECT (saga, version) ON ` + sagas + ` TO PUBLIC`,
			// It outlasts a table that is dropped.
			`CREATE OR REPLACE FUNCTION "` + name + `$raise"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	-- Found by the table's schema, whatever the session's search_path.
	EXECUTE format('SELECT GREATEST($1, (SELECT version FROM %I.%I WHERE saga = $2))', TG_TABLE_SCHEMA, '` + name + `$sagas')
		INTO NEW.saga_version USING NEW.saga_version, NEW.saga;
	RETURN NEW;
END
$$`,
			`CREATE TRIGGER "` + name + `$raise" BEFORE INSERT ON ` + t + `
	FOR EACH ROW EXECUTE FUNCTION "` + name + `$raise"()`,
		}},

		// A run that waits for a slot of a limit no claim has met names it.
		create: `WITH named$ AS (
	INSERT INTO ` + limits + ` (name) SELECT $17::text
	WHERE $17::text <> '' AND NOT EXISTS (SELECT 1 FROM ` + limits + ` WHERE name = $17::text)
	ON CONFLICT DO NOTHING
)
INSERT INTO ` + t + ` AS r (saga, id, saga_version, state, data, visit, effect_done, attempts,
	error, cause, status, wake, retry_at, deadline, priority, since, limited, noted, owner, lease_until, epoch,
	seen, inbox, last_seq, revision, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17::text, 1, '', NULL, 0,
	0, '[]', 0, 1, now(), now())
ON CONFLICT (saga, id) DO NOTHING
RETURNING ` + columns,

		get:  `SELECT ` + columns + ` FROM ` + t + ` r WHERE r.saga = $1 AND r.id = $2`,
		list: `SELECT ` + columns + ` FROM ` + t + ` r WHERE r.saga = $1 ORDER BY r.id`,

		// Of each saga and priority, the first runs that are due, and of each
		// limit, as many that wait as it has slots free, or of one the caller
		// does not know, the first; and the first of them all. Runs another
		// statement holds are skipped, not waited on, so up to $6 are looked at,
		// of each saga; if too few of so many could be taken, one more row says
		// that there may be others. A run changed since the statement began is read
		// again, and taken only if still due, or waiting. The runs are locked one
		// by one, in order, until there are enough: each subquery with a LIMIT or
		// a FOR UPDATE is run as it is written, and reads by its index.
		claim: given + `, free$ AS MATERIALIZED (
	SELECT l.name, k.name IS NOT NULL AS known, CASE
		WHEN k.name IS NULL THEN NULL
		WHEN ` + apart + ` THEN 0
		ELSE LEAST(k.slots - ` + held + `, CASE WHEN k.spacing > interval '0' THEN 1 END)
	END AS slots
	FROM ` + limits + ` l LEFT JOIN known$ k ON k.name = l.name
), waiting$ AS MATERIALIZED (
	SELECT c.*, v.version, l.name, l.slots
	FROM free$ l CROSS JOIN versions$ v CROSS JOIN LATERAL (
		SELECT r.saga, r.id, r.priority, r.place FROM ` + t + ` r
		WHERE ` + waits + `
		ORDER BY r.priority DESC, r.place, r.id LIMIT $6::bigint
	) c
	WHERE l.slots IS NULL OR l.slots > 0
), slotted$ AS MATERIALIZED (
	SELECT w.*, l.name, l.known FROM free$ l CROSS JOIN LATERAL (
		SELECT w.saga, w.id, w.priority, w.place, w.version FROM (
			SELECT * FROM waiting$ w WHERE w.name = l.name ORDER BY w.priority DESC, w.place, w.saga, w.id
		) w CROSS JOIN LATERAL (
			SELECT FROM ` + t + ` r
			WHERE r.saga = w.saga AND r.id = w.id AND r.status = ` + active + ` AND r.saga_version <= w.version AND ` + unowned + `
				AND r.under = w.name AND r.ready <= ` + now + `
			FOR UPDATE SKIP LOCKED
		) r
		LIMIT LEAST(l.slots, $5::bigint)
	) w
	WHERE l.slots IS NULL OR l.slots > 0
), found$ AS (
	SELECT c.*, v.version, '' AS limited, FALSE AS slot
	FROM versions$ v CROSS JOIN generate_series(` + lowest + `, ` + highest + `) p CROSS JOIN LATERAL (
		SELECT r.saga, r.id, r.priority, r.place FROM ` + t + ` r
		WHERE r.status = ` + active + ` AND r.saga = v.saga AND r.priority = p AND r.place <= ` + now + ` AND r.due <= ` + now + `
			AND r.saga_version <= v.version AND ` + unowned + `
		ORDER BY r.place, r.id LIMIT $6::bigint
	) c
	UNION ALL -- those signalled by a clock since set back
	SELECT c.*, v.version, '', FALSE
	FROM versions$ v CROSS JOIN LATERAL (
		SELECT r.saga, r.id, r.priority, r.place FROM ` + t + ` r
		WHERE r.status = ` + active + ` AND r.due = '-infinity' AND r.saga = v.saga AND r.place > ` + now + `
			AND r.saga_version <= v.version AND ` + unowned + `
		ORDER BY r.priority DESC, r.place, r.id LIMIT $6::bigint
	) c
	UNION ALL
	SELECT * FROM slotted$
), taken$ AS (
	SELECT r.saga, r.id, f.slot FROM (
		SELECT * FROM found$ ORDER BY priority DESC, place, saga, id LIMIT $6::bigint
	) f CROSS JOIN LATERAL (
		SELECT r.saga, r.id FROM ` + t + ` r
		WHERE r.saga = f.saga AND r.id = f.id AND r.status = ` + active + ` AND r.saga_version <= f.version AND ` + unowned + `
			AND (r.due <= ` + now + ` OR f.limited <> '' AND r.under = f.limited AND r.ready <= ` + now + `)
		FOR UPDATE SKIP LOCKED
	) r
	LIMIT $5
), claimed$ AS (
	UPDATE ` + t + ` r SET owner = $3, lease_until = ` + now + ` + $4::bigint * interval '1 microsecond',
		epoch = r.epoch + 1, revision = r.revision + 1, since = r.place,
		limited = CASE WHEN taken$.slot THEN r.under ELSE '' END, noted = ` + saves + `,
		wake = CASE WHEN taken$.slot OR r.under = '' THEN r.wake ELSE ` + now + ` END
	FROM taken$ WHERE r.saga = taken$.saga AND r.id = taken$.id
	RETURNING r.*
), gave$ AS (
	UPDATE ` + limits + ` l SET given = ` + now + `
	WHERE l.name IN (SELECT limited FROM claimed$ WHERE limited <> '')
)
SELECT ` + columns + `, r.others FROM (
	SELECT r.*, FALSE AS others FROM claimed$ r
	UNION ALL
	SELECT r.*, TRUE FROM ` + t + ` r JOIN (
		SELECT saga, id FROM found$ UNION ALL SELECT saga, id FROM waiting$ LIMIT 1
	) f ON r.saga = f.saga AND r.id = f.id
	WHERE (SELECT count(*) FROM taken$) < $5 AND ((SELECT count(*) FROM found$) >= $6::bigint OR EXISTS (
		SELECT 1 FROM waiting$ w GROUP BY w.name, w.slots
		HAVING count(*) >= $6::bigint AND (SELECT count(*) FROM slotted$ s WHERE s.name = w.name) < LEAST(w.slots, $5::bigint)
	))
) r ORDER BY r.others, r.priority DESC, r.place, r.saga, r.id`,

		silence: `SELECT set_config('idle_in_transaction_session_timeout', $1, TRUE)`,

		// It locks the claim's limits, $2, for the transaction, so that the
		// next statement counts the slots of those before it; and says how many
		// of them, and of the sagas under them, $1, at their versions, are yet to
		// be met.
		lock: `SELECT (SELECT count(*) FROM jsonb_object_keys($2::jsonb)) - (SELECT count(*) FROM (
	SELECT FROM ` + limits + ` l WHERE l.name IN (SELECT jsonb_object_keys($2::jsonb)) ORDER BY l.name FOR UPDATE
) l) + (SELECT count(*) FROM jsonb_each_text($1::jsonb) v WHERE NOT EXISTS (
	SELECT 1 FROM ` + sagas + ` s WHERE s.saga = v.key AND s.met >= v.value::bigint
))`,
		// A Spacing that has gone by since the transaction began, and may have
		// kept a slot from the claim, is over at once.
		again: given + `
SELECT COALESCE(ceil(min(GREATEST(EXTRACT(EPOCH FROM l.given + k.spacing - ` + now + `), 0.000001)) * 1000000), 0)::bigint
FROM ` + limits + ` l JOIN known$ k ON k.name = l.name
WHERE l.given + k.spacing > now() AND l.given <= ` + now + ` + k.spacing AND k.slots > ` + held + ` AND (
	SELECT TRUE FROM versions$ v CROSS JOIN LATERAL (
		SELECT FROM ` + t + ` r
			WHERE ` + waits + `
		ORDER BY r.priority DESC, r.place, r.id LIMIT 1
	) c LIMIT 1
)`,

		// The sagas that the version before has under the same limits need not be
		// taken from it.
		// For the rest of the transaction a lock is waited for no longer than $3.
		keep: `WITH kept$ AS (
	UPDATE ` + sagas + ` s SET met = v.value::bigint FROM jsonb_each_text($1::jsonb) v
	WHERE s.saga = v.key AND s.met = v.value::bigint - 1 AND s.states = $2::jsonb->v.key
	RETURNING 1
)
SELECT count(*), set_config('lock_timeout', $3, TRUE) FROM kept$`,

		// Nothing is begun or changed from here to the end of the transaction:
		// a run begun before is raised here, and one after, by the trigger.
		hold: `LOCK TABLE ` + t + ` IN SHARE ROW EXCLUSIVE MODE`,
		name: `INSERT INTO ` + limits + ` (name) SELECT jsonb_object_keys($1::jsonb) ON CONFLICT DO NOTHING`,
		raise: `WITH met$ AS (
	INSERT INTO ` + sagas + ` AS s (saga, version, met, states)
	SELECT key, value::bigint, value::bigint, $2::jsonb->key FROM jsonb_each_text($1::jsonb)
	ON CONFLICT (saga) DO UPDATE SET version = EXCLUDED.version, met = EXCLUDED.met, states = EXCLUDED.states
	WHERE s.met < EXCLUDED.met
	RETURNING saga, version
)
UPDATE ` + t + ` r SET saga_version = GREATEST(r.saga_version, met$.version),
	limited = CASE WHEN ` + unowned + ` OR r.under <> '' THEN r.under ELSE COALESCE($2::jsonb->r.saga->>r.state, '') END,
	since = r.place, noted = ` + saves + `
FROM met$ WHERE r.saga = met$.saga AND r.status <> ` + done + ` AND (r.saga_version < met$.version OR NOT ` + unowned + `)`,

		// The save, fenced by the epoch, takes the signals it consumed, a
		// JSON array of their Seqs, out of the inbox as the row has it then,
		// those that came since included.
		save: `UPDATE ` + t + ` r SET saga_version = GREATEST(r.saga_version, $3), state = $4, data = $5,
	visit = $6, effect_done = $7, attempts = $8, error = $9, cause = $10, status = $11, wake = $12,
	retry_at = $13, deadline = $14, seen = $15, limited = $20, noted = ` + saves + ` + 1,
	since = CASE WHEN r.last_seq > $15 THEN LEAST($19, now()) ELSE $19 END,
	owner = CASE WHEN $16 = '' THEN '' ELSE r.owner END,
	lease_until = CASE WHEN $16 = '' THEN NULL ELSE r.lease_until END,
	inbox = (SELECT COALESCE(jsonb_agg(e ORDER BY (e->>'seq')::bigint), '[]'::jsonb)
		FROM jsonb_array_elements(r.inbox) e
		WHERE NOT ($18::jsonb @> to_jsonb((e->>'seq')::bigint))),
	revision = r.revision + 1, updated_at = now()
WHERE r.saga = $1 AND r.id = $2 AND r.epoch = $17
RETURNING ` + columns,

		// A slot is renewed between claims under its limit: none counts the
		// leases until this one is written, and the time is read after the last.
		renew: `WITH turn$ AS MATERIALIZED (
	SELECT clock_timestamp() AS read_at FROM (
		SELECT FROM ` + limits + ` WHERE name = (SELECT under FROM ` + t + ` WHERE saga = $1 AND id = $2) FOR UPDATE
	) l
)
UPDATE ` + t + ` SET lease_until = now() + $4::bigint * interval '1 microsecond'
WHERE saga = $1 AND id = $2 AND epoch = $3 AND owner <> ''
	AND (under = '' OR lease_until > COALESCE((SELECT read_at FROM turn$), clock_timestamp()))
RETURNING 1`,

		// A run with no room is neither locked nor written. Why there was
		// none is what the run said as the statement began.
		signal: `WITH run$ AS (
	SELECT status, jsonb_array_length(inbox) AS n FROM ` + t + ` WHERE saga = $1 AND id = $2
), added$ AS (
	UPDATE ` + t + ` SET
		inbox = inbox || jsonb_build_array(jsonb_build_object('seq', GREATEST(last_seq, seen) + 1,
			'event', $3::text, 'payload', translate(encode($4::bytea, 'base64'), E'\n', ''), 'version', $5::bigint)),
		last_seq = GREATEST(last_seq, seen) + 1, saga_version = GREATEST(saga_version, $5::bigint),
		since = LEAST(place, now()), limited = under, noted = revision - epoch - GREATEST(last_seq, seen),
		revision = revision + 1, updated_at = now()
	WHERE saga = $1 AND id = $2 AND status <> ` + done + ` AND jsonb_array_length(inbox) < $6
	RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM added$), EXISTS (SELECT 1 FROM run$), COALESCE((SELECT status FROM run$), 0),
	COALESCE((SELECT n FROM run$), 0)`,
		status: `SELECT status FROM ` + t + ` WHERE saga = $1 AND id = $2`,

		// The run is looked for as the statement begins: none is ever
		// deleted, so one that is not there then was not there before.
		resume: `WITH run$ AS (
	SELECT 1 FROM ` + t + ` WHERE saga = $1 AND id = $2
), up$ AS (
	UPDATE ` + t + ` SET status = ` + active + `, attempts = 0, wake = now(), retry_at = NULL,
		revision = revision + 1, updated_at = now()
	WHERE saga = $1 AND id = $2 AND status = ` + stuck + `
)
SELECT count(*) FROM run$`,
	}
}

// Create adds r, unless its saga has a run with its ID: then it returns
// that run, and false.
func (s *Store) Create(ctx context.Context, r saga.Record) (saga.Record, bool, error) {
	version, err := pgUint(r.SagaVersion)
	if err != nil {
		return saga.Record{}, false, wrap("create", err)
	}
	run, err := scanRun(s.db.QueryRowContext(ctx, s.q.create, r.Saga, r.ID, version, r.State, nullBytes(r.Data),
		int64(r.Visit), r.EffectDone, r.Attempts, text(r.Error), text(r.Cause), int16(r.Status),
		nullTime(r.Wake), nullTime(r.RetryAt), nullTime(r.Deadline), int16(r.Priority), nullTime(r.Since), r.Limit))
	if errors.Is(err, sql.ErrNoRows) {
		// It is there: the insert that made it was done when this one
		// found it, so a statement begun now sees it.
		run, err = scanRun(s.db.QueryRowContext(ctx, s.q.get, r.Saga, r.ID))
		return run, false, wrap("create", err)
	}
	return run, err == nil, wrap("create", err)
}

// Claim gives c.Owner up to c.N runs that are due, or have a slot of their
// limit. With no limits it is one statement; with some, a transaction in
// which the claims under a limit take turns. An engine counts its lease from
// the call, so Claim waits for others no longer than half of one: a run
// claimed later would be given up as it was begun.
func (s *Store) Claim(ctx context.Context, c saga.ClaimSpec) (saga.Claimed, error) {
	if c.N <= 0 || len(c.Sagas) == 0 {
		return saga.Claimed{}, nil
	}
	got, err := s.claim(ctx, c)
	return got, wrap("claim", err)
}

func (s *Store) claim(ctx context.Context, c saga.ClaimSpec) (saga.Claimed, error) {
	// limit is a saga.Limit as the queries read it.
	type limit struct {
		Slots   int   `json:"slots"`
		Spacing int64 `json:"spacing"` // microseconds
	}
	versions, under, limits := map[string]int64{}, map[string]int64{}, map[string]limit{}
	for name, v := range c.Sagas {
		version, err := pgUint(v)
		if err != nil {
			return saga.Claimed{}, err
		}
		versions[name] = version
	}
	for name := range c.Limited {
		under[name] = versions[name]
	}
	spaced := false
	for _, l := range c.Limits {
		limits[l.Name] = limit{l.Slots, l.Spacing.Microseconds()}
		spaced = spaced || l.Spacing > 0
	}
	var args [4]string // as JSON
	for i, v := range []any{versions, limits, under, c.Limited} {
		b, err := json.Marshal(v)
		if err != nil { // a name that is not UTF-8
			return saga.Claimed{}, err
		}
		args[i] = string(b)
	}
	wait, cancel := context.WithTimeout(ctx, c.Lease/2)
	defer cancel()
	claim := func(query func(context.Context, string, ...any) (*sql.Rows, error)) (saga.Claimed, error) {
		// Other claims may hold all the runs that one looks at.
		for look := 4 * int64(c.N); ; look *= 4 {
			others := false
			rows, err := query(wait, s.q.claim, args[0], args[1], c.Owner, c.Lease.Microseconds(), c.N, look)
			runs, err := scanRuns(rows, err, &others)
			switch {
			case err != nil:
				return saga.Claimed{}, err
			case !others:
				return saga.Claimed{Runs: runs}, nil
			case len(runs) > 1:
				return saga.Claimed{Runs: runs[:len(runs)-1], Again: time.Microsecond}, nil
			}
		}
	}
	if len(limits) == 0 {
		return claim(s.db.QueryContext)
	}
	for {
		var got saga.Claimed
		var unmet int
		err := s.transact(ctx, wait, c.Lease, func(tx *sql.Tx) (err error) {
			if err = tx.QueryRowContext(wait, s.q.lock, args[2], args[1]).Scan(&unmet); err != nil || unmet > 0 {
				return err
			}
			if got, err = claim(tx.QueryContext); err != nil || !spaced || got.Again > 0 {
				return err
			}
			var again int64
			err = tx.QueryRowContext(wait, s.q.again, args[0], args[1]).Scan(&again)
			got.Again = time.Duration(again) * time.Microsecond
			return err
		})
		if err != nil {
			return saga.Claimed{}, err
		}
		if unmet == 0 {
			return got, nil
		}
		if err := s.meet(ctx, wait, c.Lease, args[2], args[1], args[3]); err != nil {
			return saga.Claimed{}, err
		}
	}
}

// meet keeps the limits' names, and takes the sagas under them, in states,
// from the programs of lower versions. Every writer of the table waits behind
// it while it waits for its lock, so it does that for an eighth of lease, or
// maxPatience; with the lock, it takes as long as it takes: the next claim has
// no need to.
// If there are sagas that it need not take, it does no more than note them.
func (s *Store) meet(ctx, wait context.Context, lease time.Duration, under, limits, states string) error {
	return s.transact(ctx, wait, lease, func(tx *sql.Tx) error {
		var kept int
		var timeout string // as it was set
		patience := max(min(lease/8, maxPatience).Milliseconds(), 1)
		if err := tx.QueryRowContext(wait, s.q.keep, under, states, strconv.FormatInt(patience, 10)).Scan(&kept, &timeout); err != nil || kept > 0 {
			return err
		}
		if _, err := tx.ExecContext(wait, s.q.hold); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.q.name, limits); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, s.q.raise, under, states)
		return err
	})
}

// maxSilence is the longest the server keeps the locks of a program that has
// vanished between two statements of a claim.
const maxSilence = 5 * time.Second

// maxPatience is the longest that meet waits for a lock: longer than the
// server's deadlock_timeout, 1s by default, after which an autovacuum gives way.
const maxPatience = 1500 * time.Millisecond

// transact runs f in a transaction of ctx, begun before wait ends; each of
// its statements sees what was committed before it. The server ends it, and
// frees its locks, if its next statement does not come for half of lease, or
// maxSilence.
func (s *Store) transact(ctx, wait context.Context, lease time.Duration, f func(*sql.Tx) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	late := context.AfterFunc(wait, cancel)
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	late()
	if err != nil {
		return cmp.Or(wait.Err(), err)
	}
	silence := max(min(lease/2, maxSilence).Milliseconds(), 1) // 0 would be for ever
	if _, err = tx.ExecContext(wait, s.q.silence, strconv.FormatInt(silence, 10)); err == nil {
		err = f(tx)
	}
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// Save writes the state of a run its caller owns.
func (s *Store) Save(ctx context.Context, r saga.Record) (saga.Record, error) {
	version, err := pgUint(r.SagaVersion)
	if err != nil {
		return saga.Record{}, wrap("save", err)
	}
	consumed, _ := json.Marshal(r.Consumed) // a slice of integers always encodes
	run, err := scanRun(s.db.QueryRowContext(ctx, s.q.save, r.Saga, r.ID, version, r.State, nullBytes(r.Data),
		int64(r.Visit), r.EffectDone, r.Attempts, text(r.Error), text(r.Cause), int16(r.Status),
		nullTime(r.Wake), nullTime(r.RetryAt), nullTime(r.Deadline), int64(r.Seen), r.Owner, int64(r.Epoch),
		string(consumed), nullTime(r.Since), r.Limit))
	if errors.Is(err, sql.ErrNoRows) { // the epoch was not the run's
		return saga.Record{}, saga.ErrLost
	}
	return run, wrap("save", err)
}

// Renew extends the lease of a run to ttl from now.
func (s *Store) Renew(ctx context.Context, sagaName, id string, epoch uint64, ttl time.Duration) error {
	var one int
	err := s.db.QueryRowContext(ctx, s.q.renew, sagaName, id, int64(epoch), ttl.Microseconds()).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return saga.ErrLost
	}
	return wrap("renew", err)
}

// Signal adds sig to a run's inbox, with the next Seq.
func (s *Store) Signal(ctx context.Context, sagaName, id string, sig saga.Signal) error {
	version, err := pgUint(sig.Version)
	if err != nil {
		return wrap("signal", err)
	}
	var (
		added, found bool
		status       saga.Status
		n            int
	)
	err = s.db.QueryRowContext(ctx, s.q.signal, sagaName, id, sig.Event, nullBytes(sig.Payload), version,
		saga.MaxInbox).Scan(&added, &found, &status, &n)
	switch {
	case err != nil:
		return wrap("signal", err)
	case added:
		return nil
	case !found:
		return saga.ErrNoRun
	case status == saga.Done:
		return saga.ErrEnded
	case n >= saga.MaxInbox:
		return saga.ErrInboxFull
	}
	// It had room as the statement began, and none once the signal had its
	// row: the run ended or filled meanwhile, and says which now.
	err = s.db.QueryRowContext(ctx, s.q.status, sagaName, id).Scan(&status)
	if err == nil && status == saga.Done {
		return saga.ErrEnded
	}
	return cmp.Or(wrap("signal", err), saga.ErrInboxFull)
}

// Resume makes a Stuck run Active, due at once.
func (s *Store) Resume(ctx context.Context, sagaName, id string) error {
	var found int
	if err := s.db.QueryRowContext(ctx, s.q.resume, sagaName, id).Scan(&found); err != nil {
		return wrap("resume", err)
	}
	if found == 0 {
		return saga.ErrNoRun
	}
	return nil
}

// Get returns a run, and whether there is one.
func (s *Store) Get(ctx context.Context, sagaName, id string) (saga.Record, bool, error) {
	run, err := scanRun(s.db.QueryRowContext(ctx, s.q.get, sagaName, id))
	if errors.Is(err, sql.ErrNoRows) {
		return saga.Record{}, false, nil
	}
	return run, err == nil, wrap("get", err)
}

// List returns the runs of a saga, by ID.
func (s *Store) List(ctx context.Context, sagaName string) ([]saga.Record, error) {
	runs, err := scanRuns(s.db.QueryContext(ctx, s.q.list, sagaName))
	return runs, wrap("list", err)
}

// signal is a signal as the inbox column keeps it.
type signal struct {
	Seq     uint64 `json:"seq"`
	Event   string `json:"event"`
	Payload []byte `json:"payload"` // base64, null for none
	Version uint64 `json:"version"`
}

// scanRun reads a run, as columns lists it, and what its row has after them.
func scanRun(row interface{ Scan(...any) error }, after ...any) (saga.Record, error) {
	var (
		r                                  saga.Record
		version, visit, epoch, seen, rev   int64
		status                             int16
		priority                           int16
		place                              sql.NullTime
		wake, retryAt, deadline, leaseEnds sql.NullTime
		inbox                              []byte
	)
	if err := row.Scan(append([]any{&r.Saga, &r.ID, &version, &r.State, &r.Data, &visit, &r.EffectDone, &r.Attempts,
		&r.Error, &r.Cause, &status, &priority, &place, &r.Limit, &wake, &retryAt, &deadline, &r.Owner,
		&leaseEnds, &epoch, &seen, &rev, &r.CreatedAt, &r.UpdatedAt, &inbox}, after...)...); err != nil {
		return saga.Record{}, err
	}
	var signals []signal
	if err := json.Unmarshal(inbox, &signals); err != nil {
		return saga.Record{}, err
	}
	for _, sig := range signals {
		r.Inbox = append(r.Inbox, saga.Signal{Seq: sig.Seq, Event: sig.Event, Payload: nullBytes(sig.Payload), Version: sig.Version})
	}
	r.SagaVersion, r.Visit, r.Epoch, r.Seen, r.Revision = uint64(version), uint64(visit), uint64(epoch), uint64(seen), uint64(rev)
	r.Status, r.Priority, r.Since = saga.Status(status), saga.Priority(priority), place.Time
	r.Data = nullBytes(r.Data)
	r.Wake, r.RetryAt, r.Deadline, r.LeaseUntil = wake.Time, retryAt.Time, deadline.Time, leaseEnds.Time
	return r, nil
}

// scanRuns reads the runs rows has, as scanRun does each, and closes it.
func scanRuns(rows *sql.Rows, err error, after ...any) ([]saga.Record, error) {
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []saga.Record
	for rows.Next() {
		r, err := scanRun(rows, after...)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// nullBytes is b, or nil for none: a driver may send an empty slice, or
// read one, where another has NULL.
func nullBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}

// nullTime is t, or NULL for the zero time, which a Record uses for never.
func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// text is s as PostgreSQL text keeps it, with no NUL and valid UTF-8: an
// effect's error is anything its code wrote, and a save that is refused for
// it is refused every time.
func text(s string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "�")
}

// pgUint is v as a bigint, which holds versions up to math.MaxInt64.
func pgUint(v uint64) (int64, error) {
	if v > math.MaxInt64 {
		return 0, fmt.Errorf("version %d is past what a bigint holds", v)
	}
	return int64(v), nil
}

// wrap says which of the store's operations err comes from.
func wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("saga/postgres: %s: %w", op, err)
}
