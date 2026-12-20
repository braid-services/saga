// Package sqlite keeps the runs of braid.services/saga in SQLite: Store is a
// saga.Store, in one table, a row per run, its inbox on the row.
//
//	db, err := sql.Open("sqlite", "file:app.db?_pragma=journal_mode(WAL)") // any driver for SQLite
//	store, err := sqlite.NewStore(db, "braid_sagas")
//	err = store.Migrate(ctx) // or apply store.Schema() with your migrations
//	eng, err := saga.Start(node, saga.Config{Store: store}, orders)
//
// It takes a *sql.DB the application opens, with the driver it chooses, on a
// file the application may keep its own tables in. Programs on one machine
// that share the file share the runs.
//
// SQLite has one writer at a time. Every change to a run is a transaction
// that holds the write lock from its start (BEGIN IMMEDIATE), and one that
// finds the lock held waits for it until its ctx ends, whatever busy_timeout
// the connection has; a Claim, for half a lease at most. So a call made inside a transaction of the
// application's own waits for that transaction, which waits for the call.
//
// Leases and due times are read on the clock of the program that asks,
// time.Now, which the programs of one machine share. A lease is counted from
// the call that asks for it, not from when it got the lock.
package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"braid.services/saga"
)

// Store is a saga.Store in SQLite. Engines that share it, and programs on
// one machine that share its file, share the runs.
type Store struct {
	db *sql.DB
	q  queries
	// turn is held by the one write of this Store under way: its writes wait
	// for each other here, with no connection, and not by asking SQLite.
	turn chan struct{}
}

var _ saga.Store = (*Store)(nil)

// table is what a table name may be.
var table = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// NewStore returns the store kept in the table name of db. It does not
// touch the database: Migrate, or the application's own migrations applying
// Schema, creates the table.
func NewStore(db *sql.DB, name string) (*Store, error) {
	if !table.MatchString(name) {
		return nil, fmt.Errorf("saga/sqlite: %q is not a table name: lower case letters, digits and _", name)
	}
	return &Store{db: db, q: newQueries(name), turn: make(chan struct{}, 1)}, nil
}

// Schema is the SQL that makes the store's tables as this version of the
// package wants them, each statement ending in a semicolon: for an
// application that applies it with its own migrations.
func (s *Store) Schema() string {
	return strings.Join(slices.Concat([]string{s.q.version}, slices.Concat(s.q.steps...), []string{s.q.setVersion}), ";\n") + ";\n"
}

// Migrate brings the store's tables to what this version of the package
// wants: it makes them, or takes them on from where an earlier version
// left them, by the version kept beside them. Programs that start at once
// may each call it: they take turns.
func (s *Store) Migrate(ctx context.Context) error {
	return s.write(ctx, "migrate", func(conn *sql.Conn) error {
		var made bool
		if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?1`,
			s.q.versionTable).Scan(&made); err != nil {
			return err
		}
		todo := []string{s.q.version}
		var at int
		if made {
			if err := conn.QueryRowContext(ctx, s.q.getVersion).Scan(&at); err != nil {
				return err
			}
			todo = []string{s.q.dropVersion}
		}
		// Tables as current as this version wants, or a later version's, are
		// left as they are.
		if at >= len(s.q.steps) {
			return nil
		}
		for _, stmt := range slices.Concat(todo, slices.Concat(s.q.steps[at:]...), []string{s.q.setVersion}) {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		return nil
	})
}

// columns of a run, in the order scanRun reads them.
const columns = `saga, id, saga_version, state, data, visit, effect_done, attempts,
	error, cause, status, priority, place, under, wake, retry_at, deadline, owner,
	lease_until, epoch, seen, revision, created_at, updated_at, inbox`

// queries are a store's. The names a query gives end in $, which no table's
// may have, so that none hides the store's table.
type queries struct {
	// version makes the table that keeps how many steps were taken; steps
	// are the migrations, in order, each its statements.
	versionTable, version, getVersion, dropVersion, setVersion    string
	steps                                                         [][]string
	create, get, list, claim, save, renew, signal, status, resume string
	// unmet says whether name, keep, raise and meet have anything to do: to take
	// sagas under limits from older programs.
	unmet, name, keep, raise, meet string
	// gave notes a slot given, and again is the claim's Again.
	gave, again string
}

// never is a time after any other, where min takes no NULL.
const never = "9223372036854775807"

// saves is how often a run was saved or resumed, its creation included: a
// claim adds one to its epoch too, and a signal to its last_seq.
const saves = `revision - epoch - last_seq`

// newQueries are the queries on the table name. A time is its microseconds
// since 1970, NULL for never.
func newQueries(name string) queries {
	t, versions, limits, sagas := `"`+name+`"`, `"`+name+`_schema"`, `"`+name+`$limits"`, `"`+name+`$sagas"`
	var priorities []string
	for p := saga.Lowest; p <= saga.Highest; p++ {
		priorities = append(priorities, "("+strconv.Itoa(int(p))+")")
	}
	active, done, stuck := strconv.Itoa(int(saga.Active)), strconv.Itoa(int(saga.Done)), strconv.Itoa(int(saga.Stuck))
	steps := [][]string{{
		`CREATE TABLE ` + t + ` (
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
) STRICT`,
		`CREATE INDEX "` + name + `_due" ON ` + t + ` (saga, due) WHERE status = ` + active,
	}, {
		`ALTER TABLE ` + t + ` ADD COLUMN priority INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE ` + t + ` ADD COLUMN since INTEGER`,
		`ALTER TABLE ` + t + ` ADD COLUMN limited TEXT NOT NULL DEFAULT ''`,
		// How often the run had been saved or resumed when since and limited
		// were written: a program that knows of neither leaves them behind.
		`ALTER TABLE ` + t + ` ADD COLUMN noted INTEGER NOT NULL DEFAULT 0`,
		// The limit the run waits for a slot of, or holds one of while it has
		// an owner; '' for none.
		`ALTER TABLE ` + t + ` ADD COLUMN under TEXT GENERATED ALWAYS AS
	(CASE WHEN noted = ` + saves + ` THEN limited ELSE '' END) VIRTUAL`,
		// The run's place: its since, or, as a program that writes none left
		// it, when it became due.
		`ALTER TABLE ` + t + ` ADD COLUMN place INTEGER GENERATED ALWAYS AS
	(nullif(min(ifnull(CASE WHEN noted = ` + saves + ` THEN since END, ` + never + `), ifnull(wake, ` + never + `),
		CASE WHEN json_extract(inbox, '$[#-1].seq') > seen THEN updated_at ELSE ` + never + ` END), ` + never + `)) VIRTUAL`,
		// When a run that waits for a slot may have one.
		`ALTER TABLE ` + t + ` ADD COLUMN ready INTEGER GENERATED ALWAYS AS
	(max(ifnull(lease_until, 0), ifnull(retry_at, 0))) VIRTUAL`,
		// The runs that are due, or will be; those with a signal to see; those
		// that wait for a slot; and those that hold one.
		`DROP INDEX "` + name + `_due"`,
		`CREATE INDEX "` + name + `_due" ON ` + t + ` (saga, priority, place, id, due)
	WHERE status = ` + active + ` AND due IS NOT NULL`,
		`CREATE INDEX "` + name + `$signalled" ON ` + t + ` (saga, priority DESC, place, id)
	WHERE status = ` + active + ` AND due = 0`,
		`CREATE INDEX "` + name + `$slots" ON ` + t + ` (under, saga, priority DESC, place, id, ready)
	WHERE status = ` + active + ` AND under <> ''`,
		`CREATE INDEX "` + name + `$held" ON ` + t + ` (under, lease_until) WHERE under <> '' AND owner <> ''`,
		// Every limit a run has waited for, and when a slot of it was last given.
		`CREATE TABLE ` + limits + ` (name TEXT PRIMARY KEY NOT NULL, given INTEGER) STRICT`,
		// The sagas that came under a limit, and the least version of their runs
		// since, which a program that knows of no limit does not reach.
		`CREATE TABLE ` + sagas + ` (
	saga    TEXT PRIMARY KEY NOT NULL,
	version INTEGER NOT NULL,
	-- The last version that claimed, and the limits of its states, as JSON:
	-- the same, at each from the least on.
	met     INTEGER NOT NULL,
	states  TEXT NOT NULL
) STRICT`,
		`CREATE TRIGGER "` + name + `$raise" AFTER INSERT ON ` + t + `
	WHEN NEW.saga_version < (SELECT version FROM ` + sagas + ` WHERE saga = NEW.saga)
BEGIN
	UPDATE ` + t + ` SET saga_version = (SELECT version FROM ` + sagas + ` WHERE saga = NEW.saga) WHERE rowid = NEW.rowid;
END`,
	}}

	// What the claims have in common. ?1 is a JSON object of the sagas'
	// versions, ?2 one of the limits, each {slots, spacing}, and ?3 the time.
	const given = `WITH versions$ AS (
	SELECT key AS saga, value AS version FROM json_each(?1)
), known$ AS (
	SELECT key AS name, value->>'slots' AS slots, value->>'spacing' AS spacing FROM json_each(?2)
)`
	// The limit's spacing keeps its slots back. A slot given further ahead than
	// that was given by a clock since set back, and is no bar.
	const apart = `(l.given + k.spacing > ?3 AND l.given <= ?3 + k.spacing)`
	held := `(SELECT count(*) FROM ` + t + ` h WHERE h.under = l.name AND h.under <> '' AND h.owner <> '' AND h.lease_until > ?3)`
	waits := `r.status = ` + active + ` AND r.under = l.name AND r.under <> '' AND r.saga = v.saga AND r.ready <= ?3
			AND r.saga_version <= v.version AND (r.due IS NULL OR r.due > ?3)`

	return queries{
		versionTable: name + "_schema",
		version:      `CREATE TABLE ` + versions + ` (version INTEGER NOT NULL) STRICT`,
		getVersion:   `SELECT COALESCE(max(version), 0) FROM ` + versions,
		dropVersion:  `DELETE FROM ` + versions,
		setVersion:   `INSERT INTO ` + versions + ` VALUES (` + strconv.Itoa(len(steps)) + `)`,
		steps:        steps,

		create: `INSERT INTO ` + t + ` (saga, id, saga_version, state, data, visit, effect_done, attempts,
	error, cause, status, wake, retry_at, deadline, owner, lease_until, epoch, seen, inbox, last_seq,
	revision, created_at, updated_at, priority, since, limited, noted)
VALUES (?1, ?2, max(?3, ifnull((SELECT version FROM ` + sagas + ` WHERE saga = ?1), 0)), ?4, ?5, ?6, ?7, ?8,
	?9, ?10, ?11, ?12, ?13, ?14, '', NULL, 0, 0, '[]', 0, 1, ?15, ?15, ?16, ?17, ?18, 1)
ON CONFLICT (saga, id) DO NOTHING
RETURNING ` + columns,

		get:  `SELECT ` + columns + ` FROM ` + t + ` WHERE saga = ?1 AND id = ?2`,
		list: `SELECT ` + columns + ` FROM ` + t + ` WHERE saga = ?1 ORDER BY id`,

		// Of each saga and priority, the first runs that are due, and of each
		// limit, as many that wait as it has slots free, or of one the caller
		// does not know, the first; and the first of them all. A CROSS JOIN is
		// made in the order written, and each subquery with a LIMIT reads what
		// it returns from its index.
		claim: given + `, free$ AS MATERIALIZED (
	SELECT l.name, CASE
		WHEN k.name IS NULL THEN NULL
		WHEN ` + apart + ` THEN 0
		ELSE min(k.slots - ` + held + `, CASE WHEN k.spacing > 0 THEN 1 ELSE k.slots END)
	END AS slots
	FROM ` + limits + ` l LEFT JOIN known$ k ON k.name = l.name
), priorities$ (priority) AS (
	VALUES ` + strings.Join(priorities, ", ") + `
), found$ AS (
	SELECT r.rowid AS run, r.priority, r.place, r.saga, r.id
	FROM versions$ v CROSS JOIN priorities$ p CROSS JOIN ` + t + ` r ON r.rowid IN (
		SELECT r.rowid FROM ` + t + ` r
		WHERE r.status = ` + active + ` AND r.due IS NOT NULL AND r.saga = v.saga AND r.priority = p.priority
			AND r.place <= ?3 AND r.due <= ?3 AND r.saga_version <= v.version AND (r.owner = '' OR r.lease_until <= ?3)
		ORDER BY r.place, r.id LIMIT ?6
	)
	UNION ALL -- those signalled by a clock since set back
	SELECT r.rowid, r.priority, r.place, r.saga, r.id
	FROM versions$ v CROSS JOIN ` + t + ` r ON r.rowid IN (
		SELECT r.rowid FROM ` + t + ` r
		WHERE r.status = ` + active + ` AND r.due = 0 AND r.saga = v.saga AND r.place > ?3
			AND r.saga_version <= v.version AND (r.owner = '' OR r.lease_until <= ?3)
		ORDER BY r.priority DESC, r.place, r.id LIMIT ?6
	)
	UNION ALL
	SELECT run, priority, place, saga, id FROM (
		SELECT r.rowid AS run, r.priority, r.place, r.saga, r.id, l.slots,
			row_number() OVER (PARTITION BY l.name ORDER BY r.priority DESC, r.place, r.saga, r.id) AS nth
		FROM free$ l CROSS JOIN versions$ v CROSS JOIN ` + t + ` r ON r.rowid IN (
			SELECT r.rowid FROM ` + t + ` r
			WHERE ` + waits + `
			ORDER BY r.priority DESC, r.place, r.id LIMIT ?6
		)
		WHERE l.slots IS NULL OR l.slots > 0
	) WHERE slots IS NULL OR nth <= slots
)
UPDATE ` + t + ` SET owner = ?4, lease_until = ?5, epoch = epoch + 1, revision = revision + 1, since = place, noted = ` + saves + `,
	limited = CASE WHEN due <= ?3 OR under NOT IN (SELECT name FROM known$) THEN '' ELSE under END,
	wake = CASE WHEN under <> '' AND (due <= ?3 OR under NOT IN (SELECT name FROM known$)) THEN ?3 ELSE wake END
WHERE rowid IN (SELECT run FROM found$ ORDER BY priority DESC, place, saga, id LIMIT ?6)
RETURNING ` + columns,
		gave: `UPDATE ` + limits + ` SET given = ?2 WHERE name = ?1`,
		again: given + `
SELECT ifnull(min(l.given + k.spacing - ?3), 0) FROM ` + limits + ` l JOIN known$ k ON k.name = l.name
WHERE ` + apart + ` AND k.slots > ` + held + ` AND EXISTS (
	SELECT 1 FROM versions$ v CROSS JOIN ` + t + ` r
	WHERE ` + waits + `
)`,

		// How many of the claim's limits, ?2, and of the sagas under them, ?1,
		// at their versions, are yet to be met.
		unmet: `SELECT (SELECT count(*) FROM json_each(?2) k WHERE k.key NOT IN (SELECT name FROM ` + limits + `))
	+ (SELECT count(*) FROM json_each(?1) v WHERE v.value > ifnull((SELECT met FROM ` + sagas + ` WHERE saga = v.key), -1))`,
		name: `INSERT INTO ` + limits + ` (name) SELECT value FROM json_each(?1) WHERE TRUE ON CONFLICT DO NOTHING`,
		// The sagas that the version before has under the same limits need not be
		// taken from it.
		keep: `UPDATE ` + sagas + ` SET met = v.value FROM json_each(?1) v JOIN json_each(?2) u ON u.key = v.key
WHERE saga = v.key AND met = v.value - 1 AND states = u.value`,
		// The runs of a saga met at a version, ?1, whose effects are under
		// limits, ?2, by state. An owner that has one now has a lower version.
		raise: `UPDATE ` + t + ` SET saga_version = max(saga_version, v.value),
	limited = CASE WHEN owner = '' OR lease_until <= ?3 OR under <> '' THEN under ELSE ifnull(
		(SELECT s.value FROM json_each(?2) u, json_each(u.value) s WHERE u.key = saga AND s.key = state), '') END,
	since = place, noted = ` + saves + `
FROM json_each(?1) v
WHERE saga = v.key AND status <> ` + done + ` AND v.value > ifnull((SELECT met FROM ` + sagas + ` s WHERE s.saga = v.key), -1)`,
		meet: `INSERT INTO ` + sagas + ` (saga, version, met, states)
SELECT v.key, v.value, v.value, u.value FROM json_each(?1) v JOIN json_each(?2) u ON u.key = v.key WHERE TRUE
ON CONFLICT (saga) DO UPDATE SET version = excluded.version, met = excluded.met, states = excluded.states
WHERE met < excluded.met`,

		// The save, fenced by the epoch, takes the signals it consumed, a
		// JSON array of their Seqs, out of the inbox as the row has it then,
		// those that came since included.
		save: `UPDATE ` + t + ` SET saga_version = max(saga_version, ?3), state = ?4, data = ?5,
	visit = ?6, effect_done = ?7, attempts = ?8, error = ?9, cause = ?10, status = ?11, wake = ?12,
	retry_at = ?13, deadline = ?14, seen = ?15, limited = ?21, noted = ` + saves + ` + 1,
	since = CASE WHEN last_seq > ?15 THEN min(ifnull(?20, ?19), ?19) ELSE ?20 END,
	owner = CASE WHEN ?16 = '' THEN '' ELSE owner END,
	lease_until = CASE WHEN ?16 = '' THEN NULL ELSE lease_until END,
	inbox = (SELECT json_group_array(json(value)) FROM (
		SELECT e.value FROM json_each(inbox) e
		WHERE e.value->>'seq' NOT IN (SELECT value FROM json_each(?18)) ORDER BY e.key)),
	revision = revision + 1, updated_at = ?19
WHERE saga = ?1 AND id = ?2 AND epoch = ?17
RETURNING ` + columns,

		renew: `UPDATE ` + t + ` SET lease_until = ?4 WHERE saga = ?1 AND id = ?2 AND epoch = ?3 AND owner <> ''
	AND (under = '' OR lease_until > ?5)`,

		// ?3 is the signal as the inbox keeps it, but for its Seq.
		signal: `UPDATE ` + t + ` SET
	inbox = json_insert(inbox, '$[#]', json_set(?3, '$.seq', max(last_seq, seen) + 1)),
	last_seq = max(last_seq, seen) + 1, saga_version = max(saga_version, ?4),
	since = min(ifnull(place, ?5), ?5), limited = under, noted = revision - epoch - max(last_seq, seen),
	revision = revision + 1, updated_at = ?5
WHERE saga = ?1 AND id = ?2 AND status <> ` + done + ` AND json_array_length(inbox) < ?6`,
		status: `SELECT status FROM ` + t + ` WHERE saga = ?1 AND id = ?2`,

		resume: `UPDATE ` + t + ` SET status = ` + active + `, attempts = 0, wake = ?3, retry_at = NULL,
	revision = revision + 1, updated_at = ?3
WHERE saga = ?1 AND id = ?2 AND status = ` + stuck,
	}
}

// Create adds r, unless its saga has a run with its ID: then it returns
// that run, and false.
func (s *Store) Create(ctx context.Context, r saga.Record) (saga.Record, bool, error) {
	var (
		run     saga.Record
		created bool
	)
	err := s.write(ctx, "create", func(conn *sql.Conn) error {
		version, err := integer(r.SagaVersion)
		if err != nil {
			return err
		}
		run, err = scanRun(conn.QueryRowContext(ctx, s.q.create, r.Saga, r.ID, version, r.State, nullBytes(r.Data),
			int64(r.Visit), r.EffectDone, r.Attempts, r.Error, r.Cause, int64(r.Status),
			micros(r.Wake), micros(r.RetryAt), micros(r.Deadline), micros(time.Now()), int64(r.Priority), micros(r.Since), r.Limit))
		if created = err == nil; created && r.Limit != "" { // the run may be the first to wait for it
			err = s.name(ctx, conn, r.Limit)
		}
		if errors.Is(err, sql.ErrNoRows) { // it is there
			run, err = scanRun(conn.QueryRowContext(ctx, s.q.get, r.Saga, r.ID))
		}
		return err
	})
	if err != nil {
		return saga.Record{}, false, err
	}
	return run, created, nil
}

// Claim gives c.Owner up to c.N runs that are due, or have a slot of their
// limit. A lease is counted from the call, as its engine counts it, so Claim
// waits for the write lock no longer than half of one: a run claimed later
// would be given up as it was begun.
func (s *Store) Claim(ctx context.Context, c saga.ClaimSpec) (saga.Claimed, error) {
	if c.N <= 0 || len(c.Sagas) == 0 {
		return saga.Claimed{}, nil
	}
	var got saga.Claimed
	until := time.Now().Add(c.Lease)
	wait, cancel := context.WithTimeout(ctx, c.Lease/2)
	defer cancel()
	err := s.writeWithin(ctx, wait, "claim", func(conn *sql.Conn) (err error) {
		got, err = s.claim(ctx, conn, c, until)
		return err
	})
	if err != nil {
		return saga.Claimed{}, err
	}
	// RETURNING has an order of its own.
	slices.SortFunc(got.Runs, func(a, b saga.Record) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), a.Since.Compare(b.Since), cmp.Compare(a.Saga, b.Saga), cmp.Compare(a.ID, b.ID))
	})
	return got, nil
}

func (s *Store) claim(ctx context.Context, conn *sql.Conn, c saga.ClaimSpec, until time.Time) (saga.Claimed, error) {
	// limit is a saga.Limit as the queries read it.
	type limit struct {
		Slots   int   `json:"slots"`
		Spacing int64 `json:"spacing"` // microseconds
	}
	versions, under, limits := map[string]int64{}, map[string]int64{}, map[string]limit{}
	for name, v := range c.Sagas {
		version, err := integer(v)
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
		// In one order, as what it makes is compared as text.
		b, err := json.Marshal(v, json.Deterministic(true))
		if err != nil { // a name that is not UTF-8
			return saga.Claimed{}, err
		}
		args[i] = string(b)
	}
	now := micros(time.Now())
	if len(limits) > 0 {
		var unmet int
		err := conn.QueryRowContext(ctx, s.q.unmet, args[2], args[1]).Scan(&unmet)
		if err == nil && unmet > 0 {
			err = s.meet(ctx, conn, slices.Collect(maps.Keys(limits)), args[2], args[3], now)
		}
		if err != nil {
			return saga.Claimed{}, err
		}
		// What that took is gone from the lease, and may be most of it.
		if time.Until(until) < c.Lease/2 {
			return saga.Claimed{Again: time.Microsecond}, nil
		}
		now = micros(time.Now())
	}
	runs, err := scanRuns(conn.QueryContext(ctx, s.q.claim, args[0], args[1], now, c.Owner, micros(until), c.N))
	if err != nil {
		return saga.Claimed{}, err
	}
	for _, r := range runs {
		if r.Limit != "" {
			if _, err := conn.ExecContext(ctx, s.q.gave, r.Limit, now); err != nil {
				return saga.Claimed{}, err
			}
		}
	}
	var again int64
	if spaced {
		err = conn.QueryRowContext(ctx, s.q.again, args[0], args[1], now).Scan(&again)
	}
	return saga.Claimed{Runs: runs, Again: time.Duration(again) * time.Microsecond}, err
}

// meet keeps the limits' names, and takes the sagas under them, in states,
// from the programs of lower versions.
func (s *Store) meet(ctx context.Context, conn *sql.Conn, limits []string, under, states string, now any) error {
	if err := s.name(ctx, conn, limits...); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, s.q.keep, under, states); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, s.q.raise, under, states, now); err != nil {
		return err
	}
	_, err := conn.ExecContext(ctx, s.q.meet, under, states)
	return err
}

// name keeps the names of limits.
func (s *Store) name(ctx context.Context, conn *sql.Conn, names ...string) error {
	arg, err := json.Marshal(names)
	if err == nil {
		_, err = conn.ExecContext(ctx, s.q.name, string(arg))
	}
	return err
}

// Save writes the state of a run its caller owns.
func (s *Store) Save(ctx context.Context, r saga.Record) (saga.Record, error) {
	var run saga.Record
	err := s.write(ctx, "save", func(conn *sql.Conn) error {
		version, err := integer(r.SagaVersion)
		if err != nil {
			return err
		}
		consumed, _ := json.Marshal(r.Consumed) // a slice of integers always encodes
		run, err = scanRun(conn.QueryRowContext(ctx, s.q.save, r.Saga, r.ID, version, r.State, nullBytes(r.Data),
			int64(r.Visit), r.EffectDone, r.Attempts, r.Error, r.Cause, int64(r.Status),
			micros(r.Wake), micros(r.RetryAt), micros(r.Deadline), int64(r.Seen), r.Owner, int64(r.Epoch),
			string(consumed), micros(time.Now()), micros(r.Since), r.Limit))
		if errors.Is(err, sql.ErrNoRows) { // the epoch was not the run's
			return saga.ErrLost
		}
		return err
	})
	if err != nil {
		return saga.Record{}, err
	}
	return run, nil
}

// Renew extends the lease of a run to ttl from the call.
func (s *Store) Renew(ctx context.Context, sagaName, id string, epoch uint64, ttl time.Duration) error {
	until := time.Now().Add(ttl)
	return s.write(ctx, "renew", func(conn *sql.Conn) error {
		renewed, err := changed(conn.ExecContext(ctx, s.q.renew, sagaName, id, int64(epoch), micros(until), micros(time.Now())))
		if err == nil && !renewed {
			return saga.ErrLost
		}
		return err
	})
}

// Signal adds sig to a run's inbox, with the next Seq.
func (s *Store) Signal(ctx context.Context, sagaName, id string, sig saga.Signal) error {
	return s.write(ctx, "signal", func(conn *sql.Conn) error {
		version, err := integer(sig.Version)
		if err != nil {
			return err
		}
		kept, err := json.Marshal(signal{Event: sig.Event, Payload: sig.Payload, Version: sig.Version})
		if err != nil {
			return err
		}
		added, err := changed(conn.ExecContext(ctx, s.q.signal, sagaName, id, string(kept), version, micros(time.Now()), saga.MaxInbox))
		if err != nil || added {
			return err
		}
		switch status, err := s.status(ctx, conn, sagaName, id); {
		case err != nil:
			return err
		case status == saga.Done:
			return saga.ErrEnded
		}
		return saga.ErrInboxFull
	})
}

// Resume makes a Stuck run Active, due at once.
func (s *Store) Resume(ctx context.Context, sagaName, id string) error {
	return s.write(ctx, "resume", func(conn *sql.Conn) error {
		resumed, err := changed(conn.ExecContext(ctx, s.q.resume, sagaName, id, micros(time.Now())))
		if err != nil || resumed {
			return err
		}
		_, err = s.status(ctx, conn, sagaName, id)
		return err
	})
}

// status is a run's status, ErrNoRun if there is no such run.
func (s *Store) status(ctx context.Context, conn *sql.Conn, sagaName, id string) (status saga.Status, err error) {
	err = conn.QueryRowContext(ctx, s.q.status, sagaName, id).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, saga.ErrNoRun
	}
	return status, err
}

// Get returns a run, and whether there is one.
func (s *Store) Get(ctx context.Context, sagaName, id string) (saga.Record, bool, error) {
	var run saga.Record
	err := s.read(ctx, "get", func(conn *sql.Conn) (err error) {
		run, err = scanRun(conn.QueryRowContext(ctx, s.q.get, sagaName, id))
		return err
	})
	if errors.Is(err, sql.ErrNoRows) {
		return saga.Record{}, false, nil
	}
	return run, err == nil, err
}

// List returns the runs of a saga, by ID.
func (s *Store) List(ctx context.Context, sagaName string) ([]saga.Record, error) {
	var runs []saga.Record
	err := s.read(ctx, "list", func(conn *sql.Conn) (err error) {
		runs, err = scanRuns(conn.QueryContext(ctx, s.q.list, sagaName))
		return err
	})
	return runs, err
}

// read runs f on a connection, again for as long as a lock is in its way.
func (s *Store) read(ctx context.Context, op string, f func(*sql.Conn) error) error {
	return wrap(op, s.conn(ctx, ctx, func(conn *sql.Conn) error {
		return retry(ctx, func() error { return f(conn) })
	}))
}

// write runs f in a transaction that holds SQLite's write lock from its
// start, again for as long as a lock is in its way. An error of f's undoes
// what it wrote.
func (s *Store) write(ctx context.Context, op string, f func(*sql.Conn) error) error {
	return s.writeWithin(ctx, ctx, op, f)
}

// writeWithin is write, waiting for its turn, a connection and the lock until
// wait ends, which is no later than ctx. A transaction under way by then goes
// on until ctx ends.
func (s *Store) writeWithin(ctx, wait context.Context, op string, f func(*sql.Conn) error) error {
	select {
	case s.turn <- struct{}{}:
		defer func() { <-s.turn }()
	case <-wait.Done():
		return wrap(op, wait.Err())
	}
	return wrap(op, s.conn(ctx, wait, func(conn *sql.Conn) error {
		return retry(wait, func() error { return transact(ctx, wait, conn, f) })
	}))
}

// transact runs f in a transaction on conn, begun before wait ends. A BEGIN
// that wait cuts short, or what follows that ctx does, is release's to end.
func transact(ctx, wait context.Context, conn *sql.Conn, f func(*sql.Conn) error) (err error) {
	if _, err = conn.ExecContext(wait, `BEGIN IMMEDIATE`); err != nil {
		return err
	}
	defer func() {
		if err != nil && ctx.Err() == nil {
			_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		}
	}()
	if err = f(conn); err != nil {
		return err
	}
	// A COMMIT may have a whole WAL to copy into the database, which nothing
	// interrupts. Without a WAL, it waits for those who read: asked again, and
	// not begun again, it keeps new ones out meanwhile.
	return await(ctx, func() error {
		return retry(wait, func() error {
			_, err := conn.ExecContext(ctx, `COMMIT`)
			return err
		})
	})
}

// await runs f, and returns when it has, or when ctx ends: f then goes on
// behind it.
func await(ctx context.Context, f func() error) error {
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// conn gives f a connection, got before wait ends, on which SQLite reports a
// lock at once: the wait that busy_timeout sets does not end with a ctx, in
// some drivers.
func (s *Store) conn(ctx, wait context.Context, f func(*sql.Conn) error) error {
	var conn *sql.Conn
	if err := retry(wait, func() (err error) {
		conn, err = s.connect(wait)
		return err
	}); err != nil {
		return err
	}
	var timeout int
	if err := retry(wait, func() error {
		return conn.QueryRowContext(wait, `PRAGMA busy_timeout`).Scan(&timeout)
	}); err != nil {
		_ = conn.Close()
		return err
	}
	defer release(ctx, wait, conn, timeout)
	if err := retry(wait, func() error {
		_, err := conn.ExecContext(wait, `PRAGMA busy_timeout = 0`)
		return err
	}); err != nil {
		return err
	}
	return f(conn)
}

// release gives conn back to the pool in no transaction and with its
// busy_timeout, or closes it. A statement of conn's may be under way still,
// if wait or ctx cut it short, and with a shared cache any may find another
// connection's change to the schema in its way: release returns when ctx
// ends all the same.
func release(ctx, wait context.Context, conn *sql.Conn, timeout int) {
	_ = await(ctx, func() error {
		ending := context.WithoutCancel(ctx)
		if wait.Err() != nil {
			_, _ = conn.ExecContext(ending, `ROLLBACK`) // if there is what to
		}
		if _, err := conn.ExecContext(ending, `PRAGMA busy_timeout = `+strconv.Itoa(timeout)); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn }) // closes it
		}
		return conn.Close()
	})
}

// connect returns a connection of the pool's. A driver may have statements
// of its own to run on a new one, which may find a lock, and wait for it with
// no regard to ctx: connect returns when ctx ends, and what it left behind
// goes to the pool.
func (s *Store) connect(ctx context.Context) (*sql.Conn, error) {
	type result struct {
		conn *sql.Conn
		err  error
	}
	opened := make(chan result)
	go func() {
		conn, err := s.db.Conn(ctx)
		select {
		case opened <- result{conn, err}:
		case <-ctx.Done():
			if err == nil {
				_ = conn.Close()
			}
		}
	}()
	select {
	case r := <-opened:
		return r.conn, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// retry runs f until it is not stopped by a lock, or ctx ends. It asks every
// millisecond, with no backoff: SQLite gives a lock to whoever asks as it
// comes free, so a program that writes without a pause would starve one that
// asks seldom until its leases ran out.
func retry(ctx context.Context, f func() error) error {
	for {
		err := f()
		if !locked(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w, waiting for another connection's lock", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

// locked reports whether err is SQLITE_BUSY, or a shared cache's
// SQLITE_LOCKED, of a table or the schema: a lock of another connection's,
// which undid nothing but the statement it stopped. Drivers have types of
// their own for it, and SQLite's words in common.
func locked(err error) bool {
	return err != nil && slices.ContainsFunc([]string{"database is locked", "database table is locked", "database schema is locked"},
		func(words string) bool { return strings.Contains(err.Error(), words) })
}

// changed reports whether a statement changed a row.
func changed(res sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// signal is a signal as the inbox column keeps it.
type signal struct {
	Seq     uint64 `json:"seq"`
	Event   string `json:"event"`
	Payload []byte `json:"payload"` // base64, empty for none
	Version uint64 `json:"version"`
}

// scanRun reads a run, as columns lists it.
func scanRun(row interface{ Scan(...any) error }) (saga.Record, error) {
	var (
		r                                  saga.Record
		version, visit, epoch, seen, rev   int64
		place                              sql.Null[int64]
		wake, retryAt, deadline, leaseEnds sql.Null[int64]
		created, updated                   int64
		inbox                              []byte
	)
	if err := row.Scan(&r.Saga, &r.ID, &version, &r.State, &r.Data, &visit, &r.EffectDone, &r.Attempts,
		&r.Error, &r.Cause, &r.Status, &r.Priority, &place, &r.Limit, &wake, &retryAt, &deadline, &r.Owner,
		&leaseEnds, &epoch, &seen, &rev, &created, &updated, &inbox); err != nil {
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
	r.Data = nullBytes(r.Data)
	r.Since, r.Wake, r.RetryAt, r.Deadline, r.LeaseUntil = instant(place), instant(wake), instant(retryAt), instant(deadline), instant(leaseEnds)
	r.CreatedAt, r.UpdatedAt = time.UnixMicro(created), time.UnixMicro(updated)
	return r, nil
}

// scanRuns reads the runs rows has, and closes it.
func scanRuns(rows *sql.Rows, err error) ([]saga.Record, error) {
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []saga.Record
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// nullBytes is b, or nil for none: a driver may keep or read an empty slice
// where another has NULL.
func nullBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}

// micros is t as a column keeps it, NULL for the zero time, which a Record
// uses for never.
func micros(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UnixMicro()
}

// instant is the time micros made us of.
func instant(us sql.Null[int64]) time.Time {
	if !us.Valid {
		return time.Time{}
	}
	return time.UnixMicro(us.V)
}

// integer is v as an INTEGER, which holds versions up to math.MaxInt64.
func integer(v uint64) (int64, error) {
	if v > math.MaxInt64 {
		return 0, fmt.Errorf("version %d is past what an INTEGER holds", v)
	}
	return int64(v), nil
}

// refusals are the answers of a store that worked, returned as they are.
var refusals = []error{saga.ErrLost, saga.ErrNoRun, saga.ErrEnded, saga.ErrInboxFull}

// wrap says which of the store's operations err comes from.
func wrap(op string, err error) error {
	if err == nil || slices.Contains(refusals, err) {
		return err
	}
	return fmt.Errorf("saga/sqlite: %s: %w", op, err)
}
