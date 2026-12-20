package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/saga"
	"braid.services/saga/sagatest"
	"braid.services/saga/sqlite"
)

// due is a Wake that has come.
var due = time.Unix(1, 0)

func TestStore(t *testing.T) {
	each(t, func(t *testing.T, d driver, _ string) {
		t.Parallel()
		sagatest.Store(t, func(t *testing.T) saga.Store { return on(t, d.open(t, file(t))) })
	})
}

// A database in memory is kept by one connection, or shared by several.
func TestStoreInMemory(t *testing.T) {
	var names atomic.Int64
	for name, dsn := range map[string]func() string{
		"one connection": func() string { return ":memory:" },
		"shared":         func() string { return fmt.Sprintf("file:mem%d?mode=memory&cache=shared", names.Add(1)) },
	} {
		for _, d := range []string{"sqlite", "sqlite3"} {
			t.Run(d+" "+name, func(t *testing.T) {
				t.Parallel()
				sagatest.Store(t, func(t *testing.T) saga.Store {
					db, err := sql.Open(d, dsn())
					must(t, err)
					t.Cleanup(func() { _ = db.Close() })
					if name == "one connection" {
						db.SetMaxOpenConns(1)
					}
					return on(t, db)
				})
			})
		}
	}
}

// A run reads back as it was written: times to the microsecond, versions to
// what an INTEGER holds, no bytes as nil, and text whatever its bytes.
func TestWhatIsKept(t *testing.T) {
	each(t, func(t *testing.T, d driver, path string) {
		s, ctx := on(t, d.open(t, path)), t.Context()
		odd := "a\"\\\n\x00\xff日"
		now := time.Now()
		if _, _, err := s.Create(ctx, saga.Record{Saga: "日\"\n", ID: odd, SagaVersion: math.MaxInt64, Data: []byte{}, Wake: due}); err != nil {
			t.Fatal(err)
		}
		must(t, s.Signal(ctx, "日\"\n", odd, saga.Signal{Event: "e\"\x00日", Payload: []byte{}, Version: math.MaxInt64}))
		must(t, s.Signal(ctx, "日\"\n", odd, saga.Signal{Event: "x", Payload: []byte{0, 0xff}}))
		got, err := claim(ctx, s, odd, map[string]uint64{"日\"\n": math.MaxInt64, "other": 1}, time.Minute, 1)
		if err != nil || len(got) != 1 {
			t.Fatal(got, err)
		}
		r := got[0]
		if r.ID != odd || r.Owner != odd || r.SagaVersion != math.MaxInt64 || r.Data != nil || len(r.Inbox) != 2 ||
			r.Inbox[0].Event != "e\"\x00日" || r.Inbox[0].Payload != nil || r.Inbox[0].Version != math.MaxInt64 ||
			!slices.Equal(r.Inbox[1].Payload, []byte{0, 0xff}) {
			t.Fatalf("%+v", r)
		}
		r.State, r.Error, r.Cause, r.Data = "s", odd, "\x00", []byte{0}
		r.Wake, r.RetryAt, r.Deadline = now, now.Add(math.MaxInt64), time.Unix(-1, 1000)
		r.Visit, r.Attempts, r.EffectDone, r.Seen = math.MaxInt64, math.MaxInt32, true, 2
		kept, err := s.Save(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		if kept.Error != odd || kept.Cause != "\x00" || !slices.Equal(kept.Data, []byte{0}) ||
			kept.Visit != math.MaxInt64 || kept.Attempts != math.MaxInt32 || !kept.EffectDone || kept.Seen != 2 ||
			!kept.Wake.Equal(now.Truncate(time.Microsecond)) || !kept.Deadline.Equal(r.Deadline) ||
			!kept.RetryAt.Equal(r.RetryAt.Truncate(time.Microsecond)) {
			t.Fatalf("%+v\n%+v", r, kept)
		}
	})
}

// What a store refuses: each is an error, never a panic or a wrong answer,
// and nothing is written.
func TestErrors(t *testing.T) {
	db := modernc.open(t, file(t))
	for _, name := range []string{"Not-A-Table", "", `a"b`, "1a"} {
		if _, err := sqlite.NewStore(db, name); err == nil {
			t.Fatalf("a table named %q was taken", name)
		}
	}
	s, ctx := on(t, db), t.Context()
	prepare(t, s)
	before := table(t, db)
	huge := uint64(1) << 63
	for name, call := range map[string]func() error{
		"create: a version past an INTEGER": func() error {
			_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", SagaVersion: huge})
			return err
		},
		"save: a version past an INTEGER": func() error {
			_, err := s.Save(ctx, saga.Record{Saga: "a", ID: "owned", Epoch: 1, SagaVersion: huge})
			return err
		},
		"claim: a version past an INTEGER": func() error {
			_, err := claim(ctx, s, "e", map[string]uint64{"a": huge}, time.Minute, 1)
			return err
		},
		"signal: a version past an INTEGER": func() error {
			return s.Signal(ctx, "a", "owned", saga.Signal{Event: "x", Version: huge})
		},
		// JSON, which keeps them, has no text but UTF-8.
		"claim: a saga not UTF-8": func() error {
			_, err := claim(ctx, s, "e", map[string]uint64{"\xff": 0}, time.Minute, 1)
			return err
		},
		"signal: an event not UTF-8": func() error {
			return s.Signal(ctx, "a", "owned", saga.Signal{Event: "\xff"})
		},
	} {
		if err := call(); err == nil || errors.Is(err, saga.ErrLost) || errors.Is(err, saga.ErrNoRun) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, sagas := range []map[string]uint64{nil, {"a": 0}} {
		if got, err := claim(ctx, s, "e", sagas, time.Minute, len(sagas)-1); got != nil || err != nil {
			t.Errorf("claim of none: %v %v", got, err)
		}
	}
	if after := table(t, db); after != before {
		t.Errorf("written:\n%s\n%s", before, after)
	}

	// A run whose inbox is not what the store wrote is an error, not a run,
	// and a claim that meets it takes none.
	if _, err := db.ExecContext(ctx, `UPDATE sagas SET inbox = '[{"seq": 1, "payload": "not base64"}]' WHERE id = 'due'`); err != nil {
		t.Fatal(err)
	}
	before = table(t, db)
	if _, _, err := s.Get(ctx, "a", "due"); err == nil {
		t.Error("get: a spoilt inbox was read")
	}
	if _, err := s.List(ctx, "a"); err == nil {
		t.Error("list: a spoilt inbox was read")
	}
	if _, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1); err == nil {
		t.Error("claim: a spoilt inbox was read")
	}
	if after := table(t, db); after != before {
		t.Errorf("a claim that failed was made:\n%s\n%s", before, after)
	}

	// A database that cannot be reached fails every method.
	must(t, db.Close())
	for _, o := range append(writes, reads...) {
		if err := o.call(ctx, s); err == nil || errors.Is(err, saga.ErrLost) || errors.Is(err, saga.ErrNoRun) {
			t.Errorf("%s on a closed database: %v", o.name, err)
		}
	}
}

// Migrate takes the tables to this version once, and leaves them be after;
// what Schema says makes the same tables.
func TestMigrations(t *testing.T) {
	ctx := t.Context()
	schema := func(db *sql.DB) (all string) {
		t.Helper()
		must(t, db.QueryRowContext(ctx, `SELECT group_concat(sql, ';') FROM (SELECT sql FROM sqlite_master ORDER BY name)`).Scan(&all))
		return all
	}
	version := func(db *sql.DB) (v int) {
		t.Helper()
		must(t, db.QueryRowContext(ctx, `SELECT sum(version) FROM sagas_schema`).Scan(&v))
		return v
	}
	db := modernc.open(t, file(t))
	s := on(t, db)
	begin(t, s, "1")
	must(t, s.Migrate(ctx)) // again: nothing to do
	if _, ok, err := s.Get(ctx, "a", "1"); !ok || err != nil || version(db) != 2 {
		t.Fatal(ok, err, version(db))
	}
	// Tables a later version made are left as they are.
	_, err := db.ExecContext(ctx, `UPDATE sagas_schema SET version = 99`)
	must(t, err)
	must(t, s.Migrate(ctx))
	if v := version(db); v != 99 {
		t.Fatalf("version %d", v)
	}

	// Applied by hand, as a migration tool would.
	by := modernc.open(t, file(t))
	_, err = by.ExecContext(ctx, s.Schema())
	must(t, err)
	begin(t, on(t, by), "1")
	if schema(by) != schema(db) || version(by) != 2 {
		t.Fatalf("%s\n%s\nversion %d", schema(by), schema(db), version(by))
	}

	// A version table with nothing in it: no step was taken.
	fresh := modernc.open(t, file(t))
	_, err = fresh.ExecContext(ctx, `CREATE TABLE sagas_schema (version INTEGER NOT NULL) STRICT`)
	must(t, err)
	begin(t, on(t, fresh), "1")
	if v := version(fresh); v != 2 {
		t.Fatalf("version %d", v)
	}

	// The application's own table of that name is not taken for the
	// store's, and nothing is left behind.
	own := modernc.open(t, file(t))
	_, err = own.ExecContext(ctx, `CREATE TABLE sagas (x)`)
	must(t, err)
	s, err = sqlite.NewStore(own, "sagas")
	must(t, err)
	before := schema(own)
	if err := s.Migrate(ctx); err == nil || schema(own) != before {
		t.Fatalf("%v: %s", err, schema(own))
	}

	// A table may be named as SQL names a keyword, beside another store's.
	order, err := sqlite.NewStore(db, "order")
	must(t, err)
	must(t, order.Migrate(ctx))
	begin(t, order, "1")
}

// IDs are ordered by their bytes, as Go orders strings, and runs are claimed
// in the order they became due.
func TestOrder(t *testing.T) {
	s, ctx := on(t, modernc.open(t, file(t))), t.Context()
	want := []string{"B", "a", "order-10", "order10", "é", "日"}
	for i := range want {
		id, wake := want[(i*5+2)%len(want)], due // in neither order
		if id == "order10" {
			wake = wake.Add(-time.Microsecond)
		}
		_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: id, Wake: wake})
		must(t, err)
	}
	_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "signalled"})
	must(t, err)
	must(t, s.Signal(ctx, "a", "signalled", saga.Signal{Event: "x"}))
	ids := func(runs []saga.Record, err error) []string {
		t.Helper()
		must(t, err)
		var out []string
		for _, r := range runs {
			out = append(out, r.ID)
		}
		return out
	}
	if got := ids(s.List(ctx, "a")); !slices.Equal(got, []string{"B", "a", "order-10", "order10", "signalled", "é", "日"}) {
		t.Fatalf("list %q", got)
	}
	if got := ids(claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 4)); !slices.Equal(got, []string{"order10", "B", "a", "order-10"}) {
		t.Fatalf("claim %q", got)
	}
	if got := ids(claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 9)); !slices.Equal(got, []string{"é", "日", "signalled"}) {
		t.Fatalf("claim the rest: %q", got)
	}
}

// A limit whose last slot was given by a clock since set back gives the next
// one; its Spacing is kept all the same if that was within it.
func TestAClockSetBack(t *testing.T) {
	for name, tc := range map[string]struct {
		ahead time.Duration
		runs  int
	}{
		"by an hour":   {time.Hour, 1},
		"by a moment":  {time.Second, 0},
		"not set back": {-time.Minute, 0},
		"long ago":     {-time.Hour, 1},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db := drivers[0].open(t, file(t))
			s := on(t, db)
			spaced := saga.Limit{Name: "spaced", Slots: 1, Spacing: 10 * time.Minute}
			_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Limit: "spaced", Since: time.Now()})
			must(t, err)
			_, err = db.ExecContext(ctx, `UPDATE "sagas$limits" SET given = ?`, time.Now().Add(tc.ahead).UnixMicro())
			must(t, err)
			got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"a": 0}, Limits: []saga.Limit{spaced}})
			must(t, err)
			if len(got.Runs) != tc.runs || (got.Again > 0) != (tc.runs == 0) || got.Again > 2*spaced.Spacing {
				t.Fatalf("claimed %q, again in %v", names(got.Runs), got.Again)
			}
		})
	}
}

// everything asks s each thing a store does, of a run that waits for a slot
// and of one that does not.
func everything(t *testing.T, s saga.Store) {
	t.Helper()
	ctx := t.Context()
	limit := saga.Limit{Name: "one", Slots: 2, Spacing: time.Hour}
	spec := saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 10, Sagas: map[string]uint64{"a": 2}, Limits: []saga.Limit{limit},
		Limited: map[string]map[string]string{"a": {"spends": "one"}}}
	for _, r := range []saga.Record{
		{Saga: "a", ID: "1", State: "spends", Limit: "one", Since: time.Now()},
		{Saga: "a", ID: "2", State: "spends", Limit: "one", Since: time.Now()},
		{Saga: "a", ID: "3", State: "rests", Wake: time.Now().Add(time.Hour)},
	} {
		_, created, err := s.Create(ctx, r)
		if must(t, err); !created {
			t.Fatal("not created")
		}
	}
	must(t, s.Signal(ctx, "a", "3", saga.Signal{Event: "x", Payload: []byte("y")}))
	got, err := s.Claim(ctx, spec)
	must(t, err)
	if ids := slices.Sorted(slices.Values(names(got.Runs))); !slices.Equal(ids, []string{"1", "3"}) || got.Again <= 0 {
		t.Fatalf("claimed %q, again in %v", ids, got.Again)
	}
	for _, r := range got.Runs {
		must(t, s.Renew(ctx, "a", r.ID, r.Epoch, time.Minute))
		r.Owner, r.Status, r.Limit = "", saga.Stuck, ""
		_, err := s.Save(ctx, r)
		must(t, err)
		must(t, s.Resume(ctx, "a", r.ID))
	}
	if got, err = s.Claim(ctx, spec); err != nil || len(got.Runs) != 2 {
		t.Fatalf("resumed, claimed %q %v", names(got.Runs), err)
	}
	if all, err := s.List(ctx, "a"); err != nil || len(all) != 3 {
		t.Fatalf("%q %v", names(all), err)
	}
}

// A store's table may have any name that NewStore takes: those its queries
// give to what they read are not among them.
func TestAnyName(t *testing.T) {
	for _, name := range []string{
		"versions", "known", "free", "found", "priorities", "taken", "claimed", "gave", "named", "met", "run", "added", "up",
		"c", "e", "f", "h", "k", "l", "p", "r", "s", "u", "v", "w", "select", "excluded", "new", "given", "limited",
	} {
		t.Run(name, func(t *testing.T) {
			s, err := sqlite.NewStore(drivers[0].open(t, file(t)), name)
			must(t, err)
			must(t, s.Migrate(t.Context()))
			everything(t, s)
		})
	}
}

// A run signalled by a clock since set back is due all the same.
func TestASignalFromAhead(t *testing.T) {
	ctx := t.Context()
	db := drivers[0].open(t, file(t))
	s := on(t, db)
	for _, r := range []saga.Record{{Saga: "a", ID: "waits"}, {Saga: "a", ID: "due", Wake: time.Now()}, {Saga: "a", ID: "timed", Wake: time.Now().Add(time.Hour)}} {
		_, _, err := s.Create(ctx, r)
		must(t, err)
	}
	must(t, s.Signal(ctx, "a", "waits", saga.Signal{Event: "x"}))
	_, err := db.ExecContext(ctx, `UPDATE sagas SET since = since + 3600000000, updated_at = updated_at + 3600000000 WHERE id = 'waits'`)
	must(t, err)
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 10)
	if err != nil || !slices.Equal(names(got), []string{"due", "waits"}) {
		t.Fatalf("claimed %q %v", names(got), err)
	}
}

// Stores whose names are another's with more to it share a file.
func TestStoresSideBySide(t *testing.T) {
	db := drivers[0].open(t, file(t))
	for _, name := range []string{"x_sagas", "x", "x_limits", "x_slots", "x_held", "x_raise"} {
		s, err := sqlite.NewStore(db, name)
		must(t, err)
		must(t, s.Migrate(t.Context()))
	}
}

// With tens of thousands of runs that wait, for a slot, a timer or their
// turn, no claim reads the table through: each reads by its index what it
// takes. A run of the highest priority is the first all the same.
func TestClaimsReadByTheIndex(t *testing.T) {
	for _, d := range []driver{modernc, drivers[3]} {
		t.Run(d.String(), func(t *testing.T) {
			ctx := t.Context()
			db, f := openFaulty(t, d, file(t))
			db.SetMaxOpenConns(1)
			s := on(t, db)
			now := time.Now()
			for _, runs := range []struct {
				kind, limited string
				priority      saga.Priority
				wake, since   any
			}{
				{"slot", "limit", 0, nil, now.Add(-time.Hour).UnixMicro()},
				{"turn", "", saga.Low, now.Add(-time.Hour).UnixMicro(), now.Add(-time.Hour).UnixMicro()},
				{"timer", "", 0, now.Add(time.Hour).UnixMicro(), now.Add(time.Hour).UnixMicro()},
				// Their effects fail: they keep their places, and are not due.
				{"failing", "", 0, now.Add(time.Hour).UnixMicro(), now.Add(-2 * time.Hour).UnixMicro()},
			} {
				_, err := db.ExecContext(ctx, `WITH RECURSIVE n (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM n WHERE n < 20000)
INSERT INTO sagas (saga, id, saga_version, state, visit, effect_done, attempts, error, cause, status, owner, epoch, seen,
	inbox, last_seq, revision, created_at, updated_at, priority, limited, wake, since, noted)
SELECT 'a', ?1 || n, 0, 's', 1, 0, 0, '', '', 0, '', 0, 0, '[]', 0, 1, 0, 0, ?2, ?3, ?4, ?5, 1 FROM n`,
					runs.kind, int(runs.priority), runs.limited, runs.wake, runs.since)
				must(t, err)
			}
			_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "first", Priority: saga.Highest, Wake: now})
			must(t, err)

			var asked []string
			f.hooks.Store(&hooks{before: func(q string) error { asked = append(asked, q); return nil }})
			limit := saga.Limit{Name: "limit", Slots: 3, Spacing: time.Hour}
			start := time.Now()
			got, err := claim(ctx, s, "e", map[string]uint64{"a": 0, "b": 0}, time.Minute, 10, limit)
			took := time.Since(start)
			f.hooks.Store(&hooks{})
			if err != nil || len(got) != 10 || got[0].ID != "first" || got[1].Limit != "limit" || got[2].Priority != saga.Low {
				t.Fatalf("%q %v", names(got), err)
			}
			for _, q := range asked {
				if !strings.Contains(q, "json_each") || strings.HasPrefix(q, "INSERT") {
					continue // of the transaction, or the connection
				}
				args := make([]any, 9)
				for !strings.Contains(q, fmt.Sprintf("?%d", len(args))) {
					args = args[1:]
				}
				rows, err := db.QueryContext(ctx, `EXPLAIN QUERY PLAN `+q, args...)
				must(t, err)
				for rows.Next() {
					var id, parent, unused int
					var step string
					must(t, rows.Scan(&id, &parent, &unused, &step))
					if strings.HasPrefix(step, "SCAN r") || strings.HasPrefix(step, "SCAN h") || strings.HasPrefix(step, "SCAN sagas") {
						t.Errorf("a claim reads the table through: %s\n%s", step, q)
					}
				}
				must(t, rows.Err())
			}
			t.Logf("a claim took %v, of %d statements", took, len(asked))
		})
	}
}

// A run is due for a signal only while one waits that its owner has not
// seen, and a signal taken unseen does not give its Seq to the next.
func TestTakenSignalsMakeNothingDue(t *testing.T) {
	s, ctx := on(t, modernc.open(t, file(t))), t.Context()
	_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1"})
	must(t, err)
	must(t, s.Signal(ctx, "a", "1", saga.Signal{Event: "x"}))
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1)
	if err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	r := got[0]
	r.Consumed, r.Owner = []uint64{r.Inbox[0].Seq}, ""
	if r, err = s.Save(ctx, r); err != nil || r.Owner != "" || !r.LeaseUntil.IsZero() {
		t.Fatalf("let go: %+v %v", r, err)
	}
	if got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1); err != nil || len(got) != 0 {
		t.Fatalf("claimed with nothing waiting: %v %v", got, err)
	}
	must(t, s.Signal(ctx, "a", "1", saga.Signal{Event: "y"}))
	if r, _, err := s.Get(ctx, "a", "1"); err != nil || len(r.Inbox) != 1 || r.Inbox[0].Seq != 2 {
		t.Fatalf("%+v %v", r.Inbox, err)
	}
}

// Stores on one file, each with a database of its own, as programs have,
// asked at once: a run is created once and claimed once, and a signal is
// kept, numbered apart from the others, and consumed once.
func TestAtOnce(t *testing.T) {
	each(t, func(t *testing.T, d driver, path string) {
		const stores, runs, signals = 4, 20, 10
		ctx := t.Context()
		on(t, d.open(t, path)) // a file becomes one with a WAL once
		var made, claimed, consumed atomic.Int32
		var wg sync.WaitGroup
		for range stores {
			s := on(t, d.open(t, path))
			wg.Go(func() {
				for i := range runs {
					id := fmt.Sprint(i)
					r, created, err := s.Create(ctx, saga.Record{Saga: "a", ID: id})
					if err != nil || r.ID != id {
						t.Errorf("%+v %v", r, err)
					}
					if created {
						made.Add(1)
					}
				}
				var wg sync.WaitGroup
				for i := range runs {
					wg.Go(func() {
						for range signals {
							if err := s.Signal(ctx, "a", fmt.Sprint(i), saga.Signal{Event: "x"}); err != nil {
								t.Error(err)
							}
						}
					})
				}
				wg.Go(func() { // the engine: it ends with nothing due
					for busy := true; busy || consumed.Load() < stores*runs*signals; {
						got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 3)
						if err != nil {
							t.Error(err)
							return
						}
						busy = len(got) > 0
						claimed.Add(int32(len(got)))
						for _, r := range got {
							for _, sig := range r.Inbox {
								r.Consumed, r.Seen = append(r.Consumed, sig.Seq), sig.Seq
							}
							n := len(r.Consumed)
							r.Owner = ""
							if _, err := s.Save(ctx, r); err != nil {
								t.Error(err)
								return
							}
							consumed.Add(int32(n))
						}
					}
				})
				wg.Wait()
			})
		}
		wg.Wait()
		if made.Load() != runs || consumed.Load() != stores*runs*signals {
			t.Fatalf("made %d, consumed %d", made.Load(), consumed.Load())
		}
		all, err := on(t, d.open(t, path)).List(ctx, "a")
		must(t, err)
		var epochs uint64
		for _, r := range all {
			epochs += r.Epoch
			if r.Seen != stores*signals || len(r.Inbox) != 0 {
				t.Errorf("run %s: seen %d, inbox %v", r.ID, r.Seen, r.Inbox)
			}
		}
		if epochs != uint64(claimed.Load()) {
			t.Errorf("%d claims, and epochs of %d", claimed.Load(), epochs)
		}
	})
}

// No more than MaxInbox signals are kept, though sent at once.
func TestSignalsAtOnce(t *testing.T) {
	s, ctx := on(t, modernc.open(t, file(t))), t.Context()
	begin(t, s, "1")
	const sent = saga.MaxInbox + 36
	var kept, full atomic.Int32
	var wg sync.WaitGroup
	for range sent {
		wg.Go(func() {
			switch err := s.Signal(ctx, "a", "1", saga.Signal{Event: "x"}); {
			case err == nil:
				kept.Add(1)
			case errors.Is(err, saga.ErrInboxFull):
				full.Add(1)
			default:
				t.Error(err)
			}
		})
	}
	wg.Wait()
	r, _, err := s.Get(ctx, "a", "1")
	if err != nil || kept.Load() != saga.MaxInbox || full.Load() != sent-saga.MaxInbox || len(r.Inbox) != saga.MaxInbox {
		t.Fatalf("kept %d, refused %d, inbox %d, %v", kept.Load(), full.Load(), len(r.Inbox), err)
	}
	for i, sig := range r.Inbox {
		if sig.Seq != uint64(i+1) {
			t.Fatalf("signal %d numbered %d", i, sig.Seq)
		}
	}
}

// run is a run of the sagas below.
type run = *saga.Run[saga.Stage, *wrapperspb.StringValue]

func order(t *testing.T, reserve, charge saga.Effect[saga.Stage, *wrapperspb.StringValue]) *saga.Definition[saga.Stage, *wrapperspb.StringValue] {
	t.Helper()
	d, err := saga.Sequence("order", saga.Step("reserve", reserve), saga.Step("charge", charge))
	must(t, err)
	return d
}

func node(t *testing.T, name string) *proc.Node {
	t.Helper()
	n, err := proc.NewNode(proc.Config{Name: name, Resolver: proc.StaticResolver{}, Admit: proc.AdmitAll})
	must(t, err)
	must(t, n.Start(t.Context()))
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// The point of the store: a run outlasts the program that began it. The
// first program reserves, and is stopped while it charges; the second opens
// the file again, goes on from the charge, and does not reserve again.
func TestARunOutlastsItsProgram(t *testing.T) {
	each(t, func(t *testing.T, d driver, path string) {
		var reserved, charged atomic.Int32
		charging := make(chan struct{}, 1)
		reserve := func(context.Context, run) error { reserved.Add(1); return nil }

		first := order(t, reserve, func(ctx context.Context, _ run) error {
			charging <- struct{}{}
			<-ctx.Done() // the program stops in the middle of it
			return ctx.Err()
		})
		db, n := d.open(t, path), node(t, "one")
		eng, err := saga.Start(n, saga.Config{Store: on(t, db), Poll: 20 * time.Millisecond, Lease: time.Minute}, first)
		must(t, err)
		_, err = first.Begin(t.Context(), eng, "order-1", wrapperspb.String("4242"))
		must(t, err)
		<-charging
		must(t, n.Stop(t.Context()))
		must(t, db.Close())

		second := order(t, reserve, func(context.Context, run) error { charged.Add(1); return nil })
		again := on(t, d.open(t, path))
		eng, err = saga.Start(node(t, "two"), saga.Config{Store: again, Poll: 20 * time.Millisecond}, second)
		must(t, err)
		// The lease, of a minute, was let go as the first program stopped.
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		snap, err := second.Wait(ctx, eng, "order-1")
		if err != nil || snap.State != saga.StageDone || snap.Data.Value != "4242" {
			t.Fatalf("%+v %v", snap, err)
		}
		if reserved.Load() != 1 || charged.Load() != 1 {
			t.Fatalf("reserved %d times, charged %d", reserved.Load(), charged.Load())
		}
	})
}

// Engines of several programs finish the runs of one file while the
// application writes to tables of its own there: no lease is lost to a lock,
// so each step is done once.
func TestEnginesBesideTheApplication(t *testing.T) {
	each(t, func(t *testing.T, d driver, path string) {
		const engines, runs = 3, 20
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		var steps atomic.Int32
		step := func(context.Context, run) error { steps.Add(1); return nil }

		app := d.open(t, path)
		_, err := app.ExecContext(ctx, `CREATE TABLE messages (id INTEGER PRIMARY KEY, text TEXT)`)
		must(t, err)
		stop := make(chan struct{})
		var writing sync.WaitGroup
		defer writing.Wait()
		defer close(stop)
		writing.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
				}
				// The application's own write, which may find the store's lock.
				_, err := app.ExecContext(ctx, `INSERT INTO messages (text) VALUES (hex(randomblob(1000)))`)
				if err != nil && !strings.Contains(err.Error(), "locked") {
					t.Error(err)
					return
				}
			}
		})

		var wg sync.WaitGroup
		for e := range engines {
			def, s := order(t, step, step), on(t, d.open(t, path))
			eng, err := saga.Start(node(t, fmt.Sprint("n", e)), saga.Config{Store: s, Poll: 200 * time.Millisecond}, def)
			must(t, err)
			for i := range runs {
				wg.Go(func() {
					id := fmt.Sprint(i) // each is begun through every engine
					if _, err := def.Begin(ctx, eng, id, wrapperspb.String(id)); err != nil {
						t.Error(err)
						return
					}
					if snap, err := def.Wait(ctx, eng, id); err != nil || snap.State != saga.StageDone || snap.Data.Value != id {
						t.Errorf("%+v %v", snap, err)
					}
				})
			}
		}
		wg.Wait()
		if n := steps.Load(); n != 2*runs {
			t.Errorf("%d steps done, of %d", n, 2*runs)
		}
	})
}

// claim asks s for up to n runs of sagas, under limits, each for ttl.
func claim(ctx context.Context, s saga.Store, owner string, sagas map[string]uint64, ttl time.Duration, n int, limits ...saga.Limit) ([]saga.Record, error) {
	got, err := s.Claim(ctx, saga.ClaimSpec{Owner: owner, Lease: ttl, N: n, Sagas: sagas, Limits: limits})
	return got.Runs, err
}
