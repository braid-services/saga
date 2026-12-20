package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode"

	"braid.services/saga"
	"braid.services/saga/sqlite"
)

// op is a call of one of the store's methods.
type op struct {
	name string
	call func(ctx context.Context, s *sqlite.Store) error
	// want is what it returns when nothing is in its way.
	want error
}

// prepare makes the runs ops are called on, in an empty store.
func prepare(t testing.TB, s *sqlite.Store) {
	t.Helper()
	ctx := t.Context()
	begin(t, s, "owned")
	if got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Hour, 1); err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	begin(t, s, "due")
	for id, status := range map[string]saga.Status{"stuck": saga.Stuck, "done": saga.Done} {
		_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: id, Status: status})
		must(t, err)
	}
	for _, id := range []string{"1", "2"} {
		_, _, err := s.Create(ctx, saga.Record{Saga: "l", ID: id, State: "s", Limit: "one", Since: due})
		must(t, err)
	}
}

// writes are the store's methods that write, as they do and as they refuse
// to, on the runs of prepare. Each can be made once.
var writes = []op{
	{"create", func(ctx context.Context, s *sqlite.Store) error {
		r, created, err := s.Create(ctx, saga.Record{Saga: "a", ID: "new"})
		if err == nil && (!created || r.ID != "new") {
			return fmt.Errorf("created %v, %+v", created, r)
		}
		return err
	}, nil},
	{"create again", func(ctx context.Context, s *sqlite.Store) error {
		r, created, err := s.Create(ctx, saga.Record{Saga: "a", ID: "owned"})
		if err == nil && (created || r.Owner != "e") {
			return fmt.Errorf("created %v, %+v", created, r)
		}
		return err
	}, nil},
	{"claim", func(ctx context.Context, s *sqlite.Store) error {
		got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Hour, 10)
		if err == nil && (len(got) != 1 || got[0].ID != "due" || got[0].Epoch != 1) {
			return fmt.Errorf("claimed %+v", got)
		}
		return err
	}, nil},
	{"create, for a slot", func(ctx context.Context, s *sqlite.Store) error {
		r, created, err := s.Create(ctx, saga.Record{Saga: "a", ID: "for a slot", Limit: "new"})
		if err == nil && (!created || r.Limit != "new") {
			return fmt.Errorf("created %v, %+v", created, r)
		}
		return err
	}, nil},
	{"claim, for a slot", func(ctx context.Context, s *sqlite.Store) error {
		got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e", Lease: time.Hour, N: 10, Sagas: map[string]uint64{"l": 1},
			Limits: []saga.Limit{{Name: "one", Slots: 2, Spacing: time.Hour}}, Limited: map[string]map[string]string{"l": {"s": "one"}}})
		if err == nil && (len(got.Runs) != 1 || got.Runs[0].ID != "1" || got.Runs[0].Limit != "one" || got.Again != time.Hour) {
			return fmt.Errorf("claimed %+v", got)
		}
		return err
	}, nil},
	{"save", func(ctx context.Context, s *sqlite.Store) error {
		r, err := s.Save(ctx, saga.Record{Saga: "a", ID: "owned", Owner: "e", Epoch: 1, State: "saved"})
		if err == nil && r.State != "saved" {
			return fmt.Errorf("saved %+v", r)
		}
		return err
	}, nil},
	{"save, lost", func(ctx context.Context, s *sqlite.Store) error {
		_, err := s.Save(ctx, saga.Record{Saga: "a", ID: "owned", Owner: "e", Epoch: 7})
		return err
	}, saga.ErrLost},
	{"renew", func(ctx context.Context, s *sqlite.Store) error {
		return s.Renew(ctx, "a", "owned", 1, 2*time.Hour)
	}, nil},
	{"renew, lost", func(ctx context.Context, s *sqlite.Store) error {
		return s.Renew(ctx, "a", "owned", 7, time.Hour)
	}, saga.ErrLost},
	{"signal", func(ctx context.Context, s *sqlite.Store) error {
		return s.Signal(ctx, "a", "owned", saga.Signal{Event: "x"})
	}, nil},
	{"signal to no run", func(ctx context.Context, s *sqlite.Store) error {
		return s.Signal(ctx, "a", "none", saga.Signal{Event: "x"})
	}, saga.ErrNoRun},
	{"signal to a run that ended", func(ctx context.Context, s *sqlite.Store) error {
		return s.Signal(ctx, "a", "done", saga.Signal{Event: "x"})
	}, saga.ErrEnded},
	{"resume", func(ctx context.Context, s *sqlite.Store) error {
		return s.Resume(ctx, "a", "stuck")
	}, nil},
	{"resume of no run", func(ctx context.Context, s *sqlite.Store) error {
		return s.Resume(ctx, "a", "none")
	}, saga.ErrNoRun},
	{"migrate", func(ctx context.Context, s *sqlite.Store) error {
		return s.Migrate(ctx)
	}, nil},
}

// reads are those that do not.
var reads = []op{
	{"get", func(ctx context.Context, s *sqlite.Store) error {
		r, ok, err := s.Get(ctx, "a", "owned")
		if err == nil && (!ok || r.Owner != "e") {
			return fmt.Errorf("got %v, %+v", ok, r)
		}
		return err
	}, nil},
	{"list", func(ctx context.Context, s *sqlite.Store) error {
		got, err := s.List(ctx, "a")
		if err == nil && len(got) < 4 {
			return fmt.Errorf("listed %+v", got)
		}
		return err
	}, nil},
}

// table is every row of the store's tables, to tell whether one was written.
func table(t testing.TB, db *sql.DB) string {
	t.Helper()
	var runs, limits, sagas sql.NullString
	must(t, db.QueryRowContext(t.Context(), `SELECT
	(SELECT group_concat(id || ' ' || state || ' ' || status || ' ' || owner || ' ' || COALESCE(lease_until, 0) || ' ' ||
		inbox || ' ' || revision || ' ' || saga_version || ' ' || limited, '; ') FROM (SELECT * FROM sagas ORDER BY saga, id)),
	(SELECT group_concat(name || ' ' || COALESCE(given, 0)) FROM (SELECT * FROM sagas$limits ORDER BY name)),
	(SELECT group_concat(saga || ' ' || version) FROM (SELECT * FROM sagas$sagas ORDER BY saga))`).Scan(&runs, &limits, &sagas))
	return runs.String + "\nlimits " + limits.String + "\nsagas " + sagas.String
}

// hold runs stmts on a connection of its own to the file at path, which is
// to leave it with a lock, and returns what lets the lock go.
func hold(t testing.TB, d driver, path string, stmts ...string) (release func()) {
	t.Helper()
	conn, err := d.open(t, path).Conn(t.Context())
	must(t, err)
	for _, stmt := range stmts {
		_, err := conn.ExecContext(t.Context(), stmt)
		must(t, err)
	}
	return func() {
		t.Helper()
		_, err := conn.ExecContext(t.Context(), `ROLLBACK`)
		must(t, err)
	}
}

// idle waits until no connection of db's is in use: a method whose ctx ended
// may leave one behind it, to give back.
func idle(t testing.TB, db *sql.DB) {
	t.Helper()
	for start := time.Now(); db.Stats().InUse > 0; time.Sleep(time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatalf("%d connections kept", db.Stats().InUse)
		}
	}
}

// waits checks that o, with a lock in its way, returns when its ctx ends,
// having written nothing, and does not take the lock for an answer; and that
// with no end to its ctx, it waits until the lock is let go.
func waits(t *testing.T, s *sqlite.Store, db *sql.DB, o op, lock func() (release func())) {
	t.Helper()
	before := table(t, db)
	release := lock()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := o.call(ctx, s)
	if took := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || took > 2*time.Second {
		t.Fatalf("%s under a lock: %v, after %v", o.name, err, took)
	}
	idle(t, db)
	if after := table(t, db); before != after {
		t.Fatalf("%s wrote, though its ctx ended:\n%s\n%s", o.name, before, after)
	}
	done := make(chan error, 1)
	go func() { done <- o.call(t.Context(), s) }()
	select {
	case err := <-done:
		t.Fatalf("%s did not wait for the lock: %v", o.name, err)
	case <-time.After(50 * time.Millisecond):
	}
	release()
	if err := <-done; !errors.Is(err, o.want) {
		t.Fatalf("%s once the lock was let go: %v", o.name, err)
	}
	if after := table(t, db); before != after && o.want != nil {
		t.Fatalf("%s wrote, though refused:\n%s\n%s", o.name, before, after)
	}
}

// A write that finds another connection writing waits for it, for as long as
// its ctx lives, whatever busy_timeout its connection has: it is not refused
// for the lock, nor does it outlast its ctx.
func TestWritesWaitForTheLock(t *testing.T) {
	each(t, func(t *testing.T, d driver, path string) {
		db := d.open(t, path)
		s := on(t, db)
		prepare(t, s)
		for _, o := range writes {
			waits(t, s, db, o, func() func() { return hold(t, d, path, `BEGIN IMMEDIATE`) })
		}
	})
}

// Without a write-ahead log, a write waits for those who read, at its
// COMMIT, and a read for one who writes.
func TestWithoutAWAL(t *testing.T) {
	for _, d := range drivers {
		if !strings.Contains(d.params, "DELETE") {
			continue
		}
		t.Run(d.String(), func(t *testing.T) {
			path := file(t)
			db := d.open(t, path)
			s := on(t, db)
			prepare(t, s)
			for _, o := range writes {
				if o.want != nil || o.name == "create again" || o.name == "migrate" {
					continue // it writes nothing, and so waits for no one
				}
				waits(t, s, db, o, func() func() { return hold(t, d, path, `BEGIN`, `SELECT * FROM sagas`) })
			}
			// Each on a new connection, where the driver meets the lock as it
			// sets the journal_mode of the DSN, mattn's with no regard to ctx.
			db.SetMaxIdleConns(0)
			for _, o := range reads {
				release := hold(t, d, path, `BEGIN EXCLUSIVE`)
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				start := time.Now()
				err := o.call(ctx, s)
				if took := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || took > 2*time.Second {
					t.Fatalf("%s under a lock: %v, after %v", o.name, err, took)
				}
				time.AfterFunc(50*time.Millisecond, release)
				must(t, o.call(t.Context(), s))
			}
			// What a call that gave up left opening goes back to the pool.
			idle(t, db)
		})
	}
}

// A COMMIT that takes long, as one that copies a WAL into the database may,
// does not keep a write past its ctx, whether it is made in the end or not.
// Its connection goes back to the pool once it is through.
func TestACommitThatTakesLong(t *testing.T) {
	for _, o := range writes {
		if o.want != nil {
			continue // it commits nothing
		}
		for _, when := range []string{"before", "after"} {
			t.Run(o.name+", "+when, func(t *testing.T) {
				path := file(t)
				d := driver{"sqlite", "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(1234)"}
				db, f := openFaulty(t, d, path)
				db.SetMaxOpenConns(1)
				s := on(t, db)
				prepare(t, s)
				before := table(t, db)
				through := make(chan struct{})
				wait := func(query string) {
					if query == `COMMIT` {
						<-through
					}
				}
				h := &hooks{after: wait}
				if when == "before" {
					h = &hooks{before: func(query string) error { wait(query); return nil }}
				}
				f.hooks.Store(h)
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				start := time.Now()
				err := o.call(ctx, s)
				if took := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || took > 2*time.Second {
					t.Errorf("%v, after %v", err, took)
				}
				if n := db.Stats().InUse; n != 1 {
					t.Errorf("%d connections in use by a COMMIT under way", n)
				}
				close(through)
				if after := table(t, db); when == "before" && after != before {
					t.Errorf("a COMMIT that came after its ctx was made:\n%s\n%s", before, after)
				}
				if ms := timeout(t, db); ms != 1234 {
					t.Errorf("a busy_timeout of %d", ms)
				}
				hold(t, d, path, `PRAGMA busy_timeout = 0`, `BEGIN IMMEDIATE`)()
			})
		}
	}
}

// With a shared cache, every statement waits for another connection's change
// to the schema, a PRAGMA too. A method waits for it as for any lock, and one
// that gives up leaves its connection as it was all the same.
func TestASharedCache(t *testing.T) {
	for _, d := range []driver{
		{"sqlite", "?cache=shared&_pragma=busy_timeout(1234)"},
		{"sqlite3", "?cache=shared&_busy_timeout=1234"},
	} {
		for _, o := range append(writes, reads...) {
			for _, after := range []time.Duration{0, 25 * time.Millisecond} {
				t.Run(fmt.Sprintf("%s %s, changed after %v", d.name, o.name, after), func(t *testing.T) {
					path := file(t)
					db := d.open(t, path)
					db.SetMaxOpenConns(1)
					s := on(t, db)
					prepare(t, s)
					app, err := d.open(t, path).Conn(t.Context())
					must(t, err)
					later := func(d time.Duration, stmt string) (done chan struct{}) {
						done = make(chan struct{})
						time.AfterFunc(d, func() {
							defer close(done)
							execute(t, app, stmt)
						})
						return done
					}
					execute(t, app, `BEGIN IMMEDIATE`)
					changed := later(after, `CREATE TABLE x (y)`)
					if after == 0 {
						<-changed
					}
					ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
					defer cancel()
					start := time.Now()
					err = o.call(ctx, s)
					took := time.Since(start)
					<-changed
					// One that reads may have done so before the schema changed.
					read := after > 0 && (o.name == "get" || o.name == "list") && err == nil
					if !errors.Is(err, context.DeadlineExceeded) && !read || took > 2*time.Second {
						t.Errorf("%v, after %v", err, took)
					}
					let := later(50*time.Millisecond, `ROLLBACK`)
					if err := o.call(t.Context(), s); err != o.want {
						t.Errorf("once the schema was let go: %v", err)
					}
					<-let
					if ms := timeout(t, db); ms != 1234 {
						t.Errorf("a busy_timeout of %d", ms)
					}
				})
			}
		}
	}
}

func execute(t testing.TB, conn *sql.Conn, stmts ...string) {
	t.Helper()
	for _, stmt := range stmts {
		if _, err := conn.ExecContext(t.Context(), stmt); err != nil {
			t.Error(err)
		}
	}
}

// A lease is counted from the call, as the engine that made it counts, and a
// claim that has waited half of one for the lock takes nothing: an engine
// would give up a run claimed later as it began it, and no other could have
// it until the lease in the store ended.
func TestALeaseIsCountedFromTheCall(t *testing.T) {
	path := file(t)
	db := modernc.open(t, path)
	s := on(t, db)
	prepare(t, s)
	before, start := table(t, db), time.Now()
	let := hold(t, modernc, path, `BEGIN IMMEDIATE`)
	_, err := claim(t.Context(), s, "e", map[string]uint64{"a": 0}, 200*time.Millisecond, 1)
	if took := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || took < 100*time.Millisecond || took > 2*time.Second {
		t.Fatalf("claim under a lock: %v, after %v", err, took)
	}
	if after := table(t, db); after != before {
		t.Fatalf("claimed, though it was late:\n%s\n%s", before, after)
	}
	time.AfterFunc(100*time.Millisecond, let)
	asked := time.Now()
	got, err := claim(t.Context(), s, "e", map[string]uint64{"a": 0}, time.Minute, 1)
	answered := time.Now()
	if err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	const waited = 50 * time.Millisecond // at least, for the lock
	if until := got[0].LeaseUntil; until.Before(asked.Add(time.Minute-time.Microsecond)) || until.After(answered.Add(time.Minute-waited)) {
		t.Fatalf("asked %v, answered %v, a lease until %v", asked, answered, until)
	}
	let = hold(t, modernc, path, `BEGIN IMMEDIATE`)
	time.AfterFunc(100*time.Millisecond, let)
	asked = time.Now()
	must(t, s.Renew(t.Context(), "a", "due", 1, time.Minute))
	answered = time.Now()
	r, _, err := s.Get(t.Context(), "a", "due")
	if until := r.LeaseUntil; err != nil || until.Before(asked.Add(time.Minute-time.Microsecond)) || until.After(answered.Add(time.Minute-waited)) {
		t.Fatalf("renewed: asked %v, answered %v, a lease until %v, %v", asked, answered, until, err)
	}
}

// It is the wait for a lock that a claim cuts short, a reader's included,
// and not what comes after: one whose COMMIT takes longer is made, and said
// to be.
func TestAClaimWaitsForLocksOnly(t *testing.T) {
	const ttl = 200 * time.Millisecond
	claim := func(s *sqlite.Store) ([]saga.Record, time.Duration, error) {
		start := time.Now()
		got, err := claim(t.Context(), s, "e", map[string]uint64{"a": 0}, ttl, 1)
		return got, time.Since(start), err
	}
	t.Run("a long COMMIT", func(t *testing.T) {
		db, f := openFaulty(t, modernc, file(t))
		s := on(t, db)
		prepare(t, s)
		f.hooks.Store(&hooks{after: func(query string) {
			if query == `COMMIT` {
				time.Sleep(ttl * 3 / 4)
			}
		}})
		if got, took, err := claim(s); err != nil || len(got) != 1 || took < ttl/2 {
			t.Fatalf("%v, after %v: %v", got, took, err)
		}
	})
	// The time it takes to take a saga under a limit from older programs is not
	// the Spacing's, nor the lease's.
	t.Run("the first with a limit", func(t *testing.T) {
		db, f := openFaulty(t, modernc, file(t))
		s := on(t, db)
		for _, id := range []string{"1", "2"} {
			_, _, err := s.Create(t.Context(), saga.Record{Saga: "a", ID: id, Limit: "one", Since: time.Now()})
			must(t, err)
		}
		const slow = 300 * time.Millisecond
		f.hooks.Store(&hooks{after: func(query string) {
			if strings.Contains(query, "SET saga_version = max(saga_version, v.value)") {
				time.Sleep(slow)
			}
		}})
		spec := saga.ClaimSpec{Owner: "e", N: 2, Sagas: map[string]uint64{"a": 1},
			Limits: []saga.Limit{{Name: "one", Slots: 2, Spacing: time.Minute}}, Limited: map[string]map[string]string{"a": {"s": "one"}}}
		spec.Lease = slow
		if got, err := s.Claim(t.Context(), spec); err != nil || len(got.Runs) != 0 || got.Again <= 0 || got.Again > time.Millisecond {
			t.Fatalf("with its lease gone: %+v %v", got, err)
		}
		spec.Lease, spec.Sagas["a"], spec.Limited["a"]["t"] = time.Minute, 2, "one"
		start := time.Now()
		if got, err := s.Claim(t.Context(), spec); err != nil || len(got.Runs) != 1 {
			t.Fatalf("%+v %v", got, err)
		}
		got, err := s.Claim(t.Context(), spec)
		if ends := start.Add(slow + time.Minute); err != nil || len(got.Runs) != 0 || time.Now().Add(got.Again).Before(ends) {
			t.Fatalf("%+v %v, want the next no sooner than %v", got, err, ends)
		}
	})
	t.Run("a BEGIN made, and said to be cut short", func(t *testing.T) {
		db, f := openFaulty(t, modernc, file(t))
		db.SetMaxOpenConns(1)
		s := on(t, db)
		prepare(t, s)
		f.hooks.Store(&hooks{after: func(query string) {
			if query == `BEGIN IMMEDIATE` {
				time.Sleep(ttl * 3 / 4)
			}
		}})
		if got, _, err := claim(s); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%v, %v", got, err)
		}
		f.hooks.Store(&hooks{})
		if got, _, err := claim(s); err != nil || len(got) != 1 { // on the same connection
			t.Fatalf("after it: %v, %v", got, err)
		}
	})
	t.Run("one who reads", func(t *testing.T) {
		d, path := driver{"sqlite", "?_pragma=journal_mode(DELETE)"}, file(t)
		db := d.open(t, path)
		s := on(t, db)
		prepare(t, s)
		before, release := table(t, db), hold(t, d, path, `BEGIN`, `SELECT * FROM sagas`)
		got, took, err := claim(s)
		release()
		if after := table(t, db); !errors.Is(err, context.DeadlineExceeded) || took > 2*time.Second || after != before {
			t.Fatalf("%v, after %v: %v\n%s\n%s", got, took, err, before, after)
		}
	})
	// Whatever is in its way, and for how long, it waits no longer.
	for _, c := range []struct {
		name string
		d    driver
		in   func(t *testing.T, d driver, path string, db *sql.DB) (let func())
	}{
		{"the pool's one connection", modernc, func(t *testing.T, _ driver, _ string, db *sql.DB) func() {
			db.SetMaxOpenConns(1)
			app, err := db.Conn(t.Context())
			must(t, err)
			return func() { must(t, app.Close()) }
		}},
		{"a new connection, modernc", driver{"sqlite", "?_pragma=journal_mode(DELETE)"}, locksTheFile},
		{"a new connection, mattn", driver{"sqlite3", "?_journal_mode=DELETE&_busy_timeout=2000"}, locksTheFile},
		{"a shared cache", driver{"sqlite", "?cache=shared"}, func(t *testing.T, d driver, path string, _ *sql.DB) func() {
			return hold(t, d, path, `BEGIN IMMEDIATE`)
		}},
		{"a shared cache's schema", driver{"sqlite", "?cache=shared"}, func(t *testing.T, d driver, path string, _ *sql.DB) func() {
			return hold(t, d, path, `BEGIN IMMEDIATE`, `CREATE TABLE x (y)`)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := file(t)
			db := c.d.open(t, path)
			s := on(t, db)
			prepare(t, s)
			before, let := table(t, db), c.in(t, c.d, path, db)
			timer := time.AfterFunc(10*time.Second, let)
			got, took, err := claim(s)
			if !errors.Is(err, context.DeadlineExceeded) || took < ttl/2 || took > 5*time.Second {
				t.Errorf("%v, after %v: %v", got, took, err)
			}
			if timer.Stop() {
				let()
			}
			idle(t, db)
			if after := table(t, db); after != before {
				t.Errorf("claimed, though it was late:\n%s\n%s", before, after)
			}
			if got, _, err := claim(s); err != nil || len(got) != 1 {
				t.Errorf("once let go: %v, %v", got, err)
			}
		})
	}
}

// locksTheFile keeps every other connection from the file, one that db opens
// included, where its driver sets the journal_mode.
func locksTheFile(t *testing.T, d driver, path string, db *sql.DB) func() {
	db.SetMaxIdleConns(0)
	return hold(t, d, path, `BEGIN EXCLUSIVE`)
}

// Without a write-ahead log, a write is made though there is always someone
// who reads: once at its COMMIT, it lets no one new begin.
func TestReadersDoNotStarveAWrite(t *testing.T) {
	path := file(t)
	d := driver{"sqlite", "?_pragma=journal_mode(DELETE)"}
	s := on(t, d.open(t, path))
	prepare(t, s)
	// Each who reads begins before the last one ends, unless refused.
	var readers [2]*sql.Conn
	for i := range readers {
		conn, err := d.open(t, path).Conn(t.Context())
		must(t, err)
		_, err = conn.ExecContext(t.Context(), `PRAGMA busy_timeout = 20`)
		must(t, err)
		readers[i] = conn
	}
	began := make(chan struct{})
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; ; i++ {
			next, last := readers[i%2], readers[(i+1)%2]
			_, err := next.ExecContext(t.Context(), `BEGIN; SELECT * FROM sagas`)
			if err != nil && !strings.Contains(err.Error(), "locked") {
				t.Error(err)
			}
			if i > 0 {
				_, err := last.ExecContext(t.Context(), `ROLLBACK`)
				if err != nil {
					t.Error(err)
				}
			}
			select {
			case began <- struct{}{}:
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	defer func() { close(stop); <-stopped }()
	<-began
	for range 3 {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		must(t, s.Renew(ctx, "a", "owned", 1, time.Hour))
	}
}

// A store's own writes wait for each other with no connection of the
// application's, and for no longer than their ctx.
func TestWritesTakeTurns(t *testing.T) {
	path := file(t)
	db := modernc.open(t, path)
	s := on(t, db)
	prepare(t, s)
	release := hold(t, modernc, path, `BEGIN IMMEDIATE`)
	ctx, cancel := context.WithCancel(t.Context())
	const waiting = 8
	errs := make(chan error, waiting)
	for range waiting {
		go func() { errs <- s.Renew(ctx, "a", "owned", 1, time.Hour) }()
	}
	time.Sleep(50 * time.Millisecond)
	if n := db.Stats().InUse; n != 1 {
		t.Errorf("%d connections in use by %d writes that wait", n, waiting)
	}
	cancel()
	for range waiting {
		if err := <-errs; !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}
	release()
	must(t, s.Renew(t.Context(), "a", "owned", 1, time.Hour))
}

// faults runs o on a new store for each statement o makes, with h around
// that one, and then check. A ROLLBACK is not failed: SQLite fails none that
// has a transaction to end.
func faults(t *testing.T, d driver, o op, h hooks, check func(t *testing.T, s *sqlite.Store, db *sql.DB, query, before string, err error)) {
	for n, reached := 0, true; reached; n++ {
		reached = false
		path := file(t)
		db, f := openFaulty(t, d, path)
		db.SetMaxOpenConns(1) // so that what a call leaves behind, the next one finds
		s := on(t, db)
		prepare(t, s)
		before, at, query := table(t, db), 0, ""
		f.hooks.Store(&hooks{
			before: func(q string) (err error) {
				at++
				if at != n+1 {
					return nil
				}
				reached, query = true, q
				if h.before != nil {
					err = h.before(q)
				}
				if q == `ROLLBACK` {
					return nil
				}
				return err
			},
			after: func(q string) {
				if at == n+1 && h.after != nil {
					h.after(q)
				}
			},
		})
		err := o.call(t.Context(), s)
		f.hooks.Store(&hooks{})
		if !reached {
			if n == 0 || err != o.want { // a refusal comes as it is
				t.Fatalf("%s: %v, after %d statements", o.name, err, n)
			}
			return
		}
		check(t, s, db, query, before, err)
		// The connection is as it was, and holds no lock.
		hold(t, d, path, `PRAGMA busy_timeout = 0`, `BEGIN IMMEDIATE`)()
		_, err = db.ExecContext(t.Context(), `BEGIN`)
		must(t, err)
		_, err = db.ExecContext(t.Context(), `ROLLBACK`)
		must(t, err)
	}
}

func timeout(t *testing.T, db *sql.DB) (ms int) {
	t.Helper()
	must(t, db.QueryRowContext(t.Context(), `PRAGMA busy_timeout`).Scan(&ms))
	return ms
}

// Whichever of its statements fails, a method returns the error, and has
// written nothing.
func TestAnyStatementMayFail(t *testing.T) {
	broken := errors.New("broken")
	d := driver{"sqlite", "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(1234)"}
	for _, o := range append(writes, reads...) {
		t.Run(o.name, func(t *testing.T) {
			faults(t, d, o, hooks{before: func(string) error { return broken }}, func(t *testing.T, _ *sqlite.Store, db *sql.DB, query, before string, err error) {
				if ms := timeout(t, db); ms != 1234 {
					t.Errorf("after %s failed, a busy_timeout of %d", query, ms)
				}
				if query == `ROLLBACK` || query == `PRAGMA busy_timeout = 1234` { // what was asked is settled by then
					if !errors.Is(err, o.want) {
						t.Errorf("%s failed: %v", query, err)
					}
					return
				}
				if op := strings.FieldsFunc(o.name, unicode.IsPunct)[0]; !errors.Is(err, broken) || !strings.HasPrefix(err.Error(), "saga/sqlite: "+strings.Fields(op)[0]+": ") {
					t.Errorf("%s failed: %v", query, err)
				}
				if after := table(t, db); after != before {
					t.Errorf("%s failed, and it wrote:\n%s\n%s", query, before, after)
				}
			})
		})
	}
}

// Whichever of its statements finds a lock in its way, a method does what it
// was asked all the same: none is refused for a lock.
func TestAnyStatementMayFindALock(t *testing.T) {
	for _, words := range []string{"database is locked (5) (SQLITE_BUSY)", "database table is locked: sagas", "database schema is locked: main"} {
		for _, o := range append(writes, reads...) {
			t.Run(o.name, func(t *testing.T) {
				faults(t, modernc, o, hooks{before: func(string) error { return errors.New(words) }}, func(t *testing.T, _ *sqlite.Store, _ *sql.DB, query, _ string, err error) {
					if !errors.Is(err, o.want) {
						t.Errorf("%s found a lock: %v", query, err)
					}
				})
			})
		}
	}
}

// Whenever its ctx ends, a write leaves its connection out of a transaction,
// with the busy_timeout it had, and says whether it was made, unless the
// COMMIT was under way.
func TestACtxMayEndAnywhere(t *testing.T) {
	for _, d := range []driver{
		{"sqlite", "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(1234)"},
		{"sqlite3", "?_journal_mode=WAL&_busy_timeout=1234"},
	} {
		for _, o := range writes {
			if o.want != nil || o.name == "create again" || o.name == "migrate" {
				continue
			}
			t.Run(d.name+" "+o.name, func(t *testing.T) {
				var cancel context.CancelFunc
				cut := op{o.name, func(ctx context.Context, s *sqlite.Store) error {
					ctx, cancel = context.WithCancel(ctx)
					defer cancel()
					return o.call(ctx, s)
				}, nil}
				for when, h := range map[string]hooks{
					"before": {before: func(string) error { cancel(); return nil }},
					"after":  {after: func(string) { cancel() }},
				} {
					faults(t, d, cut, h, func(t *testing.T, _ *sqlite.Store, db *sql.DB, query, before string, err error) {
						if err != nil && !errors.Is(err, context.Canceled) {
							t.Errorf("ctx ended %s %s: %v", when, query, err)
						}
						if wrote := table(t, db) != before; wrote != (err == nil) && (query != `COMMIT` || err == nil) {
							t.Errorf("ctx ended %s %s: wrote %v, %v", when, query, wrote, err)
						}
						if ms := timeout(t, db); ms != 1234 {
							t.Errorf("ctx ended %s %s: a busy_timeout of %d", when, query, ms)
						}
					})
				}
			})
		}
	}
}
