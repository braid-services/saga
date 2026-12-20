package integration

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	_ "github.com/lib/pq"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/saga"
	"braid.services/saga/postgres"
	"braid.services/saga/sagatest"
)

// db is the database every test shares: see dsn.
var db = sync.OnceValue(func() *sql.DB {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		panic(err)
	}
	return db
})

var tables atomic.Int64

// open returns a store in tables no other has.
func open(t *testing.T) *postgres.Store {
	s, _ := named(t)
	return s
}

// named is open, and the name of the store's table.
func named(t *testing.T) (*postgres.Store, string) {
	t.Helper()
	name := fmt.Sprintf("sagas_%d", tables.Add(1))
	s, err := postgres.NewStore(db(), name)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s, name
}

func TestStore(t *testing.T) {
	sagatest.Store(t, func(t *testing.T) saga.Store { return open(t) })
}

// The store asks of its driver only what database/sql does: lib/pq, which
// knows no Go type beyond database/sql's, keeps it as well as pgx.
func TestStoreOnAnotherDriver(t *testing.T) {
	pq, err := sql.Open("postgres", dsn+"?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pq.Close() })
	sagatest.Store(t, func(t *testing.T) saga.Store {
		s, err := postgres.NewStore(pq, fmt.Sprintf("sagas_%d", tables.Add(1)))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		return s
	})
}

// A signal with no payload, and a run with no data, read back as nil
// through either driver.
func TestNothingIsNil(t *testing.T) {
	for _, driver := range []struct{ name, dsn string }{
		{"pgx", dsn},
		{"postgres", dsn + "?sslmode=disable"},
	} {
		conn, err := sql.Open(driver.name, driver.dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		s, err := postgres.NewStore(conn, fmt.Sprintf("sagas_%d", tables.Add(1)))
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		if err := s.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Data: []byte{}}); err != nil {
			t.Fatal(err)
		}
		if err := s.Signal(ctx, "a", "1", saga.Signal{Event: "x", Payload: []byte{}}); err != nil {
			t.Fatal(err)
		}
		r, _, err := s.Get(ctx, "a", "1")
		if err != nil || r.Data != nil || r.Inbox[0].Payload != nil {
			t.Fatalf("%s: data %#v, payload %#v, %v", driver.name, r.Data, r.Inbox[0].Payload, err)
		}
	}
}

// The point of the store: a run outlasts the program that began it. The
// first program reserves, and is stopped while it charges; the second, a
// new node with a store of its own on the same tables, goes on from the
// charge, and does not reserve again.
func TestARunOutlastsItsProgram(t *testing.T) {
	store, table := named(t)
	var reserved, charged atomic.Int32
	charging := make(chan struct{}, 1)
	order := func(charge saga.Effect[saga.Stage, *wrapperspb.StringValue]) *saga.Definition[saga.Stage, *wrapperspb.StringValue] {
		d, err := saga.Sequence("order",
			saga.Step("reserve", func(context.Context, *saga.Run[saga.Stage, *wrapperspb.StringValue]) error {
				reserved.Add(1)
				return nil
			}),
			saga.Step("charge", charge),
		)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	cfg := func(s saga.Store) saga.Config {
		return saga.Config{Store: s, Poll: 20 * time.Millisecond, Lease: time.Second}
	}

	first := order(func(ctx context.Context, _ *saga.Run[saga.Stage, *wrapperspb.StringValue]) error {
		charging <- struct{}{}
		<-ctx.Done() // the program stops in the middle of it
		return ctx.Err()
	})
	n1 := node(t, "one")
	eng, err := saga.Start(n1, cfg(store), first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Begin(t.Context(), eng, "order-1", wrapperspb.String("4242")); err != nil {
		t.Fatal(err)
	}
	<-charging
	if err := n1.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}

	again, err := postgres.NewStore(db(), table)
	if err != nil {
		t.Fatal(err)
	}
	second := order(func(context.Context, *saga.Run[saga.Stage, *wrapperspb.StringValue]) error {
		charged.Add(1)
		return nil
	})
	eng, err = saga.Start(node(t, "two"), cfg(again), second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	snap, err := second.Wait(ctx, eng, "order-1")
	if err != nil || snap.State != saga.StageDone {
		t.Fatalf("%+v %v", snap, err)
	}
	if reserved.Load() != 1 || charged.Load() != 1 {
		t.Fatalf("reserved %d times, charged %d", reserved.Load(), charged.Load())
	}
}

func node(t *testing.T, name string) *proc.Node {
	t.Helper()
	n, err := proc.NewNode(proc.Config{Name: name, Resolver: proc.StaticResolver{}, Admit: proc.AdmitAll})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// Signals sent at once are numbered apart, and no more than MaxInbox are
// kept.
func TestSignalsAtOnce(t *testing.T) {
	s, ctx := open(t), t.Context()
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1"}); err != nil {
		t.Fatal(err)
	}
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

// Engines that claim at once share the runs: none is claimed twice.
func TestClaimsAtOnce(t *testing.T) {
	s, ctx := open(t), t.Context()
	const runs = 50
	for i := range runs {
		if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: fmt.Sprint(i), Wake: time.Now().Add(-time.Second)}); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	claimed := map[string]string{}
	var wg sync.WaitGroup
	for e := range 5 {
		owner := fmt.Sprint("e", e)
		wg.Go(func() {
			for {
				got, err := claim(ctx, s, owner, map[string]uint64{"a": 0}, time.Minute, 3)
				if err != nil {
					t.Error(err)
					return
				}
				if len(got) == 0 {
					return
				}
				mu.Lock()
				for _, r := range got {
					if by, twice := claimed[r.ID]; twice {
						t.Errorf("%s claimed by %s and %s", r.ID, by, owner)
					}
					claimed[r.ID] = owner
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(claimed) != runs {
		t.Fatalf("claimed %d of %d", len(claimed), runs)
	}
}

// What a store refuses before it asks the database, and what the database
// refuses: each is an error, never a panic or a wrong answer.
func TestErrors(t *testing.T) {
	if _, err := postgres.NewStore(db(), "Not-A-Table"); err == nil {
		t.Fatal("a bad table name was taken")
	}
	s, table := named(t)
	ctx := t.Context()
	huge := uint64(1) << 63
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", SagaVersion: huge}); err == nil {
		t.Fatal("create: a version past a bigint was taken")
	}
	if _, err := s.Save(ctx, saga.Record{Saga: "a", ID: "1", SagaVersion: huge}); err == nil {
		t.Fatal("save: a version past a bigint was taken")
	}
	if err := s.Signal(ctx, "a", "1", saga.Signal{Event: "x", Version: huge}); err == nil {
		t.Fatal("signal: a version past a bigint was taken")
	}
	if got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 0); got != nil || err != nil {
		t.Fatalf("claim of none: %v %v", got, err)
	}
	if got, err := claim(ctx, s, "e", nil, time.Minute, 1); got != nil || err != nil {
		t.Fatalf("claim of no saga: %v %v", got, err)
	}
	if _, err := claim(ctx, s, "e", map[string]uint64{"a": huge}, time.Minute, 1); err == nil {
		t.Fatal("claim: a version past a bigint was taken")
	}
	one := saga.Limit{Name: "one", Slots: 1}
	if _, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1, saga.Limit{Name: "\xff", Slots: 1}); err == nil {
		t.Fatal("claim: a bad limit was taken")
	}

	// Text that is not UTF-8 is refused by the database, as each query runs.
	bad := "\xff"
	if _, _, err := s.Create(ctx, saga.Record{Saga: bad, ID: "1"}); err == nil {
		t.Fatal("create: bad text taken")
	}
	if _, err := claim(ctx, s, bad, map[string]uint64{"a": 0}, time.Minute, 1); err == nil {
		t.Fatal("claim: bad owner taken")
	}
	if _, err := claim(ctx, s, bad, map[string]uint64{"a": 0}, time.Minute, 1, one); err == nil {
		t.Fatal("claim: bad owner taken, under a limit")
	}
	if _, err := claim(ctx, s, "e", map[string]uint64{bad: 0}, time.Minute, 1); err == nil {
		t.Fatal("claim: bad saga taken")
	}
	if _, err := s.Save(ctx, saga.Record{Saga: bad, ID: "1"}); err == nil {
		t.Fatal("save: bad text taken")
	}
	if _, _, err := s.Get(ctx, bad, "1"); err == nil {
		t.Fatal("get: bad text taken")
	}
	if _, err := s.List(ctx, bad); err == nil {
		t.Fatal("list: bad text taken")
	}

	// A run whose inbox is not what the store wrote is an error, not a run.
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "spoilt", Wake: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := db().ExecContext(ctx, `UPDATE "`+table+`" SET inbox = '[{"seq": 1, "payload": "not base64"}]' WHERE id = 'spoilt'`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Get(ctx, "a", "spoilt"); err == nil {
		t.Fatal("get: a spoilt inbox was read")
	}
	if _, err := s.List(ctx, "a"); err == nil {
		t.Fatal("list: a spoilt inbox was read")
	}

	// A database that cannot be reached fails every method.
	closed, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	_ = closed.Close()
	gone, err := postgres.NewStore(closed, "sagas_gone")
	if err != nil {
		t.Fatal(err)
	}
	for name, call := range map[string]func() error{
		"migrate": func() error { return gone.Migrate(ctx) },
		"create":  func() error { _, _, err := gone.Create(ctx, saga.Record{Saga: "a", ID: "1"}); return err },
		"claim":   func() error { _, err := claim(ctx, gone, "e", map[string]uint64{"a": 0}, time.Minute, 1); return err },
		"claim under a limit": func() error {
			_, err := claim(ctx, gone, "e", map[string]uint64{"a": 0}, time.Minute, 1, one)
			return err
		},
		"save":   func() error { _, err := gone.Save(ctx, saga.Record{Saga: "a", ID: "1"}); return err },
		"renew":  func() error { return gone.Renew(ctx, "a", "1", 1, time.Minute) },
		"signal": func() error { return gone.Signal(ctx, "a", "1", saga.Signal{Event: "x"}) },
		"resume": func() error { return gone.Resume(ctx, "a", "1") },
		"get":    func() error { _, _, err := gone.Get(ctx, "a", "1"); return err },
		"list":   func() error { _, err := gone.List(ctx, "a"); return err },
	} {
		if err := call(); err == nil || errors.Is(err, saga.ErrLost) || errors.Is(err, saga.ErrNoRun) {
			t.Errorf("%s on a closed database: %v", name, err)
		}
	}
}

// A claim that cannot meet a limit, or a saga under it, is an error, and
// meets neither.
func TestALimitNotMet(t *testing.T) {
	for name, in := range map[string]string{
		"a table away":       `ALTER TABLE "%[1]s" RENAME TO "%[1]s_away"`,
		"a limit refused":    `ALTER TABLE "%s$limits" ADD CHECK (name <> 'one')`,
		"a saga refused":     `ALTER TABLE "%s$sagas" ADD CHECK (saga <> 'a')`,
		"no table of limits": `DROP TABLE "%s$limits"`,
	} {
		t.Run(name, func(t *testing.T) {
			s, table := named(t)
			ctx := t.Context()
			_, err := db().ExecContext(ctx, fmt.Sprintf(in, table))
			must(t, err)
			if got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"a": 0},
				Limits: []saga.Limit{{Name: "one", Slots: 1}}, Limited: map[string]map[string]string{"a": {"s": "one"}}}); err == nil {
				t.Fatalf("claimed %+v", got)
			}
			var met int
			if err := db().QueryRowContext(ctx, `SELECT count(*) FROM "`+table+`$sagas"`).Scan(&met); err != nil || met != 0 {
				t.Fatalf("%d sagas met, %v", met, err)
			}
		})
	}
}

// A run that a program of a lower version is beginning as a claim takes the
// saga from such programs is taken as well: the claim waits for it.
func TestALimitMeetsARunBeingBegun(t *testing.T) {
	ctx := t.Context()
	s, table := named(t)
	old := program060(t, db(), table)
	tx, err := db().BeginTx(ctx, nil)
	must(t, err)
	_, err = tx.ExecContext(ctx, old.sql["create"], "a", "1", 1, "spends", nil, 1, false, 0, "", "", int16(saga.Active), nil, nil, nil)
	must(t, err)
	claimed := make(chan error, 1)
	go func() {
		for {
			_, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"a": 2},
				Limits: []saga.Limit{{Name: "one", Slots: 1}}, Limited: map[string]map[string]string{"a": {"spends": "one"}}})
			if err == nil || !strings.Contains(err.Error(), "lock timeout") { // or it asks again, as an engine does
				claimed <- err
				return
			}
		}
	}()
	select {
	case err := <-claimed:
		t.Fatalf("claimed beside it: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	must(t, tx.Commit())
	must(t, <-claimed)
	if r, ok, err := s.Get(ctx, "a", "1"); !ok || err != nil || r.SagaVersion != 2 {
		t.Fatalf("%+v %v %v", r, ok, err)
	}
}

// Engines whose sagas differ find different runs for one free slot at once,
// and one of them gets it.
func TestSlotsAtOnce(t *testing.T) {
	ctx := t.Context()
	s := open(t)
	limit := saga.Limit{Name: "one", Slots: 1}
	const sagas, runs = 6, 40
	var held atomic.Int32
	var wg sync.WaitGroup
	for e := range sagas {
		name := fmt.Sprint("s", e)
		for i := range runs {
			_, _, err := s.Create(ctx, saga.Record{Saga: name, ID: fmt.Sprint(i), Limit: limit.Name, Since: time.Now()})
			must(t, err)
		}
		wg.Go(func() {
			for done, start := 0, time.Now(); done < runs; {
				got, err := claim(ctx, s, name, map[string]uint64{name: 0}, time.Minute, 1, limit)
				if err != nil || time.Since(start) > time.Minute {
					t.Errorf("%s: %d done, %v", name, done, err)
					return
				}
				for _, r := range got {
					if n := held.Add(1); n > 1 {
						t.Errorf("%d have the one slot", n)
					}
					time.Sleep(time.Millisecond)
					held.Add(-1) // before the save that gives it back
					r.Owner, r.Limit, r.Status = "", "", saga.Done
					if _, err := s.Save(ctx, r); err != nil {
						t.Error(err)
						return
					}
					done++
				}
			}
		})
	}
	wg.Wait()
}

// The first claim with a limit waits for the table for a moment at a time, or
// for a run: whoever writes to the table waits behind it, and the renewals of
// every engine must get through.
func TestTheFirstClaimKeepsNoOneWaiting(t *testing.T) {
	for name, lock := range map[string]string{
		"behind a writer": `UPDATE "%s" SET data = NULL WHERE id = 'held'`,
		"behind a run":    `SELECT FROM "%s" WHERE id = 'held' FOR UPDATE`,
		"behind a VACUUM": `LOCK TABLE "%s" IN SHARE UPDATE EXCLUSIVE MODE`,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s, table := named(t)
			for _, id := range []string{"at work", "held"} {
				_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: id, State: "s", Wake: time.Now()})
				must(t, err)
			}
			got, err := claim(ctx, s, "old", map[string]uint64{"a": 0}, time.Minute, 1)
			if err != nil || len(got) != 1 {
				t.Fatalf("%q %v", names(got), err)
			}
			tx, err := db().BeginTx(ctx, nil)
			must(t, err)
			defer func() { _ = tx.Rollback() }()
			_, err = tx.ExecContext(ctx, fmt.Sprintf(lock, table))
			must(t, err)
			var asked time.Time
			claimed := make(chan error, 1)
			go func() {
				asked = time.Now()
				_, err := s.Claim(ctx, saga.ClaimSpec{Owner: "new", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"a": 1},
					Limits: []saga.Limit{{Name: "one", Slots: 1}}, Limited: map[string]map[string]string{"a": {"s": "one"}}})
				claimed <- err
			}()
			time.Sleep(100 * time.Millisecond)
			start := time.Now()
			must(t, s.Renew(ctx, "a", got[0].ID, got[0].Epoch, time.Minute))
			if took := time.Since(start); took > 5*time.Second {
				t.Errorf("a renewal took %v", took)
			}
			if err := <-claimed; err == nil || !strings.Contains(err.Error(), "lock timeout") {
				t.Fatalf("the claim: %v", err)
			}
			// An autovacuum gives way to whoever has waited for this long.
			if took := time.Since(asked); took < time.Second {
				t.Errorf("the claim waited for %v, less than deadlock_timeout", took)
			}
			if r, _, err := s.Get(ctx, "a", got[0].ID); err != nil || r.SagaVersion != 0 {
				t.Fatalf("taken by a claim that failed: %+v %v", r, err)
			}
		})
	}
}

// Nor does a claim wait longer for a connection.
func TestAClaimWithNoConnection(t *testing.T) {
	cfg, err := pgx.ParseConfig(dsn)
	must(t, err)
	pool := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = pool.Close() })
	pool.SetMaxOpenConns(1)
	s, err := postgres.NewStore(pool, fmt.Sprintf("sagas_%d", tables.Add(1)))
	must(t, err)
	must(t, s.Migrate(t.Context()))
	conn, err := pool.Conn(t.Context())
	must(t, err)
	defer func() { _ = conn.Close() }()
	for name, limits := range map[string][]saga.Limit{"no limit": nil, "a limit": {{Name: "one", Slots: 1}}} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, 400*time.Millisecond, 1, limits...); !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				t.Fatalf("claimed %q, %v", names(got), err)
			}
		})
	}
}

// later holds back each statement that has text in it.
type later struct {
	text string
	by   time.Duration
}

func (l later) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.Contains(q.SQL, l.text) {
		time.Sleep(l.by)
	}
	return ctx
}

func (later) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// A Spacing that goes by as a claim is made, too late for it, has the engine
// ask again at once, and not at its tick.
func TestASpacingThatEndsInAClaim(t *testing.T) {
	ctx := t.Context()
	cfg, err := pgx.ParseConfig(dsn)
	must(t, err)
	cfg.Tracer = later{"ceil(min(", 500 * time.Millisecond}
	pool := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = pool.Close() })
	s, err := postgres.NewStore(pool, fmt.Sprintf("sagas_%d", tables.Add(1)))
	must(t, err)
	must(t, s.Migrate(ctx))
	for _, id := range []string{"1", "2"} {
		_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: id, Limit: "one", Since: time.Now()})
		must(t, err)
	}
	spec := saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 2, Sagas: map[string]uint64{"a": 0}, Limits: []saga.Limit{{Name: "one", Slots: 2, Spacing: 400 * time.Millisecond}}}
	if got, err := s.Claim(ctx, spec); err != nil || len(got.Runs) != 1 || got.Again <= 0 || got.Again > time.Millisecond {
		t.Fatalf("claimed %q, again in %v: %v", names(got.Runs), got.Again, err)
	}
	if got, err := s.Claim(ctx, spec); err != nil || len(got.Runs) != 1 || got.Again != 0 {
		t.Fatalf("claimed %q, again in %v: %v", names(got.Runs), got.Again, err)
	}
}

// A claim takes the runs after those that other claims hold, however many they
// hold; and says that there may be more, if it has only some of those it asked
// for.
func TestAClaimPastOthers(t *testing.T) {
	for name, limits := range map[string][]saga.Limit{"no limit": nil, "a limit": {{Name: "one", Slots: 1, Spacing: time.Hour}}} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s, table := named(t)
			for i := range 100 {
				_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: fmt.Sprintf("%02d", i), Wake: time.UnixMilli(int64(i))})
				must(t, err)
			}
			tx, err := db().BeginTx(ctx, nil)
			must(t, err)
			defer func() { _ = tx.Rollback() }()
			_, err = tx.ExecContext(ctx, `SELECT FROM "`+table+`" WHERE id BETWEEN '01' AND '40' FOR UPDATE`)
			must(t, err)
			spec := saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 2, Sagas: map[string]uint64{"a": 0}, Limits: limits}
			for _, want := range []struct {
				runs []string
				more bool
			}{{[]string{"00"}, true}, {[]string{"41", "42"}, false}, {[]string{"43", "44"}, false}} {
				if got, err := s.Claim(ctx, spec); err != nil || !slices.Equal(names(got.Runs), want.runs) || (got.Again > 0) != want.more {
					t.Fatalf("claimed %q, again in %v: %v; want %+v", names(got.Runs), got.Again, err, want)
				}
			}
			spec.N = 100 // all that are left, and those held are none of them
			if got, err := s.Claim(ctx, spec); err != nil || len(got.Runs) != 55 || got.Again != 0 {
				t.Fatalf("claimed %d, again in %v: %v", len(got.Runs), got.Again, err)
			}
		})
	}
}

// A slot goes to the first in line whose run no one holds, however many are
// held before it.
func TestASlotPastOthers(t *testing.T) {
	ctx := t.Context()
	s, table := named(t)
	for i := range 40 {
		_, _, err := s.Create(ctx, saga.Record{Saga: string(rune('a' + i%2)), ID: fmt.Sprintf("%02d", i), Limit: "one", Since: time.UnixMilli(int64(i))})
		must(t, err)
	}
	both := map[string]uint64{"a": 0, "b": 0}
	for _, tc := range []struct {
		held string // and those before it
		want []string
	}{{"00", []string{"01", "02"}}, {"30", []string{"31", "32"}}, {"38", []string{"39"}}, {"39", nil}} {
		for _, limits := range [][]saga.Limit{{{Name: "one", Slots: 2}}, {{Name: "two", Slots: 1}}} { // its own, or one the claim does not know
			tx, err := db().BeginTx(ctx, nil)
			must(t, err)
			defer func() { _ = tx.Rollback() }()
			_, err = tx.ExecContext(ctx, `SELECT FROM "`+table+`" WHERE id <= $1 FOR UPDATE`, tc.held)
			must(t, err)
			got, err := claim(ctx, s, "e", both, time.Minute, 2, limits...)
			if err != nil || !slices.Equal(names(got), tc.want) {
				t.Fatalf("with %s held, %+v: claimed %q %v, want %q", tc.held, limits, names(got), err, tc.want)
			}
			must(t, tx.Rollback())
			_, err = db().ExecContext(ctx, `UPDATE "`+table+`" SET owner = '', lease_until = NULL, limited = 'one', wake = NULL, noted = revision - epoch - last_seq`)
			must(t, err)
		}
	}
}

// A renewal that has waited past the end of its lease does not take its slot
// back; and one that is made in time, and is yet to be written as the lease it
// renews ends, keeps the slot.
func TestARenewalAsItsLeaseEnds(t *testing.T) {
	limit := saga.Limit{Name: "one", Slots: 1}
	begin := func(t *testing.T) (s *postgres.Store, table string, has saga.Record) {
		s, table = named(t)
		for _, id := range []string{"has", "waits"} {
			_, _, err := s.Create(t.Context(), saga.Record{Saga: "a", ID: id, Limit: limit.Name, Since: time.Now()})
			must(t, err)
		}
		got, err := claim(t.Context(), s, "e", map[string]uint64{"a": 0}, 500*time.Millisecond, 1, limit)
		if err != nil || len(got) != 1 || got[0].ID != "has" {
			t.Fatalf("%q %v", names(got), err)
		}
		return s, table, got[0]
	}
	for name, lock := range map[string]string{
		"behind the table": `LOCK TABLE "%s" IN SHARE ROW EXCLUSIVE MODE`,
		"behind the limit": `SELECT FROM "%s$limits" FOR UPDATE`,
		"behind the run":   `SELECT FROM "%s" WHERE id = 'has' FOR UPDATE`,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s, table, has := begin(t)
			tx, err := db().BeginTx(ctx, nil)
			must(t, err)
			defer func() { _ = tx.Rollback() }()
			_, err = tx.ExecContext(ctx, fmt.Sprintf(lock, table))
			must(t, err)
			renewed := make(chan error, 1)
			go func() { renewed <- s.Renew(ctx, "a", "has", has.Epoch, time.Minute) }()
			time.Sleep(time.Second)
			must(t, tx.Commit())
			err = <-renewed
			got, claimErr := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1, limit)
			must(t, claimErr)
			if kept := err == nil; !kept && !errors.Is(err, saga.ErrLost) || kept == (len(got) == 1) {
				t.Fatalf("renewed: %v, and then claimed %q", err, names(got))
			}
			if name != "behind the run" && err == nil {
				t.Fatal("renewed, its lease ended")
			}
		})
	}
	t.Run("yet to be written", func(t *testing.T) {
		ctx := t.Context()
		s, table, has := begin(t)
		for _, stmt := range []string{
			`CREATE FUNCTION "%s$slow"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$`,
			`CREATE TRIGGER slow BEFORE UPDATE ON "%[1]s" FOR EACH ROW WHEN (NEW.epoch = OLD.epoch) EXECUTE FUNCTION "%[1]s$slow"()`,
		} {
			_, err := db().ExecContext(ctx, fmt.Sprintf(stmt, table))
			must(t, err)
		}
		renewed := make(chan error, 1)
		go func() { renewed <- s.Renew(ctx, "a", "has", has.Epoch, time.Minute) }()
		time.Sleep(700 * time.Millisecond)
		got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1, limit)
		must(t, err)
		if err := <-renewed; err != nil || len(got) != 0 {
			t.Fatalf("renewed: %v, and claimed %q meanwhile", err, names(got))
		}
	})
}

// A claim waits for others no longer than half its lease, and claims nothing
// then: with a limit's row locked, and with the table.
func TestAClaimWaitsNoLongerThanItsLease(t *testing.T) {
	limit := saga.Limit{Name: "one", Slots: 1}
	for name, tc := range map[string]struct {
		lock   string
		limits []saga.Limit
	}{
		"for a limit":              {`SELECT 1 FROM "%s$limits" FOR UPDATE`, []saga.Limit{limit}},
		"for the table":            {`LOCK TABLE "%s" IN SHARE ROW EXCLUSIVE MODE`, nil},
		"for the table, and met":   {`LOCK TABLE "%s" IN SHARE ROW EXCLUSIVE MODE`, []saga.Limit{limit}},
		"for the table, and unmet": {`LOCK TABLE "%s" IN SHARE ROW EXCLUSIVE MODE`, []saga.Limit{{Name: "two", Slots: 1}}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s, table := named(t)
			_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Wake: time.Now()})
			must(t, err)
			_, err = claim(ctx, s, "e", map[string]uint64{"none": 0}, time.Minute, 1, limit) // meets it
			must(t, err)
			tx, err := db().BeginTx(ctx, nil)
			must(t, err)
			defer func() { _ = tx.Rollback() }()
			_, err = tx.ExecContext(ctx, fmt.Sprintf(tc.lock, table))
			must(t, err)
			start := time.Now()
			got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, 400*time.Millisecond, 1, tc.limits...)
			if took := time.Since(start); err == nil || errors.Is(err, context.DeadlineExceeded) == (name == "for the table, and unmet") || took > 10*time.Second {
				t.Fatalf("after %v, claimed %q, %v", took, names(got), err)
			}
			must(t, tx.Rollback())
			if r, _, err := s.Get(ctx, "a", "1"); err != nil || r.Owner != "" {
				t.Fatalf("%+v %v", r, err)
			}
			got, err = claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1, tc.limits...)
			if err != nil || len(got) != 1 {
				t.Fatalf("with no lock, claimed %q, %v", names(got), err)
			}
		})
	}
}

// A program that vanishes in the middle of a claim, its locks taken, holds up
// the others no longer than half its lease: the server lets them go.
func TestAClaimThatVanishes(t *testing.T) {
	limit := saga.Limit{Name: "one", Slots: 1}
	for name, tc := range map[string]struct {
		met  bool
		text string // of the statement whose answer does not come
	}{
		"with the limit's row": {true, "ORDER BY l.name FOR UPDATE"},
		"with the table":       {false, "LOCK TABLE"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			s, table := named(t)
			if tc.met {
				_, err := claim(ctx, s, "e", map[string]uint64{"none": 0}, time.Minute, 1, limit)
				must(t, err)
			}
			_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Wake: time.Now()})
			must(t, err)
			cfg, err := pgx.ParseConfig(dsn)
			must(t, err)
			cfg.DefaultQueryExecMode = pgx.QueryExecModeExec // a statement's text goes with it
			gone := make(chan struct{})
			dial := cfg.DialFunc
			cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				select {
				case <-gone:
					return nil, errors.New("the network is gone")
				default:
				}
				conn, err := dial(ctx, network, addr)
				if err == nil {
					t.Cleanup(func() { _ = conn.Close() })
				}
				return &vanishing{Conn: conn, text: []byte(tc.text), gone: gone, given: make(chan struct{})}, err
			}
			pool := stdlib.OpenDB(*cfg)
			t.Cleanup(func() { _ = pool.Close() })
			vanishes, err := postgres.NewStore(pool, table)
			must(t, err)
			var wg sync.WaitGroup
			wg.Go(func() {
				if got, err := claim(ctx, vanishes, "gone", map[string]uint64{"a": 0}, 4*time.Second, 1, limit); err == nil {
					t.Errorf("claimed %q with no answer", names(got))
				}
			})
			<-gone
			start := time.Now()
			time.Sleep(100 * time.Millisecond) // the server has the statement by now
			if got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, 400*time.Millisecond, 1, limit); err == nil {
				t.Fatalf("claimed %q beside it", names(got))
			}
			for {
				got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1, limit)
				if err == nil && len(got) == 1 {
					break
				}
				if time.Since(start) > 20*time.Second {
					t.Fatalf("claimed %q, %v, long after it vanished", names(got), err)
				}
			}
			wg.Wait()
		})
	}
}

// vanishing is a connection that is cut as a statement with text in it goes
// by: the server gets that, its answer is lost, and neither end is told that
// the other is gone.
type vanishing struct {
	net.Conn
	text  []byte
	gone  chan struct{}
	given chan struct{} // closed as the client gives up
	once  sync.Once
}

func (v *vanishing) Write(b []byte) (int, error) {
	select {
	case <-v.gone:
		return len(b), nil
	default:
	}
	if bytes.Contains(b, v.text) {
		defer close(v.gone)
	}
	return v.Conn.Write(b)
}

func (v *vanishing) Read(b []byte) (int, error) {
	select {
	case <-v.gone:
		<-v.given
		return 0, os.ErrDeadlineExceeded
	default:
		return v.Conn.Read(b)
	}
}

func (v *vanishing) SetDeadline(t time.Time) error {
	select {
	case <-v.gone:
		v.once.Do(func() { close(v.given) })
		return nil
	default:
		return v.Conn.SetDeadline(t)
	}
}

func (*vanishing) Close() error { return nil }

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
			s, table := named(t)
			spaced := saga.Limit{Name: "spaced", Slots: 1, Spacing: 10 * time.Minute}
			_, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Limit: "spaced", Since: time.Now()})
			must(t, err)
			_, err = db().ExecContext(ctx, `UPDATE "`+table+`$limits" SET given = now() + $1::bigint * interval '1 second'`, int64(tc.ahead.Seconds()))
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
			// In a schema of its own, as another test's table may have the name.
			schema := fmt.Sprintf("schema_%d", tables.Add(1))
			_, err := db().ExecContext(t.Context(), `CREATE SCHEMA "`+schema+`"`)
			must(t, err)
			cfg, err := pgx.ParseConfig(dsn)
			must(t, err)
			cfg.RuntimeParams["search_path"] = schema
			pool := stdlib.OpenDB(*cfg)
			t.Cleanup(func() { _ = pool.Close() })
			s, err := postgres.NewStore(pool, name)
			must(t, err)
			must(t, s.Migrate(t.Context()))
			everything(t, s)
		})
	}
}

// A run signalled by a clock since set back is due all the same.
func TestASignalFromAhead(t *testing.T) {
	ctx := t.Context()
	s, table := named(t)
	for _, r := range []saga.Record{{Saga: "a", ID: "waits"}, {Saga: "a", ID: "due", Wake: time.Now()}, {Saga: "a", ID: "timed", Wake: time.Now().Add(time.Hour)}} {
		_, _, err := s.Create(ctx, r)
		must(t, err)
	}
	must(t, s.Signal(ctx, "a", "waits", saga.Signal{Event: "x"}))
	_, err := db().ExecContext(ctx, `UPDATE "`+table+`" SET since = since + interval '1 hour', updated_at = updated_at + interval '1 hour'
WHERE id = 'waits'`)
	must(t, err)
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 10)
	if err != nil || !slices.Equal(names(got), []string{"due", "waits"}) {
		t.Fatalf("claimed %q %v", names(got), err)
	}
}

// A program whose role neither made the tables nor owns them begins runs on
// v0.6.0's grants, when the tables were migrated under it, and does the rest
// on those the README lists.
func TestAnotherRole(t *testing.T) {
	ctx := t.Context()
	table := fmt.Sprintf("sagas_%d", tables.Add(1))
	role := table + "_role"
	old := program060(t, db(), table)
	_, err := db().ExecContext(ctx, old.sql["schema"])
	must(t, err)
	for _, stmt := range []string{
		`CREATE ROLE "%[2]s" LOGIN PASSWORD 'app'`,
		`GRANT SELECT, INSERT, UPDATE ON "%[1]s" TO "%[2]s"`,
		`GRANT SELECT ON "%[1]s_schema" TO "%[2]s"`,
	} {
		_, err := db().ExecContext(ctx, fmt.Sprintf(stmt, table, role))
		must(t, err)
	}
	cfg, err := pgx.ParseConfig(dsn)
	must(t, err)
	cfg.User, cfg.Password = role, "app"
	app := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = app.Close() })
	old.db = app
	must(t, old.create(ctx, "b", "before", "rests", 1, time.Now()))
	on(t, table) // migrates
	must(t, old.create(ctx, "b", "after", "rests", 1, time.Now()))
	if _, err := app.ExecContext(ctx, fmt.Sprintf(`SELECT states FROM "%s$sagas"`, table)); err == nil {
		t.Fatal("a role with no grant reads the limits of states")
	}
	if got, err := old.ids(old.claim(ctx, 1, 2)); err != nil || len(got) == 0 {
		t.Fatalf("v0.6.0 claimed %q %v", got, err)
	}
	_, err = db().ExecContext(ctx, fmt.Sprintf(`GRANT SELECT, INSERT, UPDATE ON "%[1]s$limits", "%[1]s$sagas" TO "%[2]s"`, table, role))
	must(t, err)
	s, err := postgres.NewStore(app, table)
	must(t, err)
	must(t, s.Migrate(ctx))
	everything(t, s)
}

// A run is begun, and raised, by a session that finds no table by its name
// alone, as one that restores a dump does not.
func TestNoSearchPath(t *testing.T) {
	ctx := t.Context()
	s, table := named(t)
	_, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"a": 2}, Limits: []saga.Limit{{Name: "one", Slots: 1}},
		Limited: map[string]map[string]string{"a": {"spends": "one"}}})
	must(t, err)
	conn, err := db().Conn(ctx)
	must(t, err)
	defer func() { _ = conn.Close() }()
	var schema string
	must(t, conn.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&schema))
	_, err = conn.ExecContext(ctx, `SET search_path = ''`)
	must(t, err)
	defer func() { _, _ = conn.ExecContext(ctx, `RESET search_path`) }()
	for _, name := range []string{"a", "b"} {
		_, err = conn.ExecContext(ctx, `INSERT INTO "`+schema+`"."`+table+`" (saga, id, saga_version, state, visit, effect_done, attempts,
	error, cause, status, owner, epoch, seen, inbox, last_seq, revision, created_at, updated_at)
VALUES ($1, '1', 1, 's', 1, FALSE, 0, '', '', 0, '', 0, 0, '[]', 0, 1, now(), now())`, name)
		must(t, err)
	}
	for name, want := range map[string]uint64{"a": 2, "b": 1} {
		if r, ok, err := s.Get(ctx, name, "1"); !ok || err != nil || r.SagaVersion != want {
			t.Fatalf("%+v %v %v, want version %d", r, ok, err, want)
		}
	}
}

// Stores whose names are another's with more to it share a database.
func TestStoresSideBySide(t *testing.T) {
	ctx := t.Context()
	name := fmt.Sprintf("sagas_%d", tables.Add(1))
	for _, n := range []string{name + "_sagas", name, name + "_limits", name + "_slots", name + "_held", name + "_raise"} {
		s, err := postgres.NewStore(db(), n)
		must(t, err)
		must(t, s.Migrate(ctx))
	}
}

// With tens of thousands of runs that wait, for a slot, a timer or their
// turn, no claim reads the table through: each reads by its index what it
// takes. A run of the highest priority is the first all the same.
func TestClaimsReadByTheIndex(t *testing.T) {
	ctx := t.Context()
	cfg, err := pgx.ParseConfig(dsn)
	must(t, err)
	var asked traced
	cfg.Tracer = &asked
	pool := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = pool.Close() })
	name := fmt.Sprintf("sagas_%d", tables.Add(1))
	s, err := postgres.NewStore(pool, name)
	must(t, err)
	must(t, s.Migrate(ctx))
	for _, runs := range []string{
		`'slot', 0, 'limit', NULL::timestamptz, now() - interval '1 hour'`,
		`'turn', -1, '', now() - interval '1 hour', now() - interval '1 hour'`,
		`'timer', 0, '', now() + interval '1 hour', now() + interval '1 hour'`,
		// Their effects fail: they keep their places, and are not due.
		`'failing', 0, '', now() + interval '1 hour', now() - interval '2 hours'`,
	} {
		_, err := pool.ExecContext(ctx, `INSERT INTO "`+name+`" (saga, id, saga_version, state, visit, effect_done, attempts,
	error, cause, status, owner, epoch, seen, inbox, last_seq, revision, created_at, updated_at, data, priority, limited, wake, since, noted)
SELECT 'a', c.kind || n, 0, 's', 1, FALSE, 0, '', '', 0, '', 0, 0, '[]', 0, 1, now(), now(), 'data', c.priority, c.limited, c.wake, c.since, 1
FROM generate_series(1, 20000) n, (VALUES (`+runs+`)) AS c (kind, priority, limited, wake, since)`)
		must(t, err)
	}
	_, err = pool.ExecContext(ctx, `ANALYZE "`+name+`"`)
	must(t, err)
	limit := saga.Limit{Name: "limit", Slots: 3, Spacing: time.Hour}
	if _, err := claim(ctx, s, "e0", map[string]uint64{"none": 0}, time.Minute, 1, limit); err != nil { // meets it
		t.Fatal(err)
	}
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "first", Priority: saga.Highest, Wake: time.Now()}); err != nil {
		t.Fatal(err)
	}
	asked.queries = nil
	start := time.Now()
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 0, "b": 0}, time.Minute, 10, limit)
	took := time.Since(start)
	if err != nil || len(got) != 10 || got[0].ID != "first" || got[1].Limit != "limit" || got[2].Priority != saga.Low {
		t.Fatalf("%q %v", names(got), err)
	}
	if _, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 10); err != nil { // under no limit
		t.Fatal(err)
	}
	for _, q := range asked.queries {
		if !strings.Contains(q.SQL, name) {
			continue // BEGIN, COMMIT
		}
		rows, err := pool.QueryContext(ctx, `EXPLAIN `+q.SQL, q.Args...)
		must(t, err)
		var plan strings.Builder
		for rows.Next() {
			var line string
			must(t, rows.Scan(&line))
			plan.WriteString(line + "\n")
		}
		must(t, rows.Err())
		if strings.Contains(plan.String(), "Seq Scan on "+name+" ") {
			t.Errorf("a claim reads the table through:\n%s\n%s", q.SQL, &plan)
		}
	}
	t.Logf("a claim took %v, of %d statements", took, len(asked.queries))
}

// traced keeps the statements a connection is asked.
type traced struct{ queries []pgx.TraceQueryStartData }

func (tr *traced) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	tr.queries = append(tr.queries, q)
	return ctx
}

func (*traced) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// An effect's error is kept, whatever its code wrote; PostgreSQL text takes
// no NUL and only UTF-8.
func TestAnyErrorIsKept(t *testing.T) {
	s, ctx := open(t), t.Context()
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Wake: time.Now(), Error: "\x00"}); err != nil {
		t.Fatal(err)
	}
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1)
	if err != nil || len(got) != 1 {
		t.Fatalf("%v %v", got, err)
	}
	got[0].Error, got[0].Cause = "bad reply: \xff\x00", "\xfe"
	kept, err := s.Save(ctx, got[0])
	if err != nil || kept.Error != "bad reply: \ufffd" || kept.Cause != "\ufffd" {
		t.Fatalf("%q %q %v", kept.Error, kept.Cause, err)
	}
}

// A table may be named as SQL names a keyword, and programs that start at
// once may each create it.
func TestTables(t *testing.T) {
	t.Run("dropped", func(t *testing.T) {
		s, table := named(t)
		_, err := db().ExecContext(t.Context(), fmt.Sprintf(`DROP TABLE "%[1]s", "%[1]s_schema", "%[1]s$limits", "%[1]s$sagas"`, table))
		must(t, err)
		must(t, s.Migrate(t.Context())) // though the trigger's function is there still
		if _, created, err := s.Create(t.Context(), saga.Record{Saga: "a", ID: "1"}); err != nil || !created {
			t.Fatal(created, err)
		}
	})
	ctx := t.Context()
	s, err := postgres.NewStore(db(), "order")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := s.Migrate(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	// The table outlasts a test run: the run is new each time.
	if _, created, err := s.Create(ctx, saga.Record{Saga: "a", ID: time.Now().String()}); err != nil || !created {
		t.Fatal(created, err)
	}
}

// Runs created at once: one is made, and every call returns it.
func TestCreatesAtOnce(t *testing.T) {
	s, ctx := open(t), t.Context()
	var made atomic.Int32
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			r, created, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", State: fmt.Sprint(i)})
			if err != nil || r.ID != "1" || r.Revision == 0 {
				t.Errorf("%+v %v", r, err)
			}
			if created {
				made.Add(1)
			}
		})
	}
	wg.Wait()
	if made.Load() != 1 {
		t.Fatalf("made %d times", made.Load())
	}
}

// Signals that come while the owner saves are kept: none is lost, and none
// is taken that the owner did not consume.
func TestSignalsWhileSaving(t *testing.T) {
	s, ctx := open(t), t.Context()
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Wake: time.Now()}); err != nil {
		t.Fatal(err)
	}
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1)
	if err != nil || len(got) != 1 {
		t.Fatalf("%v %v", got, err)
	}
	r := got[0]
	const sent = 200
	var wg sync.WaitGroup
	wg.Go(func() {
		for range sent {
			for {
				err := s.Signal(ctx, "a", "1", saga.Signal{Event: "x"})
				if err == nil {
					break
				}
				if !errors.Is(err, saga.ErrInboxFull) {
					t.Error(err)
					return
				}
			}
		}
	})
	consumed := map[uint64]bool{}
	for len(consumed) < sent {
		// The owner takes what it was given, and saves; the save says what
		// came meanwhile.
		r.Consumed = nil
		for _, sig := range r.Inbox {
			if consumed[sig.Seq] {
				t.Fatalf("signal %d given again", sig.Seq)
			}
			consumed[sig.Seq] = true
			r.Consumed = append(r.Consumed, sig.Seq)
		}
		if r, err = s.Save(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	if len(r.Inbox) != 0 || len(consumed) != sent {
		t.Fatalf("consumed %d, left %d", len(consumed), len(r.Inbox))
	}
}

// Migrate takes the tables to this version once, and leaves them be after;
// what Schema says makes the same tables.
func TestMigrations(t *testing.T) {
	ctx := t.Context()
	s, table := named(t)
	if err := s.Migrate(ctx); err != nil { // again: nothing to do
		t.Fatal(err)
	}
	// Tables a later version made are left as they are.
	if _, err := db().ExecContext(ctx, `UPDATE "`+table+`_schema" SET version = 99`); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var version int
	if err := db().QueryRowContext(ctx, `SELECT version FROM "`+table+`_schema"`).Scan(&version); err != nil || version != 99 {
		t.Fatalf("version %d, %v", version, err)
	}

	// Applied by hand, as a migration tool would.
	name := fmt.Sprintf("sagas_%d", tables.Add(1))
	by, err := postgres.NewStore(db(), name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db().ExecContext(ctx, by.Schema()); err != nil {
		t.Fatal(err)
	}
	if err := by.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, created, err := by.Create(ctx, saga.Record{Saga: "a", ID: "1"}); err != nil || !created {
		t.Fatal(created, err)
	}

	// A step that fails leaves nothing behind.
	viewName := fmt.Sprintf("sagas_%d", tables.Add(1))
	if _, err := db().ExecContext(ctx, `CREATE VIEW "`+viewName+`" AS SELECT 1 AS x`); err != nil {
		t.Fatal(err)
	}
	view, err := postgres.NewStore(db(), viewName)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.Migrate(ctx); err == nil {
		t.Fatal("a store was made over a view")
	}
	var left bool
	if err := db().QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, `"`+viewName+`_schema"`).Scan(&left); err != nil || left {
		t.Fatalf("left %v, %v", left, err)
	}
}

// IDs are ordered by their bytes, as Go orders strings, whatever the
// database's collation.
func TestOrder(t *testing.T) {
	s, ctx := open(t), t.Context()
	for _, id := range []string{"a", "B", "order-10", "order10"} {
		if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: id, Wake: time.Unix(0, 0)}); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"B", "a", "order-10", "order10"}
	ids := func(runs []saga.Record) []string {
		var out []string
		for _, r := range runs {
			out = append(out, r.ID)
		}
		return out
	}
	list, err := s.List(ctx, "a")
	if err != nil || !slices.Equal(ids(list), want) {
		t.Fatalf("list %v, %v", ids(list), err)
	}
	claimed, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 2)
	if err != nil || !slices.Equal(ids(claimed), want[:2]) {
		t.Fatalf("claim %v, %v", ids(claimed), err)
	}
}

// A run is due for a signal only while one waits that its owner has not
// seen, as saga.Memory has it: one it took without looking makes it due no
// more.
func TestTakenSignalsMakeNothingDue(t *testing.T) {
	s, ctx := open(t), t.Context()
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Signal(ctx, "a", "1", saga.Signal{Event: "x"}); err != nil {
		t.Fatal(err)
	}
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1)
	if err != nil || len(got) != 1 {
		t.Fatalf("%v %v", got, err)
	}
	r := got[0]
	r.Consumed, r.Owner = []uint64{r.Inbox[0].Seq}, ""
	if _, err := s.Save(ctx, r); err != nil {
		t.Fatal(err)
	}
	if got, err := claim(ctx, s, "e", map[string]uint64{"a": 0}, time.Minute, 1); err != nil || len(got) != 0 {
		t.Fatalf("claimed with nothing waiting: %v %v", got, err)
	}
}

// A signal that waits for the run's row while the run ends is told it
// ended, not that the inbox is full.
func TestASignalThatLosesToTheEnd(t *testing.T) {
	s, table := named(t)
	ctx := t.Context()
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1"}); err != nil {
		t.Fatal(err)
	}
	// The run ends in a transaction that holds its row.
	tx, err := db().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `UPDATE "`+table+`" SET status = $1`, int16(saga.Done)); err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() { sent <- s.Signal(ctx, "a", "1", saga.Signal{Event: "x"}) }()
	for waiting := 0; waiting == 0; time.Sleep(5 * time.Millisecond) {
		if err := db().QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '%jsonb_build_object%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; !errors.Is(err, saga.ErrEnded) {
		t.Fatalf("got %v", err)
	}
}

// A signal that waits for its run's row while another statement fills the
// inbox is refused as one to a full inbox.
func TestASignalThatLosesToAFullInbox(t *testing.T) {
	s, table := named(t)
	ctx := t.Context()
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1"}); err != nil {
		t.Fatal(err)
	}
	// The inbox fills in a transaction that holds the run's row.
	tx, err := db().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `UPDATE "`+table+`" SET last_seq = $1::bigint, inbox = (SELECT jsonb_agg(jsonb_build_object(
		'seq', i, 'event', 'x', 'payload', NULL, 'version', 0)) FROM generate_series(1, $1::bigint) i)`, saga.MaxInbox); err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() { sent <- s.Signal(ctx, "a", "1", saga.Signal{Event: "x"}) }()
	for waiting := 0; waiting == 0; time.Sleep(5 * time.Millisecond) {
		if err := db().QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '%jsonb_build_object%'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; !errors.Is(err, saga.ErrInboxFull) {
		t.Fatalf("got %v", err)
	}
	if r, _, _ := s.Get(ctx, "a", "1"); len(r.Inbox) != saga.MaxInbox {
		t.Fatalf("inbox of %d", len(r.Inbox))
	}
}

// claim asks s for up to n runs of sagas, under limits, each for ttl.
func claim(ctx context.Context, s saga.Store, owner string, sagas map[string]uint64, ttl time.Duration, n int, limits ...saga.Limit) ([]saga.Record, error) {
	got, err := s.Claim(ctx, saga.ClaimSpec{Owner: owner, Lease: ttl, N: n, Sagas: sagas, Limits: limits})
	return got.Runs, err
}
