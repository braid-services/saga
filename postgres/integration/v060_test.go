package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"braid.services/saga"
	"braid.services/saga/postgres"
)

// older is a program on v0.6.0 of the store, on the same tables: it runs the
// statements of testdata/v0.6.0, which that version ran.
type older struct {
	db  *sql.DB
	sql map[string]string
}

func program060(t *testing.T, db *sql.DB, table string) older {
	t.Helper()
	o := older{db, map[string]string{}}
	for _, name := range []string{"schema", "create", "claim", "save", "signal", "resume"} {
		b, err := os.ReadFile("testdata/v0.6.0/" + name + ".sql")
		must(t, err)
		o.sql[name] = strings.ReplaceAll(string(b), `"sagas`, `"`+table)
	}
	return o
}

// run runs a statement that returns runs, and gives their columns.
func (o older) run(ctx context.Context, name string, args ...any) ([]map[string]any, error) {
	rows, err := o.db.QueryContext(ctx, o.sql[name], args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []map[string]any
	for rows.Next() {
		into, row := make([]any, len(cols)), map[string]any{}
		for i := range into {
			into[i] = new(any)
		}
		if err := rows.Scan(into...); err != nil {
			return nil, err
		}
		for i, c := range cols {
			row[c] = *into[i].(*any)
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (o older) create(ctx context.Context, name, id, state string, version int, wake time.Time) error {
	got, err := o.run(ctx, "create", name, id, version, state, nil, 1, false, 0, "", "", int16(saga.Active), null(wake), nil, nil)
	if err == nil && len(got) != 1 {
		err = fmt.Errorf("run %s was there", id)
	}
	return err
}

func (o older) claim(ctx context.Context, version, n int) ([]map[string]any, error) {
	return o.run(ctx, "claim", "old", fmt.Sprintf(`{"a": %d, "b": %d}`, version, version), time.Minute.Microseconds(), n)
}

// save writes r as it goes to state, and returns the version it is kept at.
func (o older) save(ctx context.Context, r map[string]any, state, owner string, wake time.Time, seen int) (int64, error) {
	got, err := o.run(ctx, "save", r["saga"], r["id"], r["saga_version"], state, nil, 2, false, 0, "", "", int16(saga.Active),
		null(wake), nil, nil, seen, owner, r["epoch"], "[]")
	if err != nil || len(got) != 1 {
		return 0, fmt.Errorf("save: %d runs, %w", len(got), err)
	}
	return got[0]["saga_version"].(int64), nil
}

// leave saves r as it lets it go to wait for a signal, or ends it.
func (o older) leave(ctx context.Context, r map[string]any, status saga.Status) error {
	_, err := o.run(ctx, "save", r["saga"], r["id"], r["saga_version"], "rests", nil, 2, false, 0, "", "", int16(status),
		nil, nil, nil, 0, "", r["epoch"], "[]")
	return err
}

func (o older) signal(ctx context.Context, name, id string) error {
	_, err := o.run(ctx, "signal", name, id, "x", nil, 1, saga.MaxInbox)
	return err
}

func null(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// ids are the runs' IDs.
func (o older) ids(runs []map[string]any, err error) ([]string, error) {
	var out []string
	for _, r := range runs {
		out = append(out, r["id"].(string))
	}
	slices.Sort(out)
	return out, err
}

// Tables that v0.6.0 made, with the runs it left there, are taken on by this
// version; and a program that still runs on v0.6.0 goes on beside it.
func TestTablesOfV060(t *testing.T) {
	ctx := t.Context()
	table := fmt.Sprintf("sagas_%d", tables.Add(1))
	db, old := db(), program060(t, db(), table)
	_, err := db.ExecContext(ctx, old.sql["schema"])
	must(t, err)
	now := time.Now()
	for id, wake := range map[string]time.Time{
		"owned": now.Add(-3 * time.Hour), "first": now.Add(-2 * time.Hour), "second": now.Add(-time.Hour), "later": now.Add(time.Hour),
	} {
		must(t, old.create(ctx, "a", id, "s", 1, wake))
	}
	if got, err := old.ids(old.claim(ctx, 1, 1)); err != nil || !slices.Equal(got, []string{"owned"}) {
		t.Fatalf("%q %v", got, err)
	}
	must(t, old.create(ctx, "a", "signalled", "s", 1, time.Time{}))
	must(t, old.signal(ctx, "a", "signalled"))

	s := on(t, table)
	for _, id := range []string{"owned", "first", "second", "later", "signalled"} {
		if r, ok, err := s.Get(ctx, "a", id); !ok || err != nil || r.Priority != saga.Normal || r.Limit != "" || r.Since.IsZero() {
			t.Fatalf("%s: %+v %v %v", id, r, ok, err)
		}
	}
	// Both go on: the older begins, claims, saves and signals, and what it
	// wrote has the place it was ready at.
	must(t, old.create(ctx, "a", "begun after", "s", 1, now))
	if got, err := old.ids(old.claim(ctx, 1, 1)); err != nil || len(got) != 1 {
		t.Fatalf("%q %v", got, err)
	}
	must(t, old.signal(ctx, "a", "later"))
	// "signalled" was at the head of the line, to v0.6.0.
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 1}, time.Minute, 10)
	if want := []string{"first", "second", "begun after", "later"}; err != nil || !slices.Equal(names(got), want) {
		t.Fatalf("%q %v, want %q", names(got), err, want)
	}
	// A run waits a week for its timer, and the older program gets a signal
	// for it, works on it, and dies: it is claimed as its lease ends, and
	// not in a week.
	week := got[0]
	week.Owner, week.Wake, week.Since = "", now.Add(7*24*time.Hour), time.Time{}
	if _, err := s.Save(ctx, week); err != nil {
		t.Fatal(err)
	}
	must(t, old.signal(ctx, "a", "first"))
	taken, err := old.claim(ctx, 1, 1)
	if err != nil || len(taken) != 1 || taken[0]["id"] != "first" {
		t.Fatalf("%v %v", taken, err)
	}
	if _, err := old.save(ctx, taken[0], "s", "old", time.Now(), 1); err != nil {
		t.Fatal(err)
	}
	must(t, s.Renew(ctx, "a", "first", uint64(taken[0]["epoch"].(int64)), 0))
	if got, err := claim(ctx, s, "e", map[string]uint64{"a": 1}, time.Minute, 10); err != nil || !slices.Equal(names(got), []string{"first"}) {
		t.Fatalf("%q %v", names(got), err)
	}
}

// A program on v0.6.0 runs a saga whose effect has come under a limit, at a
// higher version: it is given none of its runs any more, whoever began them,
// and the one it is at the effect of holds a slot until it lets go.
func TestALimitBesideV060(t *testing.T) {
	ctx := t.Context()
	table := fmt.Sprintf("sagas_%d", tables.Add(1))
	db, old := db(), program060(t, db(), table)
	_, err := db.ExecContext(ctx, old.sql["schema"])
	must(t, err)
	now := time.Now()
	must(t, old.create(ctx, "a", "at it", "spends", 1, now.Add(-time.Hour)))
	must(t, old.create(ctx, "a", "waits", "spends", 1, now.Add(-time.Minute)))
	held, err := old.claim(ctx, 1, 1)
	if err != nil || len(held) != 1 || held[0]["id"] != "at it" {
		t.Fatalf("%v %v", held, err)
	}

	s := on(t, table)
	spec := saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 10, Sagas: map[string]uint64{"a": 2}, Limits: []saga.Limit{{Name: "one", Slots: 1}},
		Limited: map[string]map[string]string{"a": {"spends": "one"}}}
	ask := func() []saga.Record {
		t.Helper()
		got, err := s.Claim(ctx, spec)
		must(t, err)
		return got.Runs
	}
	// The run that waits is due, as v0.6.0 left it: it is for its engine to
	// have it wait for a slot.
	got := ask()
	if !slices.Equal(names(got), []string{"waits"}) || got[0].Limit != "" || got[0].SagaVersion != 2 {
		t.Fatalf("%+v", got)
	}
	r := got[0]
	r.Owner, r.Wake, r.Limit = "", time.Time{}, "one"
	_, err = s.Save(ctx, r)
	must(t, err)
	must(t, old.create(ctx, "a", "begun after", "spends", 1, now))
	must(t, old.create(ctx, "b", "another", "spends", 1, now))
	must(t, old.signal(ctx, "a", "waits"))
	if got, err := old.ids(old.claim(ctx, 1, 10)); err != nil || !slices.Equal(got, []string{"another"}) {
		t.Fatalf("v0.6.0 was given %q, %v", got, err)
	}
	got = ask() // the signal's, and the one that v0.6.0 began
	if !slices.Equal(names(got), []string{"waits", "begun after"}) || got[0].Limit != "" {
		t.Fatalf("%+v", got)
	}
	for _, r := range got {
		r.Owner, r.Wake, r.Limit, r.Seen = "", time.Time{}, "one", 1
		_, err := s.Save(ctx, r)
		must(t, err)
	}
	if got := ask(); len(got) != 0 {
		t.Fatalf("claimed %q, with v0.6.0 at the effect", names(got))
	}
	// v0.6.0 saves the run, and learns that it is a newer program's; as it
	// lets it go, the slot is free.
	version, err := old.save(ctx, held[0], "rests", "old", now, 0)
	if err != nil || version != 2 {
		t.Fatalf("version %d %v", version, err)
	}
	_, err = old.save(ctx, held[0], "rests", "", now, 0)
	must(t, err)
	got = ask()
	if !slices.Equal(names(got), []string{"waits", "at it"}) || got[0].Limit != "one" || got[1].Limit != "" {
		t.Fatalf("%+v", got)
	}
}

// A run that a program on v0.6.0 was at the effect of as the effect came under
// a limit, and then let go, waits for no slot, though that program knows of no
// limit to take off it.
func TestALimitLeftByV060(t *testing.T) {
	ctx := t.Context()
	table := fmt.Sprintf("sagas_%d", tables.Add(1))
	old := program060(t, db(), table)
	_, err := db().ExecContext(ctx, old.sql["schema"])
	must(t, err)
	for _, id := range []string{"ends", "waits"} {
		must(t, old.create(ctx, "a", id, "spends", 1, time.Now()))
	}
	held, err := old.claim(ctx, 1, 2)
	if err != nil || len(held) != 2 {
		t.Fatalf("%v %v", held, err)
	}
	s := on(t, table)
	spec := saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 10, Sagas: map[string]uint64{"a": 2},
		Limits:  []saga.Limit{{Name: "one", Slots: 1, Spacing: time.Hour}},
		Limited: map[string]map[string]string{"a": {"spends": "one"}}}
	limits := func(want string) {
		t.Helper()
		got, err := s.Claim(ctx, spec)
		if err != nil || len(got.Runs) != 0 || got.Again != 0 {
			t.Fatalf("claimed %q, again in %v: %v", names(got.Runs), got.Again, err)
		}
		for _, id := range []string{"ends", "waits"} {
			if r, _, err := s.Get(ctx, "a", id); err != nil || r.Limit != want {
				t.Fatalf("%s is under %q, want %q: %v", id, r.Limit, want, err)
			}
		}
	}
	limits("one")
	for _, r := range held {
		status := saga.Active
		if r["id"] == "ends" {
			status = saga.Done
		}
		must(t, old.leave(ctx, r, status))
	}
	limits("")
	// A signal has it go on as any run does, to a slot too, which is still
	// to be given.
	must(t, s.Signal(ctx, "a", "waits", saga.Signal{Event: "x"}))
	if r, _, err := s.Get(ctx, "a", "waits"); err != nil || r.Limit != "" {
		t.Fatalf("signalled, it is under %q: %v", r.Limit, err)
	}
	got, err := s.Claim(ctx, spec)
	if err != nil || len(got.Runs) != 1 || got.Runs[0].Limit != "" {
		t.Fatalf("%+v %v", got, err)
	}
	r := got.Runs[0]
	r.State, r.Owner, r.Limit, r.Seen, r.Wake = "spends", "", "one", 1, time.Time{}
	_, err = s.Save(ctx, r)
	must(t, err)
	if got, err = s.Claim(ctx, spec); err != nil || len(got.Runs) != 1 || got.Runs[0].Limit != "one" {
		t.Fatalf("%+v %v", got, err)
	}
}

// The statements of the README give a saga that came under a limit back to a
// program on v0.6.0.
func TestGoingBack(t *testing.T) {
	ctx := t.Context()
	table := fmt.Sprintf("sagas_%d", tables.Add(1))
	old := program060(t, db(), table)
	_, err := db().ExecContext(ctx, old.sql["schema"])
	must(t, err)
	s := on(t, table)
	spec := saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"a": 2}, Limits: []saga.Limit{{Name: "one", Slots: 1}},
		Limited: map[string]map[string]string{"a": {"spends": "one"}}}
	_, err = s.Claim(ctx, spec)
	must(t, err)
	must(t, old.create(ctx, "a", "begun by old", "spends", 1, time.Now()))
	for _, r := range []saga.Record{
		{Saga: "a", ID: "waits for a slot", State: "spends", SagaVersion: 2, Limit: "one", Since: time.Now()},
		{Saga: "a", ID: "waits for a signal", State: "rests", SagaVersion: 2},
		{Saga: "b", ID: "another saga", State: "rests", SagaVersion: 2, Wake: time.Now()},
	} {
		_, _, err := s.Create(ctx, r)
		must(t, err)
	}
	if got, err := old.ids(old.claim(ctx, 1, 10)); err != nil || len(got) != 0 {
		t.Fatalf("v0.6.0 was given %q, %v", got, err)
	}
	readme, err := os.ReadFile("../README.md")
	must(t, err)
	_, text, _ := strings.Cut(string(readme), "## Going back")
	_, text, _ = strings.Cut(text, "```sql\n")
	text, _, _ = strings.Cut(text, "```")
	stmts := strings.SplitAfter(strings.NewReplacer("braid_sagas", table, "'order'", "'a'").Replace(text), ";")
	for _, stmt := range stmts[:2] {
		n, err := db().ExecContext(ctx, stmt)
		must(t, err)
		if n, err := n.RowsAffected(); err != nil || n == 0 {
			t.Fatalf("%s: %d rows, %v", stmt, n, err)
		}
	}
	must(t, old.create(ctx, "a", "begun after", "spends", 1, time.Now()))
	if got, err := old.ids(old.claim(ctx, 1, 10)); err != nil || !slices.Equal(got, []string{"begun after", "begun by old", "waits for a slot"}) {
		t.Fatalf("v0.6.0 was given %q, %v", got, err)
	}
	must(t, old.signal(ctx, "a", "waits for a signal"))
	if got, err := old.ids(old.claim(ctx, 1, 10)); err != nil || !slices.Equal(got, []string{"waits for a signal"}) {
		t.Fatalf("v0.6.0 was given %q, %v", got, err)
	}
}

// The place a run had when a program on v0.6.0 saved or resumed it is not its
// place after that; one that such a program claims, or signals, keeps it, and
// waits for its slot as before.
func TestAPlaceLeftByV060(t *testing.T) {
	ctx := t.Context()
	table := fmt.Sprintf("sagas_%d", tables.Add(1))
	old := program060(t, db(), table)
	_, err := db().ExecContext(ctx, old.sql["schema"])
	must(t, err)
	s := on(t, table)
	now := time.Now()
	long := now.Add(-24 * time.Hour)
	limit := saga.Limit{Name: "one", Slots: 1}
	for _, r := range []saga.Record{
		{Saga: "a", ID: "let go", Wake: long, Since: long},
		{Saga: "a", ID: "signalled", Wake: long, Since: long},
		{Saga: "c", ID: "taken", SagaVersion: 1, State: "rests", Wake: long, Since: long},
		{Saga: "a", ID: "resumed", Wake: long, Since: long},
		{Saga: "a", ID: "dropped", Wake: long, Since: long},
		{Saga: "b", ID: "ready", Wake: now.Add(-time.Hour), Since: now.Add(-time.Hour)},
		{Saga: "b", ID: "waits", Limit: "one", Since: long},
	} {
		_, _, err := s.Create(ctx, r)
		must(t, err)
	}
	held, err := old.run(ctx, "claim", "old", `{"a": 1, "c": 1}`, time.Minute.Microseconds(), 10)
	if err != nil || len(held) != 5 {
		t.Fatalf("%v %v", held, err)
	}
	for _, r := range held {
		switch r["id"] {
		case "let go", "signalled", "taken":
			must(t, old.leave(ctx, r, saga.Active))
		case "resumed":
			must(t, old.leave(ctx, r, saga.Stuck))
			_, err := old.run(ctx, "resume", "a", "resumed")
			must(t, err)
		case "dropped":
			must(t, s.Renew(ctx, "a", "dropped", uint64(r["epoch"].(int64)), 0))
		}
	}
	// Nor when its saga is taken from such programs, or at the second signal.
	if _, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"c": 2}, Limits: []saga.Limit{limit},
		Limited: map[string]map[string]string{"c": {"spends": "one"}}}); err != nil {
		t.Fatal(err)
	}
	if r, _, err := s.Get(ctx, "c", "taken"); err != nil || r.SagaVersion != 2 || !r.Since.IsZero() {
		t.Fatalf("%+v %v", r, err)
	}
	must(t, s.Signal(ctx, "a", "let go", saga.Signal{Event: "x"}))
	signalled, _, err := s.Get(ctx, "a", "let go")
	must(t, err)
	time.Sleep(time.Millisecond)
	must(t, s.Signal(ctx, "a", "let go", saga.Signal{Event: "x"}))
	if r, _, err := s.Get(ctx, "a", "let go"); err != nil || !r.Since.Equal(signalled.Since) || r.Since.Before(now.Add(-time.Minute)) {
		t.Fatalf("%+v %v, signalled first at %v", r, err, signalled.Since)
	}
	must(t, old.signal(ctx, "a", "signalled"))
	must(t, old.signal(ctx, "b", "waits"))
	if r, _, err := s.Get(ctx, "b", "waits"); err != nil || r.Limit != "one" || !r.Since.Equal(long.Truncate(time.Microsecond)) {
		t.Fatalf("%+v %v", r, err)
	}
	got, err := claim(ctx, s, "e", map[string]uint64{"a": 1, "b": 1}, time.Minute, 10, limit)
	if want := []string{"dropped", "waits", "ready"}; err != nil || len(got) != 6 || !slices.Equal(names(got)[:3], want) {
		t.Fatalf("claimed %q %v, want %q first", names(got), err, want)
	}
	for _, r := range got[3:] {
		if r.Since.Before(now.Add(-time.Minute)) {
			t.Fatalf("%s has been ready since %v", r.ID, r.Since)
		}
		must(t, old.signal(ctx, "a", r.ID))
		if again, _, err := s.Get(ctx, "a", r.ID); err != nil || !again.Since.Equal(r.Since) {
			t.Fatalf("claimed as %+v, and signalled is %+v %v", r, again, err)
		}
	}
}

// Programs on v0.6.0 begin runs and work on them while programs of a newer
// version, which have the effect under a limit of one slot, come up beside
// them: none of those is given the slot while any other run is at the effect.
func TestALimitComesWhileV060Works(t *testing.T) {
	for range 3 {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		table := fmt.Sprintf("sagas_%d", tables.Add(1))
		db, old := db(), program060(t, db(), table)
		_, err := db.ExecContext(ctx, old.sql["schema"])
		must(t, err)
		s := on(t, table)
		var mu sync.Mutex
		var olds, news, slots int
		older := 3 // the goroutines of v0.6.0 at work
		at := func(n *int, by int) {
			mu.Lock()
			defer mu.Unlock()
			if *n += by; news > 0 && olds+news > 1 {
				t.Errorf("%d runs at the effect with the one slot given, %d of them v0.6.0's", olds+news, olds)
			}
		}
		// The last in line for a slot: one is given, however fast v0.6.0 is.
		_, _, err = s.Create(ctx, saga.Record{Saga: "a", ID: "last", State: "spends", SagaVersion: 1, Limit: "one", Priority: saga.Lowest})
		must(t, err)
		ended := func() bool {
			mu.Lock()
			defer mu.Unlock()
			return older == 0 && slots > 0
		}
		var wg sync.WaitGroup
		for p := range 3 {
			wg.Go(func() {
				defer func() {
					mu.Lock()
					defer mu.Unlock()
					older--
				}()
				for i := range 12 {
					must(t, old.create(ctx, "a", fmt.Sprintf("%d-%02d", p, i), "spends", 1, time.Now()))
					got, err := old.claim(ctx, 1, 1)
					must(t, err)
					for _, r := range got {
						at(&olds, 1)
						time.Sleep(time.Millisecond)
						at(&olds, -1)
						_, err := old.save(ctx, r, "rests", "", time.Time{}, 0)
						must(t, err)
					}
				}
			})
			wg.Go(func() {
				time.Sleep(5 * time.Millisecond)
				for !ended() {
					asked := time.Now()
					got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 2, Sagas: map[string]uint64{"a": 2},
						Limits: []saga.Limit{{Name: "one", Slots: 1}}, Limited: map[string]map[string]string{"a": {"spends": "one"}}})
					must(t, err)
					for _, r := range got.Runs {
						if r.Limit != "" {
							at(&news, 1)
							time.Sleep(time.Millisecond)
							at(&news, -1)
							r.Status = saga.Done
							mu.Lock()
							slots++
							mu.Unlock()
						}
						r.Owner, r.Wake = "", time.Time{}
						if r.Limit = ""; r.Status == saga.Active && r.State == "spends" {
							r.Limit = "one"
						}
						_, err := s.Save(ctx, r)
						must(t, err)
					}
					time.Sleep(10 * time.Since(asked)) // leaves the others the lock
				}
			})
		}
		wg.Wait()
	}
}

// names are the runs' IDs.
func names(runs []saga.Record) []string {
	var out []string
	for _, r := range runs {
		out = append(out, r.ID)
	}
	return out
}

// on returns the store in the tables of name, taken to this version.
func on(t *testing.T, name string) *postgres.Store {
	t.Helper()
	s, err := postgres.NewStore(db(), name)
	must(t, err)
	must(t, s.Migrate(t.Context()))
	return s
}

// must fails t unless err is nil.
func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
