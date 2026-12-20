package saga_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/proctest"
	"braid.services/saga"
)

// flaky is a store whose methods fail while their name is in failing.
type flaky struct {
	saga.Store
	mu      sync.Mutex
	failing map[string]error
	// onRelease, if set, runs once, just before a save that lets a run go.
	onRelease func()
	// onClaim, if set, runs once, after a Claim that took runs and before it
	// answers.
	onClaim func()
	// hang, if set, holds every Renew until it is closed, or its ctx ends.
	hang chan struct{}
	// slow, if set, is how long every Renew takes, unless its ctx ends first.
	slow time.Duration
	// late, if set, is how long after the store claimed runs Claim answers;
	// if its ctx ends first, it answers with the ctx's error, as a database
	// that committed the claim may.
	late time.Duration
	// behind, if set, is how far the leases Claim reports lag, as on a store
	// whose clock is behind.
	behind time.Duration
	// stall, if set, holds every Renew that extends a lease until it is
	// closed, whatever its ctx.
	stall chan struct{}
}

func (f *flaky) fail(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing == nil {
		f.failing = map[string]error{}
	}
	if err == nil {
		delete(f.failing, method)
		return
	}
	f.failing[method] = err
}

func (f *flaky) err(method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.failing[method]
}

func (f *flaky) Create(ctx context.Context, r saga.Record) (saga.Record, bool, error) {
	if err := f.err("Create"); err != nil {
		return saga.Record{}, false, err
	}
	return f.Store.Create(ctx, r)
}

func (f *flaky) Claim(ctx context.Context, c saga.ClaimSpec) (saga.Claimed, error) {
	if err := f.err("Claim"); err != nil {
		return saga.Claimed{}, err
	}
	got, err := f.Store.Claim(ctx, c)
	for i := range got.Runs {
		got.Runs[i].LeaseUntil = got.Runs[i].LeaseUntil.Add(-f.behind)
	}
	f.mu.Lock()
	late, hook := f.late, f.onClaim
	if len(got.Runs) > 0 {
		f.onClaim = nil
	}
	f.mu.Unlock()
	if hook != nil && len(got.Runs) > 0 {
		hook()
	}
	select {
	case <-time.After(late):
		return got, err
	case <-ctx.Done():
		return saga.Claimed{}, ctx.Err()
	}
}

func (f *flaky) Save(ctx context.Context, r saga.Record) (saga.Record, error) {
	if err := f.err("Save"); err != nil {
		return saga.Record{}, err
	}
	f.mu.Lock()
	hook := f.onRelease
	if r.Owner == "" {
		f.onRelease = nil
	}
	f.mu.Unlock()
	if hook != nil && r.Owner == "" {
		hook()
	}
	return f.Store.Save(ctx, r)
}

func (f *flaky) Renew(ctx context.Context, name, id string, epoch uint64, ttl time.Duration) error {
	f.mu.Lock()
	hang, stall := f.hang, f.stall
	f.mu.Unlock()
	if stall != nil && ttl > 0 {
		<-stall
	}
	if hang != nil {
		select {
		case <-hang:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	slow := f.slow
	f.mu.Unlock()
	if slow > 0 {
		select {
		case <-time.After(slow):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := f.err("Renew"); err != nil {
		return err
	}
	return f.Store.Renew(ctx, name, id, epoch, ttl)
}

func (f *flaky) Signal(ctx context.Context, name, id string, s saga.Signal) error {
	if err := f.err("Signal"); err != nil {
		return err
	}
	return f.Store.Signal(ctx, name, id, s)
}

func (f *flaky) Resume(ctx context.Context, name, id string) error {
	if err := f.err("Resume"); err != nil {
		return err
	}
	return f.Store.Resume(ctx, name, id)
}

func (f *flaky) Get(ctx context.Context, name, id string) (saga.Record, bool, error) {
	if err := f.err("Get"); err != nil {
		return saga.Record{}, false, err
	}
	return f.Store.Get(ctx, name, id)
}

// held is an effect that notes each run of it, and holds the first until its
// ctx ends; later ones fire next.
type held struct {
	mu     sync.Mutex
	keys   []string
	fences []uint64
	causes []error
}

func (h *held) effect(ctx context.Context, r *run) error {
	h.mu.Lock()
	h.keys, h.fences = append(h.keys, r.Key()), append(h.fences, r.Fence())
	n := len(h.keys)
	h.mu.Unlock()
	if n == 1 {
		<-ctx.Done()
		h.mu.Lock()
		h.causes = append(h.causes, context.Cause(ctx))
		h.mu.Unlock()
		return ctx.Err()
	}
	return step("first")(ctx, r)
}

func (h *held) seen() ([]string, []uint64, []error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.keys, h.fences, h.causes
}

func heldSaga(h *held) *saga.Definition[state, text] {
	return saga.Define[text]("held", twoSteps()...).Do(first, h.effect).Do(second, step("second"))
}

// An engine whose lease ran out, and was taken by another, has its effect's
// ctx ended, and saves nothing; the other runs the effect again, with the
// same key and a higher fence.
// Guards I02.
func TestALostLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		store := &flaky{Store: saga.Memory()}
		h := &held{}
		d := heldSaga(h)
		a := engine(t, c.Node("a"), store, d)
		begin(t, d, a, "1")
		synctest.Wait()

		// a cannot renew, as if cut off from the store; b starts, and takes
		// the run when a's lease ends.
		store.fail("Renew", errors.New("store unreachable"))
		began := time.Now()
		b := engine(t, c.Node("b"), store, d)
		s := wait(t, d, b, "1")
		if s.Status != saga.Done || s.Data.Value != "firstsecond" || time.Since(began) < 30*time.Second {
			t.Fatalf("%+v after %v", s, time.Since(began))
		}
		// a's effect ended with its lease, which it could not renew.
		keys, fences, causes := h.seen()
		if len(keys) != 2 || keys[0] != keys[1] || fences[0] != 1 || fences[1] != 2 || len(causes) != 1 || !errors.Is(causes[0], saga.ErrLost) {
			t.Fatalf("keys %v, fences %v, causes %v", keys, fences, causes)
		}
		store.fail("Renew", nil)
		time.Sleep(time.Minute)
		synctest.Wait()
		if s, _ := d.Get(t.Context(), a, "1"); s.Status != saga.Done || s.Data.Value != "firstsecond" {
			t.Fatalf("the old owner wrote: %+v", s)
		}
	})
}

// A node that stops lets its runs go, so another takes them at once; one
// that is killed leaves them to their leases.
func TestANodeThatStopsOrDies(t *testing.T) {
	for _, tc := range []struct {
		name    string
		end     func(c *proctest.Cluster)
		atLeast time.Duration
		atMost  time.Duration
	}{
		{"stops", func(c *proctest.Cluster) { c.Stop("a") }, 0, 2 * time.Second},
		{"is killed", func(c *proctest.Cluster) { c.Kill("a") }, 0, 31 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := proctest.New(t, "a", "b")
				store := saga.Memory()
				h := &held{}
				d := heldSaga(h)
				a := engine(t, c.Node("a"), store, d)
				begin(t, d, a, "1")
				synctest.Wait()

				b := engine(t, c.Node("b"), store, d)
				began := time.Now()
				tc.end(c)
				s := wait(t, d, b, "1")
				if took := time.Since(began); s.Status != saga.Done || took < tc.atLeast || took > tc.atMost {
					t.Fatalf("%+v after %v", s, took)
				}
				// a's engine may claim the run, let go by its work, once more
				// as a stops, and let it go again.
				if keys, fences, _ := h.seen(); len(keys) != 2 || keys[0] != keys[1] || fences[1] < 2 || fences[1] > 3 {
					t.Fatalf("keys %v, fences %v", keys, fences)
				}
			})
		})
	}
}

// A run claimed as its engine's node stops, when no process can work on it,
// is let go at once: the claim, which the store made, comes back though the
// engine was told to exit while it waited for the answer. The engine waits
// for that answer a second, then stops, and leaves the run to its lease,
// counted from the claim.
func TestAClaimAsTheNodeStops(t *testing.T) {
	for name, tc := range map[string]struct {
		late, stop, taken time.Duration
	}{
		"answered in time": {late: 500 * time.Millisecond, stop: 500 * time.Millisecond, taken: 0},
		"answered late":    {late: 5 * time.Second, stop: time.Second, taken: 30 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := proctest.New(t, "a", "b")
				store := &flaky{Store: saga.Memory(), late: tc.late}
				var claimed time.Time
				stopped := make(chan time.Duration, 1)
				store.onClaim = func() {
					claimed = time.Now()
					go func() {
						c.Stop("a")
						stopped <- time.Since(claimed)
					}()
				}
				d := saga.Define[text]("plain", twoSteps()...).Do(first, step("first")).Do(second, step("second"))
				begin(t, d, engine(t, c.Node("a"), store, d), "1")
				if took := <-stopped; took != tc.stop {
					t.Fatalf("a stopped in %v", took)
				}

				store.mu.Lock()
				store.late = 0
				store.mu.Unlock()
				s := wait(t, d, engine(t, c.Node("b"), store, d), "1")
				if took := time.Since(claimed); s.Status != saga.Done || s.Data.Value != "firstsecond" || took < tc.taken || took > tc.taken+2*time.Second {
					t.Fatalf("%+v after %v", s, took)
				}
				if r, _, _ := store.Get(t.Context(), "plain", "1"); r.Epoch != 2 {
					t.Fatalf("claimed %d times", r.Epoch)
				}
			})
		})
	}
}

func TestAStoreThatFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &flaky{Store: saga.Memory()}
		down := errors.New("store down")
		d := saga.Define[text]("flaky", twoSteps()...).Do(first, step("first")).Do(second, step("second")).AcceptSignal(evGo)
		e := engine(t, proctest.New(t, "a").Node("a"), store, d)
		ctx := t.Context()

		for _, method := range []string{"Create", "Get", "Signal", "Resume"} {
			store.fail(method, down)
		}
		if _, err := d.Begin(ctx, e, "1", wrapperspb.String("")); !errors.Is(err, down) {
			t.Fatalf("begin: %v", err)
		}
		if _, err := d.Get(ctx, e, "1"); !errors.Is(err, down) {
			t.Fatalf("get: %v", err)
		}
		if err := d.Notify(ctx, e, "1", evGo); !errors.Is(err, down) {
			t.Fatalf("signal: %v", err)
		}
		if err := d.Resume(ctx, e, "1"); !errors.Is(err, down) {
			t.Fatalf("resume: %v", err)
		}
		for _, method := range []string{"Create", "Get", "Signal", "Resume"} {
			store.fail(method, nil)
		}
		if err := d.Resume(ctx, e, "none"); !errors.Is(err, saga.ErrNoRun) {
			t.Fatalf("resume of no run: %v", err)
		}
		if _, err := d.Get(ctx, e, "none"); !errors.Is(err, saga.ErrNoRun) {
			t.Fatalf("get of no run: %v", err)
		}

		// A run begun while the store refuses claims and saves goes on once
		// it takes them, a tick later, not a lease: a save is asked again.
		synctest.Wait() // no claim of the engine's is under way
		store.fail("Claim", down)
		began := time.Now()
		begin(t, d, e, "1")
		time.Sleep(5 * time.Second)
		store.fail("Save", down) // before claims: a tick now may claim between the two
		store.fail("Claim", nil)
		time.Sleep(5 * time.Second)
		store.fail("Save", nil)
		s := wait(t, d, e, "1")
		if took := s.Updated.Sub(began); s.Status != saga.Done || s.Data.Value != "firstsecond" || took < 10*time.Second || took > 12*time.Second {
			t.Fatalf("%+v, %v after it began", s, took)
		}
	})
}

// A record its saga cannot read, though its version says it can, is stuck,
// with why, rather than dropped; a timer in a state the saga gives none is
// spent.
func TestARecordTheSagaCannotRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := saga.Define[text]("old", twoSteps()...).Do(first, step("first")).AcceptSignal(evGo)
		e, store := start(t, d)
		ctx := t.Context()
		now := time.Now()
		for _, r := range []saga.Record{
			{Saga: "old", ID: "state", State: "removed", Wake: now},
			{Saga: "old", ID: "data", State: "first", Data: []byte{0xff}, Wake: now},
			{Saga: "old", ID: "timer", State: "second", Visit: 1, Wake: now, Deadline: now},
		} {
			if _, _, err := store.Create(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		for id, why := range map[string]string{"state": `state "removed"`, "data": "decode"} {
			r, _, _ := store.Get(ctx, "old", id)
			if r.Status != saga.Stuck || !strings.Contains(r.Error, why) || r.Owner != "" || r.Epoch != 1 {
				t.Errorf("%s: %+v", id, r)
			}
			if _, err := d.Get(ctx, e, id); err == nil || !strings.Contains(err.Error(), why) {
				t.Errorf("get %s: %v", id, err)
			}
		}
		if r, _, _ := store.Get(ctx, "old", "timer"); r.Status != saga.Active || !r.Deadline.IsZero() || !r.Wake.IsZero() || r.Owner != "" {
			t.Fatalf("a deadline with no timer: %+v", r)
		}
	})
}

// An engine works only on runs its saga's version reaches: an older program
// leaves alone what a newer one began, signalled or worked on.
// Guards I05.
func TestVersions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "old", "new")
		store := saga.Memory()
		ctx := t.Context()
		var ranOn []string
		var mu sync.Mutex
		def := func(node string, version uint64) *saga.Definition[state, text] {
			return saga.Define[text]("orders", twoSteps()...).Version(version).
				Do(first, func(ctx context.Context, r *run) error {
					mu.Lock()
					ranOn = append(ranOn, r.ID()+" on "+node)
					mu.Unlock()
					return nil // it waits for a next
				}).
				AcceptSignal(evNext).AcceptSignal(evGo)
		}
		v1, v2 := def("old", 1), def("new", 2)
		old := engine(t, c.Node("old"), store, v1)

		// A run the old program began is the old engine's.
		begin(t, v1, old, "a")
		synctest.Wait()
		// A run of the old version that the new engine works on first is
		// the new version's from then on.
		if _, _, err := store.Create(ctx, saga.Record{Saga: "orders", ID: "c", SagaVersion: 1, State: "first", Visit: 1, Wake: time.Now()}); err != nil {
			t.Fatal(err)
		}
		// The new program signals it: from then on it is not.
		newer, err := saga.Start(c.Node("new"), saga.Config{Store: store, Poll: time.Hour}, v2)
		if err != nil {
			t.Fatal(err)
		}
		if err := v2.Notify(ctx, newer, "a", evNext); err != nil {
			t.Fatal(err)
		}
		// And a run the new program begins never is.
		begin(t, v2, newer, "b")
		time.Sleep(5 * time.Second) // the old engine ticks; the new one was nudged
		synctest.Wait()

		mu.Lock()
		defer mu.Unlock()
		if slices.Sort(ranOn); !slices.Equal(ranOn, []string{"a on old", "b on new", "c on new"}) {
			t.Fatalf("ran %v", ranOn)
		}
		for id, want := range map[string]state{"a": second, "b": first, "c": first} {
			r, _, _ := store.Get(ctx, "orders", id)
			if r.SagaVersion != 2 || r.State != string(want) || r.Owner != "" {
				t.Errorf("%s: %+v", id, r)
			}
		}
	})
}

// The effect of a visit runs before a signal that waited, or the timer,
// moves the run on.
// Guards I03.
func TestTheEffectRunsFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := []saga.Rule[state]{
			saga.Initial(first),
			saga.From(first).On(evGo).To(second),
			saga.From(second).On(evGo).To(done)}
		d := saga.Define[text]("first things", m...).
			Do(first, func(_ context.Context, r *run) error { r.Data.Value += "first "; return nil }).
			Do(second, func(_ context.Context, r *run) error { r.Data.Value += "second "; return nil }).
			AcceptSignal(evGo)
		store := saga.Memory()
		ctx := t.Context()
		// Two signals wait before any engine has seen the run.
		n := proctest.New(t, "a").Node("a")
		if _, _, err := store.Create(ctx, saga.Record{Saga: "first things", ID: "1", State: "first", Visit: 1, Wake: time.Now()}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := store.Signal(ctx, "first things", "1", saga.Signal{Event: evGo.Name()}); err != nil {
				t.Fatal(err)
			}
		}
		// And a timer overdue before any engine has seen the run.
		late := saga.Define[text]("late", saga.Initial(first), saga.From(first).On(evTimeout).To(timedOut)).
			Do(first, func(_ context.Context, r *run) error { r.Data.Value += "first"; return nil }).
			After(first, time.Second, evTimeout)
		if _, _, err := store.Create(ctx, saga.Record{Saga: "late", ID: "1", State: "first", Visit: 1, Wake: time.Now(), Deadline: time.Now().Add(-time.Minute)}); err != nil {
			t.Fatal(err)
		}
		e := engine(t, n, store, d, late)
		if s := wait(t, d, e, "1"); s.State != done || s.Data.Value != "first second " {
			t.Fatalf("%+v", s)
		}
		if s := wait(t, late, e, "1"); s.State != timedOut || s.Data.Value != "first" {
			t.Fatalf("%+v", s)
		}
	})
}

// A definition asks only an engine started with it, and writes nothing
// through another.
// Guards I09.
func TestAnEngineRunsOnlyItsSagas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := saga.Define[text]("held", twoSteps()...).AcceptSignal(evGo).Accept(evPaid, nil)
		e, store := start(t, d)
		ctx := t.Context()
		for name, other := range map[string]*saga.Definition[state, text]{
			"not started":  saga.Define[text]("other", twoSteps()...).AcceptSignal(evGo).Accept(evPaid, nil),
			"defined anew": saga.Define[text]("held", twoSteps()...).AcceptSignal(evGo).Accept(evPaid, nil),
		} {
			_, begun := other.Begin(ctx, e, "1", wrapperspb.String(""))
			_, got := other.Get(ctx, e, "1")
			_, waited := other.Wait(ctx, e, "1")
			for what, err := range map[string]error{
				"Begin": begun, "Get": got, "Wait": waited,
				"Signal": other.Signal(ctx, e, "1", evPaid, wrapperspb.String("")),
				"Notify": other.Notify(ctx, e, "1", evGo),
				"Resume": other.Resume(ctx, e, "1"),
			} {
				if !errors.Is(err, saga.ErrNotStarted) {
					t.Errorf("%s: %s: %v", name, what, err)
				}
			}
		}
		for _, name := range []string{"held", "other"} {
			if rs, err := store.List(ctx, name); err != nil || len(rs) != 0 {
				t.Fatalf("%s: %v %v", name, rs, err)
			}
		}
	})
}

// Data that does not encode fails the effect, or drops the signal, that
// wrote it.
// Guards I03, I05.
func TestDataThatDoesNotEncode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := saga.Define[text]("bad", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				if r.ID() == "effect" {
					r.Data.Value = "\xff"
				}
				return r.Fire(evNext)
			}).
			Accept(evPaid, func(data text, p *wrapperspb.StringValue) { data.Value = "\xff" }).
			AcceptSignal(evGo)
		e, _ := start(t, d)
		ctx := t.Context()

		begin(t, d, e, "effect")
		if s := wait(t, d, e, "effect"); s.Status != saga.Stuck || !strings.Contains(s.Error, "encode") || s.State != first {
			t.Fatalf("%+v", s)
		}
		if _, err := d.Begin(ctx, e, "begin", wrapperspb.String("\xff")); err == nil {
			t.Fatal("began with data that does not encode")
		}
		for _, id := range []string{"", "\xff", "a\x00"} {
			if _, err := d.Begin(ctx, e, id, wrapperspb.String("")); err == nil {
				t.Fatalf("began with the id %q", id)
			}
		}

		begin(t, d, e, "signal")
		if err := d.Signal(ctx, e, "signal", evPaid, wrapperspb.String("\xff")); err == nil || !strings.Contains(err.Error(), "encode") {
			t.Fatalf("a payload that does not encode: %v", err)
		}
		if err := d.Notify(ctx, e, "signal", evNext); err == nil || !strings.Contains(err.Error(), "not one it accepts") {
			t.Fatalf("an event it does not accept: %v", err)
		}
		if _, err := d.Wait(bounded(t), e, "none"); !errors.Is(err, saga.ErrNoRun) {
			t.Fatalf("wait for no run: %v", err)
		}
		if err := d.Signal(ctx, e, "signal", evPaid, wrapperspb.String("42")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s, _ := d.Get(ctx, e, "signal"); s.State != second || s.Data.Value != "" { // dropped: it stays
			t.Fatalf("%+v", s)
		}
		if err := d.Notify(ctx, e, "signal", evGo); err != nil {
			t.Fatal(err)
		}
		if s := wait(t, d, e, "signal"); s.State != done {
			t.Fatalf("%+v", s)
		}
	})
}

func TestConcurrencyAndWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var running, most int
		d := saga.Define[text]("slow", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				mu.Lock()
				running++
				most = max(most, running)
				mu.Unlock()
				defer func() {
					mu.Lock()
					running--
					mu.Unlock()
				}()
				time.Sleep(time.Second)
				return r.Fire(evNext)
			}).
			Do(second, step("second"))
		n := proctest.New(t, "a").Node("a")
		e, err := saga.Start(n, saga.Config{Store: saga.Memory(), Concurrency: 2, Name: "sagas", Poll: 100 * time.Millisecond, Lease: time.Minute}, d)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := n.Whereis("sagas"); !ok {
			t.Fatal("the engine is not registered under its name")
		}
		for _, id := range []string{"1", "2", "3", "4"} {
			begin(t, d, e, id)
		}
		// A wait that gives up says where the run was.
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		if s, err := d.Wait(ctx, e, "4"); !errors.Is(err, context.DeadlineExceeded) || s.Status != saga.Active {
			t.Fatalf("%+v %v", s, err)
		}
		for _, id := range []string{"1", "2", "3", "4"} {
			if s := wait(t, d, e, id); s.Status != saga.Done {
				t.Fatalf("%s: %+v", id, s)
			}
		}
		synctest.Wait()
		if most != 2 {
			t.Fatalf("%d ran at once", most)
		}
		// The processes of runs are labelled by their saga, and gone once it waits.
		for _, p := range n.Processes() {
			if strings.HasPrefix(p.Label, "saga:") {
				t.Fatalf("a run's process outlived its work: %+v", p)
			}
		}
	})
}

// Guards I09.
func TestStartRefuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		ok := func() *saga.Definition[state, text] { return saga.Define[text]("ok", twoSteps()...) }
		noInitial := []saga.Rule[state]{saga.From(first).On(evNext).To(done)}
		evPing := saga.NewEvent[saga.Unit]("ping")

		cases := map[string]struct {
			cfg   saga.Config
			sagas []saga.Saga
		}{
			"Config.Store is required":        {saga.Config{}, nil},
			"must not be negative":            {saga.Config{Store: saga.Memory(), Poll: -1}, nil},
			"Poll and Concurrency must not":   {saga.Config{Store: saga.Memory(), Concurrency: -1}, nil},
			"Attempts n >= 0":                 {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().Do(first, step(""), saga.Attempts(-1))}},
			"Lease is at least a millisecond": {saga.Config{Store: saga.Memory(), Lease: time.Microsecond}, nil},
			`two sagas named "ok"`:            {saga.Config{Store: saga.Memory()}, []saga.Saga{ok(), ok()}},
			"needs a name":                    {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("", twoSteps()...)}},
			"no Initial state":                {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("x", noInitial...)}},
			"which is not a state":            {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().Do("nowhere", step(""))}},
			"an effect for done, which ends":  {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().Do(done, step(""))}},
			"two effects for first":           {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().Do(first, step("")).Do(first, step(""))}},
			"Backoff needs":                   {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().Do(first, step(""), saga.Backoff(time.Second, time.Millisecond))}},
			"a timer for failed, which ends":  {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().After(failed, time.Second, evTimeout)}},
			"one timer a state":               {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().After(second, time.Second, evTimeout).After(second, time.Second, evTimeout)}},
			"of a positive duration":          {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().After(second, 0, evTimeout)}},
			`event "go" accepted twice`:       {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().AcceptSignal(evGo).AcceptSignal(evGo)}},
			"two states print as":             {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("x", printsAlike()...)}},
			"proc: name already registered":   {saga.Config{Store: saga.Memory(), Name: "taken"}, nil},

			"two Initial states, first and second": {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("x", append(twoSteps(), saga.Initial(second))...)}},
			"Initial first given twice":            {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("x", append(twoSteps(), saga.Initial(first))...)}},
			"the Initial state first has no transition out": {saga.Config{Store: saga.Memory()},
				[]saga.Saga{saga.Define[text]("x", saga.Initial(first), saga.From(first).On(evGo).Stay())}},
			"no transition reaches second from the Initial state first": {saga.Config{Store: saga.Memory()},
				[]saga.Saga{saga.Define[text]("x", saga.Initial(first), saga.From(first).On(evNext).To(done), saga.From(second).On(evNext).To(done))}},
			`two transitions from first on "next"`: {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("x", append(twoSteps(), saga.From(first).On(evNext).To(done))...)}},
			`event "next" carries struct {} in one transition and *wrapperspb.StringValue in another`: {saga.Config{Store: saga.Memory()},
				[]saga.Saga{saga.Define[text]("x", append(twoSteps(), saga.From(done).On(saga.NewEvent[*wrapperspb.StringValue]("next")).To(first))...)}},
			`saga "\x00": a name is UTF-8 with no NUL`:                                 {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("\x00", twoSteps()...)}},
			`saga bad: the state "\xff" does not print as UTF-8 with no NUL`:           {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("bad", append(twoSteps(), saga.From(second).On(evGo).To("\xff"))...)}},
			`a transition from second on "\x00", a name that is not UTF-8 with no NUL`: {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("x", append(twoSteps(), saga.From(second).On(saga.NewEvent[saga.Unit]("\x00")).To(done))...)}},
			"a transition from first on an event with no name":                         {saga.Config{Store: saga.Memory()}, []saga.Saga{saga.Define[text]("x", append(twoSteps(), saga.From(first).On(saga.Event[saga.Unit]{}).To(done))...)}},
			`it accepts "ping", with a struct {} payload, which no transition takes`:   {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().AcceptSignal(evPing)}},
			`a timer fires "ping"`:      {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().After(second, time.Second, evPing)}},
			`Otherwise fires "ping"`:    {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().Do(first, step(""), saga.Otherwise(evPing))}},
			`it accepts "paid", with a`: {saga.Config{Store: saga.Memory()}, []saga.Saga{ok().AcceptSignal(saga.NewEvent[saga.Unit]("paid"))}},
		}
		if _, err := n.Spawn(func(p *proc.Process[text]) error { _, err := p.Receive(); return err }, proc.WithName("taken")); err != nil {
			t.Fatal(err)
		}
		if _, err := saga.Start(n, saga.Config{Store: saga.Memory(), Lease: time.Millisecond, Name: "shortest"}); err != nil {
			t.Errorf("a lease of a millisecond: %v", err)
		}
		for want, tc := range cases {
			if _, err := saga.Start(n, tc.cfg, tc.sagas...); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("want %q, got %v", want, err)
			}
		}
		// A rule with no event leaves the rules after it read.
		noName := append([]saga.Rule[state]{saga.From(first).On(saga.Event[saga.Unit]{}).To(done)}, twoSteps()...)
		if _, err := saga.Start(n, saga.Config{Store: saga.Memory()}, saga.Define[text]("x", noName...)); err == nil || strings.Contains(err.Error(), "Initial") {
			t.Errorf("a rule with no event, first: %v", err)
		}
		// An engine given no name is "saga".
		engine(t, n, saga.Memory())
		if _, err := saga.Start(n, saga.Config{Store: saga.Memory(), Name: "saga"}); !errors.Is(err, proc.ErrNameTaken) {
			t.Errorf("a second engine named saga: %v", err)
		}
	})
}

// alike is a state type two of whose values print the same.
type alike struct{ n int }

func (alike) String() string { return "same" }

func printsAlike() []saga.Rule[alike] {
	return []saga.Rule[alike]{saga.Initial(alike{1}), saga.From(alike{1}).On(evNext).To(alike{2})}
}

// A signal that comes while an effect waits for its next attempt is looked
// at, and the effect is not run before its time.
// Guards I04, I05.
func TestASignalDoesNotCutABackoffShort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var tries atomic.Int32
		d := saga.Define[text]("backoff", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				if tries.Add(1) == 1 {
					return errors.New("busy")
				}
				return r.Fire(evNext)
			}, saga.Backoff(time.Minute, time.Minute)).
			AcceptSignal(evGo)
		e, store := start(t, d)
		began := time.Now()
		begin(t, d, e, "1")
		synctest.Wait()
		for range 3 { // first does not take a go: they wait
			if err := d.Notify(t.Context(), e, "1", evGo); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
			synctest.Wait()
		}
		r, _, _ := store.Get(t.Context(), "backoff", "1")
		if tries.Load() != 1 || r.Attempts != 1 || len(r.Inbox) != 3 || r.Seen != r.Inbox[2].Seq || !r.Wake.Equal(began.Add(time.Minute)) {
			t.Fatalf("%d tries, %+v", tries.Load(), r)
		}
		// Then the attempt, and second takes the first go.
		s := wait(t, d, e, "1")
		if s.State != done || tries.Load() != 2 || s.Updated.Sub(began) != time.Minute {
			t.Fatalf("%+v after %v, %d tries", s, s.Updated.Sub(began), tries.Load())
		}
	})
}

// claimLog is a store that notes when it is asked to claim.
type claimLog struct {
	saga.Store
	mu sync.Mutex
	at []time.Time
}

func (c *claimLog) Claim(ctx context.Context, spec saga.ClaimSpec) (saga.Claimed, error) {
	c.mu.Lock()
	c.at = append(c.at, time.Now())
	c.mu.Unlock()
	return c.Store.Claim(ctx, spec)
}

// since is when the store was asked to claim from t on, as times after t.
func (c *claimLog) since(t time.Time) []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []time.Duration
	for _, at := range c.at {
		if !at.Before(t) {
			out = append(out, at.Sub(t))
		}
	}
	return out
}

// An engine asks the store for a run it let go at the run's wake, by its
// own clock, and not before: a store whose clock runs ahead is not asked
// for it again and again. An engine that is full asks as soon as a run's
// work ends.
// Guards I05.
func TestAnEngineClaimsWhenARunIsDue(t *testing.T) {
	t.Run("at a wake", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var tries atomic.Int32
			d := saga.Define[text]("wake", twoSteps()...).
				Do(first, func(ctx context.Context, r *run) error {
					if tries.Add(1) == 1 {
						return errors.New("busy")
					}
					return r.Fire(evNext)
				}, saga.Backoff(500*time.Millisecond, time.Second)).
				Do(second, step("second"))
			store := &claimLog{Store: saga.Memory()}
			e, err := saga.Start(proctest.New(t, "a").Node("a"), saga.Config{Store: store, Poll: time.Minute}, d)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second) // past the engine's first claim
			began := time.Now()
			begin(t, d, e, "1") // nudges the engine
			if s := wait(t, d, e, "1"); s.State != done {
				t.Fatalf("%+v", s)
			}
			if at := store.since(began); len(at) != 2 || at[0] != 0 || at[1] != 500*time.Millisecond {
				t.Fatalf("claims at %v", at)
			}
		})
	})
	t.Run("at a timer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := saga.Define[text]("timer", append(oneStep(), saga.From(first).On(evTimeout).To(timedOut))...).
				After(first, 500*time.Millisecond, evTimeout)
			store := &claimLog{Store: saga.Memory()}
			e, err := saga.Start(proctest.New(t, "a").Node("a"), saga.Config{Store: store, Poll: time.Minute}, d)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second) // past the engine's first claim
			began := time.Now()
			begin(t, d, e, "1")
			if s := wait(t, d, e, "1"); s.State != timedOut {
				t.Fatalf("%+v", s)
			}
			if at := store.since(began); len(at) < 2 || at[0] != 0 || at[1] != 500*time.Millisecond {
				t.Fatalf("claims at %v", at)
			}
		})
	})
	t.Run("when full", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := saga.Define[text]("full", twoSteps()...).
				Do(first, func(ctx context.Context, r *run) error {
					time.Sleep(time.Second)
					return r.Fire(evNext)
				}).
				Do(second, step("second"))
			store := &claimLog{Store: saga.Memory()}
			e, err := saga.Start(proctest.New(t, "a").Node("a"), saga.Config{Store: store, Poll: time.Minute, Concurrency: 1}, d)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second) // past the engine's first claim
			began := time.Now()
			begin(t, d, e, "1")
			synctest.Wait()     // the engine works on 1: it is full
			begin(t, d, e, "2") // a nudge it asks the store nothing for
			if s := wait(t, d, e, "2"); s.State != done || s.Updated.Sub(began) != 2*time.Second {
				t.Fatalf("%+v, %v after it began", s, s.Updated.Sub(began))
			}
			// At 1's begin, as 1's work ends, and as 2's does.
			if at := store.since(began); len(at) != 3 || at[0] != 0 || at[1] != time.Second || at[2] != 2*time.Second {
				t.Fatalf("claims at %v", at)
			}
		})
	})
	t.Run("not for a run that waits for a signal", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := saga.Define[text]("signal", twoSteps()...).AcceptSignal(evNext).Do(second, step("second"))
			store := &claimLog{Store: saga.Memory()}
			e, err := saga.Start(proctest.New(t, "a").Node("a"), saga.Config{Store: store, Poll: time.Minute}, d)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second) // past the engine's first claim
			began := time.Now()
			begin(t, d, e, "1") // claimed, and let go to wait for a next
			synctest.Wait()
			if at := store.since(began); len(at) != 1 || at[0] != 0 {
				t.Fatalf("claims at %v", at)
			}
		})
	})
	t.Run("not for a run that ends with a signal unseen", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sent := make(chan struct{})
			d := saga.Define[text]("ends", twoSteps()...).
				Do(first, func(ctx context.Context, r *run) error { <-sent; return r.Fire(evNext) }).
				Do(second, step("second")).
				AcceptSignal(evGo)
			store := &claimLog{Store: saga.Memory()}
			e, err := saga.Start(proctest.New(t, "a").Node("a"), saga.Config{Store: store, Poll: time.Minute}, d)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second) // past the engine's first claim
			began := time.Now()
			begin(t, d, e, "1")
			time.Sleep(time.Second)
			if err := d.Notify(t.Context(), e, "1", evGo); err != nil { // a nudge, as the run is at work
				t.Fatal(err)
			}
			time.Sleep(time.Second)
			close(sent) // second's effect ends the run before it looks at the go
			synctest.Wait()
			if s, _ := d.Get(t.Context(), e, "1"); s.State != done {
				t.Fatalf("%+v", s)
			}
			if at := store.since(began); len(at) != 2 || at[0] != 0 || at[1] != time.Second {
				t.Fatalf("claims at %v", at)
			}
		})
	})
	t.Run("not for a run lost as it is let go", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			log := &claimLog{Store: saga.Memory()}
			store := &flaky{Store: log}
			d := saga.Define[text]("lost", twoSteps()...).
				Do(first, func(context.Context, *run) error {
					store.fail("Save", saga.ErrLost) // the release's save
					return errors.New("busy")
				}, saga.Backoff(500*time.Millisecond, 500*time.Millisecond))
			e, err := saga.Start(proctest.New(t, "a").Node("a"), saga.Config{Store: store, Poll: time.Minute}, d)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second) // past the engine's first claim
			began := time.Now()
			begin(t, d, e, "1")
			time.Sleep(10 * time.Second)
			synctest.Wait()
			if at := log.since(began); len(at) != 1 || at[0] != 0 {
				t.Fatalf("claims at %v", at)
			}
		})
	})
}

// A signal whose apply panics is dropped, and the run goes on as it was:
// its timer still fires.
func TestASignalWhoseApplyPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := []saga.Rule[state]{
			saga.Initial(first),
			saga.From(first).On(evPaid).To(done),
			saga.From(first).On(evTimeout).To(timedOut)}
		d := saga.Define[text]("panics", m...).
			Accept(evPaid, func(text, *wrapperspb.StringValue) { panic("apply") }).
			After(first, time.Minute, evTimeout)
		var log logs
		c := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, "a")
		store := saga.Memory()
		e := engine(t, c.Node("a"), store, d)
		ctx := t.Context()

		began := time.Now()
		begin(t, d, e, "1")
		if err := d.Signal(ctx, e, "1", evPaid, wrapperspb.String("1")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if r, _, _ := store.Get(ctx, "panics", "1"); r.State != "first" || len(r.Inbox) != 0 || r.Status != saga.Active || r.Owner != "" {
			t.Fatalf("after a signal whose apply panics: %+v", r)
		}
		if n := log.count("saga: signal dropped"); n != 1 {
			t.Fatalf("%d warnings:\n%s", n, log.buf.String())
		}
		if s := wait(t, d, e, "1"); s.State != timedOut || s.Updated.Sub(began) > time.Minute+5*time.Second {
			t.Fatalf("%+v, %v after it began", s, s.Updated.Sub(began))
		}
	})
}

// A run whose effects take longer than a lease stays its engine's: the
// lease is renewed, and a save in between does not undo that.
func TestALongEffectKeepsItsLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		store := saga.Memory()
		var mu sync.Mutex
		var fences []uint64
		slow := func(ctx context.Context, r *run) error {
			mu.Lock()
			fences = append(fences, r.Fence())
			mu.Unlock()
			time.Sleep(45 * time.Second) // a lease is 30s
			return r.Fire(evNext)
		}
		d := saga.Define[text]("slow", twoSteps()...).Do(first, slow).Do(second, slow)
		a := engine(t, c.Node("a"), store, d)
		engine(t, c.Node("b"), store, d) // it asks for work every second
		begin(t, d, a, "1")
		if s := wait(t, d, a, "1"); s.Status != saga.Done {
			t.Fatalf("%+v", s)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(fences) != 2 || fences[0] != 1 || fences[1] != 1 {
			t.Fatalf("the run changed hands: fences %v", fences)
		}
	})
}

// A signal that comes just as its run is let go is not left for the next
// tick.
// Guards I05.
func TestASignalAsTheRunIsLetGo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &flaky{Store: saga.Memory()}
		d := saga.Define[text]("race", twoSteps()...).AcceptSignal(evNext)
		n := proctest.New(t, "a").Node("a")
		e, err := saga.Start(n, saga.Config{Store: store, Poll: time.Hour}, d)
		if err != nil {
			t.Fatal(err)
		}
		store.onRelease = func() {
			if err := store.Store.Signal(t.Context(), "race", "1", saga.Signal{Event: evNext.Name()}); err != nil {
				t.Error(err)
			}
		}
		began := time.Now()
		begin(t, d, e, "1")
		synctest.Wait()
		if s, _ := d.Get(t.Context(), e, "1"); s.State != second || time.Since(began) != 0 {
			t.Fatalf("%+v after %v", s, time.Since(began))
		}
	})
}

// A store whose Renew never answers is one that failed: the effect's ctx
// ends before the lease does.
// Guards I02.
func TestARenewThatHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &flaky{Store: saga.Memory(), hang: make(chan struct{})}
		h := &held{}
		d := heldSaga(h)
		e := engine(t, proctest.New(t, "a").Node("a"), store, d)
		began := time.Now()
		begin(t, d, e, "1")
		time.Sleep(25 * time.Second) // a lease is 30s
		synctest.Wait()
		if _, _, causes := h.seen(); len(causes) != 1 || !errors.Is(causes[0], saga.ErrLost) {
			t.Fatalf("after %v: causes %v", time.Since(began), causes)
		}
		close(store.hang)
		store.mu.Lock()
		store.hang = nil
		store.mu.Unlock()
		if s := wait(t, d, e, "1"); s.Status != saga.Done {
			t.Fatalf("%+v", s)
		}
	})
}

// An engine that cannot renew gives the run up a quarter of its lease
// before the lease ends, counted from before it asked for the claim, and not
// before: whether its renewals fail slowly, or at once after a claim that
// answered late. It gives the run up at once when the store says the run is
// another's.
// Guards I02.
func TestTheLeaseIsGivenUpAQuarterBeforeItEnds(t *testing.T) {
	unreachable := errors.New("store unreachable")
	for name, tc := range map[string]struct {
		slow, late time.Duration
		err        error
		from       time.Duration // when renewals start to fail, from the claim
		by         time.Duration // when the effect's ctx ends, from the claim
	}{
		"slow renewals":     {slow: 7*time.Second + 400*time.Millisecond, err: unreachable, by: 22500 * time.Millisecond},
		"a late claim":      {late: 6 * time.Second, err: unreachable, by: 22500 * time.Millisecond},
		"another's":         {err: saga.ErrLost, by: 7500 * time.Millisecond},
		"after one renewal": {err: unreachable, from: 8 * time.Second, by: 30 * time.Second}, // renewed at 7.5s
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &flaky{Store: saga.Memory(), slow: tc.slow}
				if tc.from == 0 {
					store.fail("Renew", tc.err)
				}
				h := &held{}
				d := heldSaga(h)
				e := engine(t, proctest.New(t, "a").Node("a"), store, d)
				synctest.Wait() // the engine has claimed nothing: the next claim is the run's
				store.mu.Lock()
				store.late = tc.late
				store.mu.Unlock()
				begin(t, d, e, "1")
				if tc.from > 0 {
					time.Sleep(tc.from)
					store.fail("Renew", tc.err)
				}
				time.Sleep(tc.by - tc.from - time.Second)
				synctest.Wait()
				if _, _, causes := h.seen(); len(causes) != 0 {
					t.Fatalf("given up early: %v", causes)
				}
				time.Sleep(2 * time.Second)
				synctest.Wait()
				if _, _, causes := h.seen(); len(causes) != 1 || !errors.Is(causes[0], saga.ErrLost) {
					t.Fatalf("causes %v", causes)
				}
				store.fail("Renew", nil)
				if s := wait(t, d, e, "1"); s.Status != saga.Done {
					t.Fatalf("%+v", s)
				}
			})
		})
	}
}

// An engine keeps a run whose claim answered after half its lease had gone,
// one whose store was unreachable for a while, since a renewal that failed
// is tried again soon, and one whose store reports a lease end by a clock
// behind its own, since it counts by its own.
func TestTheLeaseIsKept(t *testing.T) {
	for name, tc := range map[string]struct {
		late, down, behind time.Duration
	}{
		"a claim, past half its lease": {late: 16 * time.Second},
		"a store down for a while":     {down: 16 * time.Second},
		"a store's clock behind":       {behind: time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &flaky{Store: saga.Memory(), behind: tc.behind}
				h := &held{}
				d := heldSaga(h)
				e := engine(t, proctest.New(t, "a").Node("a"), store, d)
				synctest.Wait()
				store.mu.Lock()
				store.late = tc.late
				store.mu.Unlock()
				store.fail("Renew", errors.New("store unreachable"))
				begin(t, d, e, "1")
				time.Sleep(tc.down)
				store.fail("Renew", nil)
				time.Sleep(2 * time.Minute)
				synctest.Wait()
				if _, _, causes := h.seen(); len(causes) != 0 {
					t.Fatalf("given up: %v", causes)
				}
			})
		})
	}
}

// logs is a log a node writes to, and its tests read.
type logs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logs) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(b)
}

func (l *logs) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.buf.String(), s)
}

// A renewal that fails is logged once until one gets through, and one cut
// short by the end of the work is not logged at all.
func TestRenewalWarnings(t *testing.T) {
	for name, tc := range map[string]struct {
		hang     bool          // renewals hang, and the node stops while the first does
		after    time.Duration // when the log is read, from the claim
		warnings int
	}{
		"failing":                {after: 20 * time.Second, warnings: 1}, // from 7.5s, a sixteenth of the lease apart
		"stopped while it hangs": {hang: true, after: 10 * time.Second},  // from 7.5s, until 15s
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &flaky{Store: saga.Memory()}
				if tc.hang {
					store.hang = make(chan struct{}) // in the bubble, which waits on it
				} else {
					store.fail("Renew", errors.New("store unreachable"))
				}
				var log logs
				c := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, "a")
				d := heldSaga(&held{})
				e := engine(t, c.Node("a"), store, d)
				begin(t, d, e, "1")
				time.Sleep(tc.after)
				if tc.hang {
					if err := c.Node("a").Stop(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				if n := log.count("saga: renew"); n != tc.warnings {
					t.Fatalf("%d warnings:\n%s", n, log.buf.String())
				}
			})
		})
	}
}

// A claim the store fails is logged, and asked again at the next tick.
func TestAClaimThatFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &flaky{Store: saga.Memory()}
		store.fail("Claim", errors.New("store unreachable"))
		var log logs
		c := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, "a")
		d := saga.Define[text]("claims", twoSteps()...).Do(first, step("first")).Do(second, step("second"))
		e := engine(t, c.Node("a"), store, d)
		begin(t, d, e, "1")
		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()
		if n := log.count("saga: claim"); n < 3 {
			t.Fatalf("%d warnings:\n%s", n, log.buf.String())
		}
		store.fail("Claim", nil)
		if s := wait(t, d, e, "1"); s.State != done {
			t.Fatalf("%+v", s)
		}
	})
}

// A save the store refuses as another owner's ends the work on the run; one
// it fails is asked again until the engine is told to stop.
func TestASaveThatIsRefusedOrFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log logs
		c := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, "a")
		store := &flaky{Store: saga.Memory()}
		var runs, seconds atomic.Int32
		d := saga.Define[text]("saves", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error { runs.Add(1); return step("first")(ctx, r) }).
			Do(second, func(ctx context.Context, r *run) error { seconds.Add(1); return step("second")(ctx, r) })
		e := engine(t, c.Node("a"), store, d)

		store.fail("Save", saga.ErrLost)
		begin(t, d, e, "lost")
		synctest.Wait()
		if s, _ := d.Get(t.Context(), e, "lost"); s.State != first || runs.Load() != 1 || seconds.Load() != 0 {
			t.Fatalf("%+v after %d runs of first, %d of second", s, runs.Load(), seconds.Load())
		}
		// The lease runs out, and the run is done over.
		store.fail("Save", nil)
		if s := wait(t, d, e, "lost"); s.Status != saga.Done || runs.Load() != 2 || seconds.Load() != 1 {
			t.Fatalf("%+v after %d runs of first, %d of second", s, runs.Load(), seconds.Load())
		}

		store.fail("Save", errors.New("store down"))
		begin(t, d, e, "down")
		time.Sleep(3500 * time.Millisecond) // between two asks, which are a second apart
		if n := log.count("saga: save"); n < 3 {
			t.Fatalf("%d warnings:\n%s", n, log.buf.String())
		}
		c.Stop("a")
		if s, _ := d.Get(t.Context(), e, "down"); s.State != first || s.Status != saga.Active {
			t.Fatalf("%+v", s)
		}
	})
}

// A run a newer program signals while an older engine works on it is let
// go, its signal untouched, for the newer program's engine.
// Guards I03, I07.
func TestANewerSignalDuringWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "old", "new")
		store := saga.Memory()
		ctx := t.Context()
		evApproved := saga.NewEvent[saga.Unit]("approved")
		machine := func(approved bool) []saga.Rule[state] {
			rules := []saga.Rule[state]{saga.Initial(first), saga.From(first).On(evNext).To(second), saga.From(second).On(evGo).To(done)}
			if approved {
				rules = append(rules, saga.From(second).On(evApproved).To(done))
			}
			return rules
		}
		slow := func(ctx context.Context, r *run) error {
			time.Sleep(2 * time.Second)
			return r.Fire(evNext)
		}
		// second has an effect too, so the old engine saves before it, and
		// learns there that the run is no longer its own.
		var ranSecond []string
		var mu sync.Mutex
		waits := func(on string) saga.Effect[state, text] {
			return func(context.Context, *run) error {
				mu.Lock()
				defer mu.Unlock()
				ranSecond = append(ranSecond, on)
				return nil
			}
		}
		v1 := saga.Define[text]("approvals", machine(false)...).Version(1).Do(first, slow).Do(second, waits("old")).AcceptSignal(evGo)
		v2 := saga.Define[text]("approvals", machine(true)...).Version(2).Do(first, slow).Do(second, waits("new")).AcceptSignal(evGo).AcceptSignal(evApproved)
		old := engine(t, c.Node("old"), store, v1)
		began := time.Now()
		begin(t, v1, old, "1")
		synctest.Wait() // the old engine is in its effect
		newer := engine(t, c.Node("new"), store, v2)
		if err := v2.Notify(ctx, newer, "1", evApproved); err != nil {
			t.Fatal(err)
		}
		s := wait(t, v2, newer, "1")
		r, _, _ := store.Get(ctx, "approvals", "1")
		mu.Lock()
		defer mu.Unlock()
		if s.State != done || r.SagaVersion != 2 || len(r.Inbox) != 0 || len(ranSecond) != 1 || ranSecond[0] != "new" {
			t.Fatalf("%+v, %+v, second ran on %v", s, r, ranSecond)
		}
		if took := s.Updated.Sub(began); took > 5*time.Second { // let go at once, not left to its lease
			t.Fatalf("done %v after it began", took)
		}
	})
}

// An engine started on a store with runs already due works on them: its
// workers reach it from their first moment.
func TestRunsDueAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := saga.Memory()
		for _, id := range []string{"1", "2", "3", "4"} {
			if _, _, err := store.Create(t.Context(), saga.Record{Saga: "due", ID: id, State: "first", Visit: 1, Wake: time.Now()}); err != nil {
				t.Fatal(err)
			}
		}
		var tries atomic.Int32
		d := saga.Define[text]("due", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				if tries.Add(1) <= 4 {
					return errors.New("busy")
				}
				return r.Fire(evNext)
			}).
			Do(second, step("second"))
		e := engine(t, proctest.New(t, "a").Node("a"), store, d)
		for _, id := range []string{"1", "2", "3", "4"} {
			if s := wait(t, d, e, id); s.Status != saga.Done {
				t.Fatalf("%s: %+v", id, s)
			}
		}
	})
}

// A run resumed is claimed at once, not at the engine's next tick.
// Guards I05.
func TestAResumedRunIsClaimedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var fixed atomic.Bool
		d := saga.Define[text]("resumed", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				if !fixed.Load() {
					return saga.Permanent(errors.New("broken"))
				}
				return r.Fire(evNext)
			}).
			Do(second, step(""))
		e, err := saga.Start(proctest.New(t, "a").Node("a"), saga.Config{Store: saga.Memory(), Poll: time.Hour}, d)
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		begin(t, d, e, "1")
		synctest.Wait()
		fixed.Store(true)
		resumed := time.Now()
		if err := d.Resume(ctx, e, "1"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s, _ := d.Get(ctx, e, "1"); s.State != done || !s.Updated.Equal(resumed) {
			t.Fatalf("%+v, %v after the resume", s, s.Updated.Sub(resumed))
		}
	})
}

// A signal that moves a run on from a state whose effect waits for its next
// attempt has the next state's effect run at once.
// Guards I03.
func TestASignalLeavesABackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := []saga.Rule[state]{saga.Initial(first), saga.From(first).On(evGo).To(second), saga.From(second).On(evNext).To(done)}
		d := saga.Define[text]("leaves", m...).
			Do(first, func(context.Context, *run) error { return errors.New("busy") }, saga.Backoff(time.Minute, time.Minute)).
			Do(second, step("second")).
			AcceptSignal(evGo)
		e, _ := start(t, d)
		begin(t, d, e, "1")
		synctest.Wait()
		sent := time.Now()
		if err := d.Notify(t.Context(), e, "1", evGo); err != nil {
			t.Fatal(err)
		}
		if s := wait(t, d, e, "1"); s.State != done || !s.Updated.Equal(sent) {
			t.Fatalf("%+v, %v after the signal", s, s.Updated.Sub(sent))
		}
	})
}

// The state a timer or a signal moves a run to is saved before its effect
// runs.
// Guards I03.
func TestAStateIsSavedBeforeItsEffect(t *testing.T) {
	for _, by := range []string{"timer", "signal"} {
		t.Run(by, func(t *testing.T) { savedBeforeItsEffect(t, by == "signal") })
	}
}

func savedBeforeItsEffect(t *testing.T, signalled bool) {
	synctest.Test(t, func(t *testing.T) {
		m := []saga.Rule[state]{
			saga.Initial(first), saga.From(first).On(evTimeout).To(second), saga.From(first).On(evPaid).To(second),
			saga.From(second).On(evNext).To(done),
		}
		store := saga.Memory()
		var saved atomic.Value // the state the store held as second's effect ran
		d := saga.Define[text]("timed", m...).
			After(first, time.Second, evTimeout).
			Accept(evPaid, func(text, *wrapperspb.StringValue) {}).
			Do(second, func(ctx context.Context, r *run) error {
				rec, _, _ := store.Get(ctx, "timed", r.ID())
				saved.Store(rec.State)
				return r.Fire(evNext)
			})
		e := engine(t, proctest.New(t, "a").Node("a"), store, d)
		begin(t, d, e, "1")
		if signalled {
			if err := d.Signal(t.Context(), e, "1", evPaid, wrapperspb.String("")); err != nil {
				t.Fatal(err)
			}
		}
		if s := wait(t, d, e, "1"); s.State != done || saved.Load() != "second" {
			t.Fatalf("%+v, the store had %v", s, saved.Load())
		}
	})
}

// hangingSave is a store whose Save, once on, waits for its ctx to end.
type hangingSave struct {
	saga.Store
	on atomic.Bool
}

func (h *hangingSave) Save(ctx context.Context, r saga.Record) (saga.Record, error) {
	if h.on.Load() {
		<-ctx.Done()
		return saga.Record{}, ctx.Err()
	}
	return h.Store.Save(ctx, r)
}

// A save cut short by its node's stop is not logged, nor is anything of the
// effect that ran before it saved: the run is another engine's to take up.
// Guards I02.
func TestASaveCutShortByAStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log logs
		c := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, "a")
		store := &hangingSave{Store: saga.Memory()}
		d := saga.Define[text]("saves", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error { store.on.Store(true); return r.Fire(evNext) }).
			Do(second, step("second"))
		begin(t, d, engine(t, c.Node("a"), store, d), "1")
		synctest.Wait() // the save before second waits
		c.Stop("a")
		if n := log.count("saga: save"); n != 0 {
			t.Fatalf("%d warnings:\n%s", n, log.buf.String())
		}
		if r, _, _ := store.Get(t.Context(), "saves", "1"); r.State != "first" || r.Status != saga.Active {
			t.Fatalf("%+v", r)
		}
	})
}

// An effect cut short by its node's stop saves nothing, though it fails for
// good: the run is another engine's to take up.
// Guards I02.
func TestAnEffectCutShortSavesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		store := saga.Memory()
		d := saga.Define[text]("cut", twoSteps()...).Do(first, func(ctx context.Context, r *run) error {
			<-ctx.Done()
			return saga.Permanent(ctx.Err())
		})
		begin(t, d, engine(t, c.Node("a"), store, d), "1")
		synctest.Wait()
		c.Stop("a")
		if r, _, _ := store.Get(t.Context(), "cut", "1"); r.Status != saga.Active || r.State != "first" || r.Attempts != 0 || r.Error != "" {
			t.Fatalf("%+v", r)
		}
	})
}

// A node that stops lets its runs go after their last renewal, so that a
// renewal the store answers late does not take the lease back: another
// engine claims the run at once.
// Guards I02.
func TestTheLeaseIsLetGoAfterTheLastRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		store := &flaky{Store: saga.Memory(), stall: make(chan struct{})}
		d := heldSaga(&held{})
		begin(t, d, engine(t, c.Node("a"), store, d), "1")
		time.Sleep(8 * time.Second) // the renewal at 7.5s stalls
		synctest.Wait()
		stopped := make(chan struct{})
		go func() {
			c.Stop("a")
			close(stopped)
		}()
		synctest.Wait()
		close(store.stall)
		<-stopped
		synctest.Wait() // the stalled renewal has landed
		began := time.Now()
		s := wait(t, d, engine(t, c.Node("b"), store, d), "1")
		if took := s.Updated.Sub(began); s.Status != saga.Done || took > time.Second {
			t.Fatalf("%+v, %v after a stopped", s, took)
		}
	})
}

// A node that stops does not ask the store to let go of a run whose lease it
// lost: one that does not answer would hold the stop up.
func TestAStopLeavesALostRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		store := &flaky{Store: saga.Memory(), hang: make(chan struct{})}
		finish := make(chan struct{})
		d := saga.Define[text]("stubborn", twoSteps()...).Do(first, func(ctx context.Context, _ *run) error {
			<-finish // whatever its ctx
			return context.Cause(ctx)
		})
		begin(t, d, engine(t, c.Node("a"), store, d), "1")
		time.Sleep(25 * time.Second) // the lease is given up at 22.5s
		stopped := make(chan struct{})
		go func() {
			c.Stop("a")
			close(stopped)
		}()
		synctest.Wait()
		began := time.Now()
		close(finish)
		<-stopped
		if took := time.Since(began); took > 0 {
			t.Fatalf("stopped %v after the effect ended", took)
		}
	})
}
