package saga_test

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/proctest"
	"braid.services/saga"
)

// The states and events of the tests' machines.
type state string

const (
	first    state = "first"
	second   state = "second"
	done     state = "done"
	failed   state = "failed"
	timedOut state = "timed out"
)

var (
	evNext    = saga.NewEvent[saga.Unit]("next")
	evGo      = saga.NewEvent[saga.Unit]("go")
	evTimeout = saga.NewEvent[saga.Unit]("timeout")
	evFailed  = saga.NewEvent[string]("failed")
	evPaid    = saga.NewEvent[*wrapperspb.StringValue]("paid")
)

// text is the data of the tests' runs: what happened to them, in order.
type text = *wrapperspb.StringValue

type run = saga.Run[state, text]

// twoSteps is first -> second -> done, with a way from each to failed and
// from second to timed out.
func twoSteps() []saga.Rule[state] {
	return []saga.Rule[state]{
		saga.Initial(first),
		saga.From(first).On(evNext).To(second),
		saga.From(second).On(evNext).To(done),
		saga.From(second).On(evGo).To(done),
		saga.From(second).On(evPaid).To(done),
		saga.From(first).On(evFailed).To(failed),
		saga.From(second).On(evTimeout).To(timedOut)}
}

// step is an effect that notes its name in the run's data and fires next.
func step(name string) saga.Effect[state, text] {
	return func(ctx context.Context, r *run) error {
		r.Data.Value += name
		return r.Fire(evNext)
	}
}

// start runs sagas on node of a new cluster, from a new memory store.
func start(t *testing.T, sagas ...saga.Saga) (*saga.Engine, saga.Store) {
	t.Helper()
	store := saga.Memory()
	return engine(t, proctest.New(t, "a").Node("a"), store, sagas...), store
}

func engine(t *testing.T, n *proc.Node, store saga.Store, sagas ...saga.Saga) *saga.Engine {
	t.Helper()
	e, err := saga.Start(n, saga.Config{Store: store}, sagas...)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func begin(t *testing.T, d *saga.Definition[state, text], e *saga.Engine, id string) {
	t.Helper()
	if created, err := d.Begin(t.Context(), e, id, wrapperspb.String("")); err != nil || !created {
		t.Fatalf("begin %s: %v %v", id, created, err)
	}
}

// bounded is t's ctx for a wait, ended an hour on: under synctest, a run
// that never ends fails its test rather than hanging it.
func bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	t.Cleanup(cancel)
	return ctx
}

func wait(t *testing.T, d *saga.Definition[state, text], e *saga.Engine, id string) saga.Snapshot[state, text] {
	t.Helper()
	s, err := d.Wait(bounded(t), e, id)
	if err != nil {
		t.Fatalf("wait for %s: %v", id, err)
	}
	return s
}

func TestARunGoesThroughItsStates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		// A participant on another node, which notes the key and the fence
		// each request came with.
		var mu sync.Mutex
		var keys []string
		var fences []uint64
		_, err := c.Node("b").Spawn(func(p *proc.Process[proto.Message]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				mctx, cancel := m.Context(p.Context())
				key, fence, ok := saga.KeyOf(mctx)
				cancel()
				if !ok {
					t.Errorf("no key in %v", m.Metadata)
				}
				mu.Lock()
				keys, fences = append(keys, key), append(fences, fence)
				mu.Unlock()
				_ = m.Reply(&emptypb.Empty{}, nil)
			}
		}, proc.WithName("stock"))
		if err != nil {
			t.Fatal(err)
		}
		ask := func(name string) saga.Effect[state, text] {
			return func(ctx context.Context, r *run) error {
				if r.ID() != "1" || r.Attempt() != 1 || r.Fence() != 1 || string(r.State()) != name {
					t.Errorf("run: %s %d %d %s", r.ID(), r.Attempt(), r.Fence(), r.State())
				}
				if _, err := proc.Named[*emptypb.Empty]("b", "stock").Call[*emptypb.Empty](ctx, r.Process(), &emptypb.Empty{}); err != nil {
					return err
				}
				if got := r.Key(); got != "orders/1/"+name+"/"+map[string]string{"first": "1", "second": "2"}[name] {
					t.Errorf("key %q", got)
				}
				return step(name+" ")(ctx, r)
			}
		}
		d := saga.Define[text]("orders", twoSteps()...).Do(first, ask("first")).Do(second, ask("second"))
		e := engine(t, c.Node("a"), saga.Memory(), d)
		if e.PID().Node != "a" {
			t.Fatalf("engine %v", e.PID())
		}

		begin(t, d, e, "1")
		if created, err := d.Begin(t.Context(), e, "1", wrapperspb.String("again")); err != nil || created {
			t.Fatalf("begun twice: %v %v", created, err)
		}
		s := wait(t, d, e, "1")
		if s.State != done || s.Status != saga.Done || s.Data.Value != "first second " || s.ID != "1" || s.Updated.IsZero() {
			t.Fatalf("%+v", s)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(keys) != 2 || keys[0] != "orders/1/first/1" || keys[1] != "orders/1/second/2" || fences[0] != 1 || fences[1] != 1 {
			t.Fatalf("keys %v, fences %v", keys, fences)
		}
	})
}

// proc passes a message's metadata on to what its handler sends, so the key
// reaches a participant's own participants, unless it sends with proc's
// WithOnlyMetadata.
func TestTheKeyGoesOnWithAParticipantsSends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		keyed := make(chan bool, 2)
		_, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				mctx, cancel := m.Context(p.Context())
				_, _, ok := saga.KeyOf(mctx)
				cancel()
				keyed <- ok
			}
		}, proc.WithName("ledger"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = n.Spawn(func(p *proc.Process[proto.Message]) error {
			ledger := proc.Named[*emptypb.Empty]("a", "ledger")
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				ctx, cancel := m.Context(p.Context())
				_ = ledger.Send(ctx, p, &emptypb.Empty{})
				_ = ledger.Send(proc.WithOnlyMetadata(ctx, nil), p, &emptypb.Empty{})
				cancel()
				_ = m.Reply(&emptypb.Empty{}, nil)
			}
		}, proc.WithName("stock"))
		if err != nil {
			t.Fatal(err)
		}
		d := saga.Define[text]("relay", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				if _, err := proc.Named[*emptypb.Empty]("a", "stock").Call[*emptypb.Empty](ctx, r.Process(), &emptypb.Empty{}); err != nil {
					return err
				}
				return r.Fire(evNext)
			}).
			Do(second, step(""))
		e := engine(t, n, saga.Memory(), d)
		begin(t, d, e, "1")
		wait(t, d, e, "1")
		if passed, only := <-keyed, <-keyed; !passed || only {
			t.Fatalf("the key passed on: %v; with WithOnlyMetadata: %v", passed, only)
		}
	})
}

// Guards I03.
func TestAnEffectThatFailsIsRunAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var tries atomic.Int32
		var keys []string // each attempt's
		d := saga.Define[text]("retry", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				r.Data.Value += "dropped "
				keys = append(keys, r.Key())
				switch tries.Add(1) {
				case 1:
					return errors.New("busy")
				case 2:
					panic("boom")
				}
				if r.Attempt() != 3 || r.Data.Value != "dropped " {
					t.Errorf("attempt %d, data %q", r.Attempt(), r.Data.Value)
				}
				return r.Fire(evNext)
			}).
			Do(second, step("second"))
		e, _ := start(t, d)
		began := time.Now()
		begin(t, d, e, "1")
		synctest.Wait()
		if s, err := d.Get(t.Context(), e, "1"); err != nil || s.Attempts != 1 || s.Error != "busy" || s.Status != saga.Active || s.State != first {
			t.Fatalf("after one failure: %+v %v", s, err)
		}
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		if s, _ := d.Get(t.Context(), e, "1"); s.Attempts != 2 || s.Error != "panic: boom" {
			t.Fatalf("after a panic: %+v", s)
		}
		s := wait(t, d, e, "1")
		// The waits were 100ms and 200ms; what a failed attempt wrote is gone.
		if s.Status != saga.Done || s.Data.Value != "dropped second" || s.Error != "" || time.Since(began) < 300*time.Millisecond {
			t.Fatalf("%+v after %v", s, time.Since(began))
		}
		// Every attempt of the visit has its key.
		if len(keys) != 3 || keys[0] != "retry/1/first/1" || keys[1] != keys[0] || keys[2] != keys[0] {
			t.Fatalf("keys %q", keys)
		}
	})
}

func TestAnEffectThatFailsForGood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var tries atomic.Int32
		boom := func(context.Context, *run) error { tries.Add(1); return errors.New("boom") }
		// With an Otherwise the machine takes, the run goes that way.
		bounded := saga.Define[text]("bounded", twoSteps()...).
			Do(first, boom, saga.Attempts(3), saga.Backoff(time.Second, 2*time.Second), saga.Otherwise(evFailed))
		// With one it refuses, or none, the run is stuck.
		refused := saga.Define[text]("refused", twoSteps()...).
			Do(first, step("first")).
			Do(second, func(context.Context, *run) error { return saga.Permanent(errors.New("no")) }, saga.Otherwise(evFailed))
		var fixed atomic.Bool
		stuck := saga.Define[text]("stuck", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				if !fixed.Load() {
					return saga.Permanent(errors.New("broken"))
				}
				return step("first")(ctx, r)
			}).
			Do(second, step("second"))
		e, _ := start(t, bounded, refused, stuck)

		began := time.Now()
		begin(t, bounded, e, "1")
		s := wait(t, bounded, e, "1")
		if s.State != failed || s.Status != saga.Done || s.Cause != "boom" || s.Error != "" || tries.Load() != 3 {
			t.Fatalf("%+v after %d tries", s, tries.Load())
		}
		if took := time.Since(began); took < 3*time.Second || took > 5*time.Second { // 1s, then 2s
			t.Fatalf("took %v", took)
		}

		begin(t, refused, e, "1")
		if s := wait(t, refused, e, "1"); s.State != second || s.Status != saga.Stuck || s.Error != "no" {
			t.Fatalf("%+v", s)
		}

		begin(t, stuck, e, "1")
		if s := wait(t, stuck, e, "1"); s.Status != saga.Stuck || s.Error != "broken" || s.Attempts != 1 {
			t.Fatalf("%+v", s)
		}
		if !errors.Is(errors.Unwrap(saga.Permanent(context.Canceled)), context.Canceled) {
			t.Fatal("Permanent does not unwrap")
		}
		fixed.Store(true)
		if err := stuck.Resume(t.Context(), e, "1"); err != nil {
			t.Fatal(err)
		}
		if s := wait(t, stuck, e, "1"); s.Status != saga.Done || s.Data.Value != "firstsecond" {
			t.Fatalf("after resume: %+v", s)
		}
	})
}

// A key's parts are escaped: no two visits share a key, whatever '/' and
// '%' the saga's name, the run's id or the state hold.
// Guards I03.
func TestAKeyTellsVisitsApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		keys := map[string]string{}
		d := saga.Define[text]("a/b", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error {
				mu.Lock()
				keys[r.ID()] = r.Key()
				mu.Unlock()
				return r.Fire(evNext)
			}).
			Do(second, step(""))
		e, _ := start(t, d)
		for _, id := range []string{"c", "b/c", "%2F"} {
			begin(t, d, e, id)
			wait(t, d, e, id)
		}
		want := map[string]string{"c": "a%2Fb/c/first/1", "b/c": "a%2Fb/b%2Fc/first/1", "%2F": "a%2Fb/%252F/first/1"}
		if !maps.Equal(keys, want) {
			t.Fatalf("keys %q", keys)
		}
	})
}

// badError is an error whose Error panics, as a nil *badError's does.
type badError struct{ why string }

func (e *badError) Error() string { return e.why }

// Permanent(nil) is no error, and an error whose Error panics is the effect's
// panic: tried again, and kept as the panic.
// Guards I12.
func TestErrorsThatAreNot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var tries atomic.Int64
		fired := saga.Define[text]("fired", twoSteps()...).
			Do(first, func(ctx context.Context, r *run) error { return saga.Permanent(r.Fire(evNext)) }).
			Do(second, step(""))
		bad := saga.Define[text]("bad", twoSteps()...).Do(first, func(ctx context.Context, r *run) error {
			if tries.Add(1) < 3 {
				var err *badError
				return err
			}
			return r.Fire(evNext)
		}, saga.Backoff(time.Second, time.Second)).Do(second, step(""))
		e, _ := start(t, fired, bad)
		begin(t, fired, e, "1")
		if s := wait(t, fired, e, "1"); s.State != done {
			t.Fatalf("Permanent(nil): %+v", s)
		}
		begin(t, bad, e, "1")
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		if s, _ := bad.Get(t.Context(), e, "1"); s.State != first || s.Attempts != 2 || !strings.HasPrefix(s.Error, "panic: ") {
			t.Fatalf("after an Error that panics: %+v", s)
		}
		if s := wait(t, bad, e, "1"); s.State != done || tries.Load() != 3 {
			t.Fatalf("%+v, %d tries", s, tries.Load())
		}
	})
}

// Guards I12.
func TestFire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		twice := saga.Define[text]("twice", twoSteps()...).Do(first, func(ctx context.Context, r *run) error {
			if err := r.Fire(evNext); err != nil {
				return err
			}
			err := r.Fire(evNext)
			if !errors.Is(err, saga.ErrFired) {
				t.Errorf("a second Fire: %v", err)
			}
			return err // failed for good
		})
		refused := saga.Define[text]("refused", twoSteps()...).Do(first, func(ctx context.Context, r *run) error {
			return r.Fire(evGo) // not an event of first
		})
		wrongly := saga.Define[text]("wrongly", twoSteps()...).Do(first, func(ctx context.Context, r *run) error {
			return r.Fire(saga.NewEvent[*wrapperspb.StringValue]("next")) // first's next carries no payload
		})
		e, _ := start(t, twice, refused, wrongly)
		begin(t, wrongly, e, "1")
		if s := wait(t, wrongly, e, "1"); s.Status != saga.Stuck || s.State != first || !strings.Contains(s.Error, "no transition") {
			t.Fatalf("%+v", s)
		}
		begin(t, twice, e, "1")
		if s := wait(t, twice, e, "1"); s.Status != saga.Stuck || s.State != first || s.Error != saga.ErrFired.Error() {
			t.Fatalf("%+v", s)
		}
		begin(t, refused, e, "1")
		if s := wait(t, refused, e, "1"); s.Status != saga.Stuck || !strings.Contains(s.Error, "go") {
			t.Fatalf("%+v", s)
		}
	})
}

// Guards I04, I05.
func TestSignals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var entered atomic.Int32
		d := saga.Define[text]("signals", twoSteps()...).
			// first waits once its effect has run: for a next that comes from outside.
			Do(first, func(context.Context, *run) error { entered.Add(1); return nil }).
			AcceptSignal(evNext).
			AcceptSignal(evGo).
			Accept(evPaid, func(data text, p *wrapperspb.StringValue) { data.Value += "paid " + p.Value })
		e, store := start(t, d)
		ctx := t.Context()

		begin(t, d, e, "1")
		// Two the saga cannot read, as another version of it might leave. The
		// store does not wake the engine: the signal after them, through it,
		// does.
		for _, s := range []saga.Signal{{Event: "bogus"}, {Event: "paid", Payload: []byte{0xff}}} {
			if err := store.Signal(ctx, "signals", "1", s); err != nil {
				t.Fatal(err)
			}
		}
		// This comes early: first does not take it, and it is kept.
		if err := d.Signal(ctx, e, "1", evPaid, wrapperspb.String("42")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s, _ := d.Get(ctx, e, "1"); s.State != first || s.Status != saga.Active {
			t.Fatalf("%+v", s)
		}
		// The payment waits; the two that cannot be delivered are dropped.
		if r, _, _ := store.Get(ctx, "signals", "1"); len(r.Inbox) != 1 || !r.EffectDone || !r.Wake.IsZero() || r.Owner != "" {
			t.Fatalf("waiting: %+v", r)
		}
		// next moves it to second, which takes the payment that waited.
		if err := d.Notify(ctx, e, "1", evNext); err != nil {
			t.Fatal(err)
		}
		s := wait(t, d, e, "1")
		if s.State != done || s.Data.Value != "paid 42" || entered.Load() != 1 {
			t.Fatalf("%+v, entered %d times", s, entered.Load())
		}

		if err := d.Notify(ctx, e, "1", evGo); !errors.Is(err, saga.ErrEnded) {
			t.Fatalf("signal to a run that ended: %v", err)
		}
		if err := d.Notify(ctx, e, "none", evGo); !errors.Is(err, saga.ErrNoRun) {
			t.Fatalf("signal to no run: %v", err)
		}
		// Not accepted, and accepted with another payload.
		for _, ev := range []saga.Event[saga.Unit]{evTimeout, saga.NewEvent[saga.Unit]("paid")} {
			if err := d.Notify(ctx, e, "1", ev); err == nil || !strings.Contains(err.Error(), "is not one it accepts") {
				t.Fatalf("%v, an event the saga does not accept: %v", ev, err)
			}
		}
		if err := d.Signal(ctx, e, "1", evPaid, wrapperspb.String("\xff")); err == nil {
			t.Fatal("sent a payload that does not encode")
		}
	})
}

// Guards I05.
func TestTimers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// second waits an hour for a go, and then times out.
		waits := saga.Define[text]("waits", twoSteps()...).
			Do(first, step("first")).
			After(second, time.Hour, evTimeout).
			AcceptSignal(evGo)
		// first has a timer its machine does not take: it is spent, and the run stays.
		spent := saga.Define[text]("spent", twoSteps()...).
			After(first, time.Minute, evTimeout).
			AcceptSignal(evNext)
		// second fails for ever: its timer fires between two attempts.
		failing := saga.Define[text]("failing", twoSteps()...).
			Do(first, step("first")).
			Do(second, func(context.Context, *run) error { return errors.New("down") }).
			After(second, 250*time.Millisecond, evTimeout)
		e, store := start(t, waits, spent, failing)
		ctx := t.Context()

		began := time.Now()
		begin(t, waits, e, "late")
		begin(t, waits, e, "in time")
		synctest.Wait()
		if err := waits.Notify(ctx, e, "in time", evGo); err != nil {
			t.Fatal(err)
		}
		if s := wait(t, waits, e, "in time"); s.State != done || time.Since(began) > time.Minute {
			t.Fatalf("%+v after %v", s, time.Since(began))
		}
		if s := wait(t, waits, e, "late"); s.State != timedOut || time.Since(began) < time.Hour {
			t.Fatalf("%+v after %v", s, time.Since(began))
		}

		begin(t, spent, e, "1")
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if r, _, _ := store.Get(ctx, "spent", "1"); r.State != "first" || !r.Deadline.IsZero() || !r.Wake.IsZero() || r.Status != saga.Active {
			t.Fatalf("after its timer: %+v", r)
		}
		if err := spent.Notify(ctx, e, "1", evNext); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s, _ := spent.Get(ctx, e, "1"); s.State != second {
			t.Fatalf("%+v", s)
		}

		began = time.Now()
		begin(t, failing, e, "1")
		if s := wait(t, failing, e, "1"); s.State != timedOut || s.Updated.Sub(began) != 250*time.Millisecond {
			t.Fatalf("%+v, %v after it began", s, s.Updated.Sub(began))
		}
	})
}

func TestStatusAndKeyOf(t *testing.T) {
	for s, want := range map[saga.Status]string{saga.Active: "active", saga.Done: "done", saga.Stuck: "stuck", 9: "status(9)"} {
		if s.String() != want {
			t.Errorf("%d prints as %q", s, s)
		}
	}
	md := func(md proc.Metadata) context.Context { return proc.WithMetadata(t.Context(), md) }
	if key, fence, ok := saga.KeyOf(md(proc.Metadata{saga.MetadataKey: "k", saga.MetadataFence: "7"})); !ok || key != "k" || fence != 7 {
		t.Fatalf("%q %d %v", key, fence, ok)
	}
	if _, _, ok := saga.KeyOf(md(proc.Metadata{saga.MetadataKey: "k", saga.MetadataFence: "x"})); ok {
		t.Fatal("a fence that is no number")
	}
	if _, _, ok := saga.KeyOf(md(proc.Metadata{saga.MetadataFence: "7"})); ok {
		t.Fatal("a fence with no key")
	}
	if evNext.String() != "next" || evNext.Name() != "next" {
		t.Fatalf("an event prints as %q, named %q", evNext, evNext.Name())
	}
	if _, _, ok := saga.KeyOf(t.Context()); ok {
		t.Fatal("no key")
	}
}

// An Otherwise the machine takes by an internal transition keeps the run in
// its visit: the effect is not run again, and the timer stands.
func TestAnOtherwiseThatStays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := []saga.Rule[state]{
			saga.Initial(first),
			saga.From(first).On(evFailed).Stay(),
			saga.From(first).On(evTimeout).To(timedOut)}
		var tries atomic.Int32
		d := saga.Define[text]("stays", m...).
			Do(first, func(context.Context, *run) error {
				tries.Add(1)
				return saga.Permanent(errors.New("refused"))
			}, saga.Otherwise(evFailed)).
			After(first, time.Minute, evTimeout)
		e, store := start(t, d)
		began := time.Now()
		begin(t, d, e, "1")
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if r, _, _ := store.Get(t.Context(), "stays", "1"); tries.Load() != 1 || r.Visit != 1 || !r.EffectDone || r.Attempts != 0 || r.Error != "" || r.Cause != "refused" || r.Status != saga.Active {
			t.Fatalf("tried %d times: %+v", tries.Load(), r)
		}
		if s := wait(t, d, e, "1"); s.State != timedOut || s.Cause != "refused" || s.Updated.Sub(began) != time.Minute {
			t.Fatalf("%+v, %v after it began", s, s.Updated.Sub(began))
		}
	})
}

// An internal transition takes its event without a new visit to the state:
// the effect is not run again, its key is not changed, and the timer stands.
// Guards I05, I06.
func TestInternalTransitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		evNote := saga.NewEvent[*wrapperspb.StringValue]("note")
		evPing := saga.NewEvent[saga.Unit]("ping")
		m := []saga.Rule[state]{
			saga.Initial(first),
			saga.From(first).On(evNote).Stay(),
			saga.From(first).On(evPing).Stay(),
			saga.From(first).On(evTimeout).To(timedOut),
			saga.From(first).On(evGo).To(second),
			saga.From(second).On(evTimeout).Stay(),
			saga.From(second).On(evNext).To(done)} // nothing fires evNext: second waits
		var entered atomic.Int32
		d := saga.Define[text]("stays", m...).
			Do(first, func(ctx context.Context, r *run) error {
				entered.Add(1)
				return r.Fire(evPing) // it stays: the run waits here
			}).
			After(first, time.Minute, evTimeout).
			After(second, time.Minute, evTimeout).
			Accept(evNote, func(data text, p *wrapperspb.StringValue) { data.Value += p.Value }).
			AcceptSignal(evGo)
		e, store := start(t, d)
		ctx := t.Context()
		began := time.Now()

		begin(t, d, e, "noted")
		for _, note := range []string{"a", "b"} {
			time.Sleep(20 * time.Second)
			if err := d.Signal(ctx, e, "noted", evNote, wrapperspb.String(note)); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		r, _, _ := store.Get(ctx, "stays", "noted")
		if entered.Load() != 1 || r.Visit != 1 || !r.EffectDone || !r.Deadline.Equal(began.Add(time.Minute)) || len(r.Inbox) != 0 {
			t.Fatalf("entered %d times: %+v", entered.Load(), r)
		}
		// The timer, set when the run entered, still fires on time.
		if s := wait(t, d, e, "noted"); s.State != timedOut || s.Data.Value != "ab" || s.Updated.Sub(began) != time.Minute {
			t.Fatalf("%+v, %v after it began", s, s.Updated.Sub(began))
		}

		// A timer taken by an internal transition, or refused by a guard, is spent.
		begin(t, d, e, "second")
		if err := d.Notify(ctx, e, "second", evGo); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if r, _, _ := store.Get(ctx, "stays", "second"); r.State != "second" || r.Visit != 2 || !r.Deadline.IsZero() || !r.Wake.IsZero() {
			t.Fatalf("after its timer: %+v", r)
		}
	})
}

// The engine shows the Inspector each saga it runs, with its version, and
// the runs it works on, each with its process. It takes no calls.
// Guards I11.
func TestTheEngineShowsItsSagas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		hold := make(chan struct{})
		var worker proc.PID
		held := saga.Define[text]("held", twoSteps()...).Version(2).
			Do(first, func(ctx context.Context, r *run) error {
				worker = r.Process().PID()
				<-hold
				return r.Fire(evNext)
			})
		plain := saga.Define[text]("plain", twoSteps()...)
		e := engine(t, n, saga.Memory(), held, plain)
		begin(t, held, e, "1")
		synctest.Wait()
		got, err := n.Inspect(t.Context(), e.PID())
		if want := map[string]string{"working": "1", "saga held": "v2", "saga plain": "v0", "run held/1": worker.String()}; err != nil || !maps.Equal(got, want) {
			t.Fatalf("inspect: %v %v, want %v", got, err, want)
		}
		close(hold)
		synctest.Wait()
		if got, _ := n.Inspect(t.Context(), e.PID()); got["working"] != "0" || len(got) != 3 {
			t.Fatalf("after the run waits: %v", got)
		}
		if _, err := proc.AddrOf[*emptypb.Empty](e.PID()).Call[*emptypb.Empty](t.Context(), n, &emptypb.Empty{}); err == nil || !strings.Contains(err.Error(), "takes no calls") {
			t.Fatalf("a call: %v", err)
		}
	})
}
