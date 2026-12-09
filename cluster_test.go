package saga_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc/proctest"
	"braid.services/saga"
)

// nodes notes the node each run of an effect was on.
type nodes struct {
	mu sync.Mutex
	on []string
}

func (n *nodes) note(r *run) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.on = append(n.on, r.Process().Node().ID().Name)
}

func (n *nodes) seen() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.on)
}

// Three nodes, an engine on each, share one store.
// Guards I05.
func TestAClusterSharingAStore(t *testing.T) {
	t.Run("a run goes on after its node stops", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b", "c")
			store := saga.Memory()
			var ran nodes
			d := saga.Define[text]("orders", twoSteps()...).
				Do(first, func(ctx context.Context, r *run) error {
					ran.note(r)
					if r.Process().Node().ID().Name == "a" {
						<-ctx.Done() // held on a until a stops
						return ctx.Err()
					}
					return step("first")(ctx, r)
				}).
				Do(second, step("second"))
			a := engine(t, c.Node("a"), store, d)
			b := engine(t, c.Node("b"), store, d)
			engine(t, c.Node("c"), store, d)
			synctest.Wait()     // the engines wait for their first tick
			begin(t, d, a, "1") // a claims it at once
			synctest.Wait()
			c.Stop("a")
			s := wait(t, d, b, "1")
			if on := ran.seen(); s.Status != saga.Done || s.Data.Value != "firstsecond" || len(on) != 2 || on[0] != "a" || on[1] == "a" {
				t.Fatalf("%+v, first ran on %v", s, on)
			}
		})
	})

	t.Run("a cut-off engine's work is not saved", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b", "c")
			mem := saga.Memory()
			cut := &flaky{Store: mem} // a's way to the store
			var ran nodes
			d := saga.Define[text]("orders", twoSteps()...).
				Do(first, func(ctx context.Context, r *run) error {
					ran.note(r)
					if r.Process().Node().ID().Name == "a" {
						<-ctx.Done() // a's lease ends unrenewed
						r.Data.Value += "late"
						return r.Fire(evNext)
					}
					return step("first")(ctx, r)
				}).
				Do(second, step("second"))
			a := engine(t, c.Node("a"), cut, d)
			synctest.Wait() // the engines wait for their first tick
			begin(t, d, a, "1")
			synctest.Wait()
			cut.fail("Renew", errors.New("store unreachable"))
			cut.fail("Claim", errors.New("store unreachable"))
			b := engine(t, c.Node("b"), mem, d)
			engine(t, c.Node("c"), mem, d)
			s := wait(t, d, b, "1")
			cut.fail("Renew", nil)
			cut.fail("Claim", nil)
			time.Sleep(time.Minute)
			synctest.Wait()
			later, err := d.Get(t.Context(), b, "1")
			if on := ran.seen(); err != nil || s.Status != saga.Done || later.Data.Value != "firstsecond" || len(on) != 2 || on[0] != "a" || on[1] == "a" {
				t.Fatalf("%+v, then %+v %v, first ran on %v", s, later, err, on)
			}
		})
	})

	t.Run("a signal waits for the state that takes it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b", "c")
			store := saga.Memory()
			release := make(chan struct{})
			d := saga.Define[text]("orders", twoSteps()...).
				Do(first, func(ctx context.Context, r *run) error {
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
					return step("first")(ctx, r)
				}).
				Accept(evPaid, func(data text, p *wrapperspb.StringValue) { data.Value += " paid " + p.Value })
			a := engine(t, c.Node("a"), store, d)
			engine(t, c.Node("b"), store, d)
			cEngine := engine(t, c.Node("c"), store, d)
			synctest.Wait() // the engines wait for their first tick
			begin(t, d, a, "1")
			synctest.Wait()
			// first does not take paid: it waits for second.
			if err := d.Signal(t.Context(), cEngine, "1", evPaid, wrapperspb.String("9")); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			close(release)
			if s := wait(t, d, cEngine, "1"); s.State != done || s.Data.Value != "first paid 9" {
				t.Fatalf("%+v", s)
			}
		})
	})

	t.Run("a timer outlasts the engine that set it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b", "c")
			store := saga.Memory()
			d := saga.Define[text]("orders", twoSteps()...).
				Do(first, step("first")).
				After(second, time.Minute, evTimeout)
			a := engine(t, c.Node("a"), store, d)
			b := engine(t, c.Node("b"), store, d)
			engine(t, c.Node("c"), store, d)
			began := time.Now()
			synctest.Wait()     // the engines wait for their first tick
			begin(t, d, b, "1") // b takes it to second, which waits
			synctest.Wait()
			if r, _, _ := store.Get(t.Context(), "orders", "1"); r.State != "second" || r.Owner != "" || r.Deadline.IsZero() {
				t.Fatalf("before b stops: %+v", r)
			}
			c.Stop("b")
			if s := wait(t, d, a, "1"); s.State != timedOut || s.Updated.Sub(began) > time.Minute+2*time.Second {
				t.Fatalf("%+v, %v after it began", s, s.Updated.Sub(began))
			}
		})
	})

	t.Run("a newer version's runs are left to the newer program", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b", "c")
			store := saga.Memory()
			evApproved := saga.NewEvent[saga.Unit]("approved")
			machine := []saga.Rule[state]{saga.Initial(first), saga.From(first).On(evNext).To(second), saga.From(second).On(evGo).To(done)}
			var ran nodes
			noted := func(ctx context.Context, r *run) error {
				ran.note(r)
				return nil
			}
			v1 := saga.Define[text]("approvals", machine...).Version(1).Do(first, step("first")).Do(second, noted).AcceptSignal(evGo)
			v2 := saga.Define[text]("approvals", append(machine, saga.From(second).On(evApproved).To(done))...).Version(2).
				Do(first, step("first")).Do(second, noted).AcceptSignal(evGo).AcceptSignal(evApproved)
			a := engine(t, c.Node("a"), store, v1)
			engine(t, c.Node("b"), store, v1)
			newer := engine(t, c.Node("c"), store, v2)
			synctest.Wait()      // the engines wait for their first tick
			begin(t, v1, a, "1") // a takes it to second, which waits
			synctest.Wait()
			if err := v2.Notify(t.Context(), newer, "1", evApproved); err != nil {
				t.Fatal(err)
			}
			s := wait(t, v2, newer, "1")
			r, _, _ := store.Get(t.Context(), "approvals", "1")
			if on := ran.seen(); s.State != done || r.SagaVersion != 2 || len(on) != 1 || on[0] != "a" {
				t.Fatalf("%+v, version %d, second ran on %v", s, r.SagaVersion, on)
			}
		})
	})
}
