package saga_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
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

// meter notes the effects that run, in the order they begin, and how many
// do at once.
type meter struct {
	mu      sync.Mutex
	began   []string
	at      []time.Time
	running int
	most    int
}

// effect takes d, and fires next. It ends early with its ctx.
func (m *meter) effect(d time.Duration) saga.Effect[state, text] {
	return func(ctx context.Context, r *run) error {
		m.mu.Lock()
		m.began = append(m.began, r.ID()+" "+string(r.State()))
		m.at = append(m.at, time.Now())
		m.running++
		m.most = max(m.most, m.running)
		m.mu.Unlock()
		defer func() {
			m.mu.Lock()
			m.running--
			m.mu.Unlock()
		}()
		select {
		case <-time.After(d):
			return r.Fire(evNext)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (m *meter) seen() (began []string, most int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.began), m.most
}

// small starts an engine on n that works on few runs at once.
func small(t *testing.T, n *proc.Node, store saga.Store, places int, sagas ...saga.Saga) *saga.Engine {
	t.Helper()
	e, err := saga.Start(n, saga.Config{Store: store, Concurrency: places}, sagas...)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// oneStep is first -> done.
func oneStep() []saga.Rule[state] {
	return []saga.Rule[state]{saga.Initial(first), saga.From(first).On(evNext).To(done)}
}

// beginAs begins a run with opts.
func beginAs(t *testing.T, d *saga.Definition[state, text], e *saga.Engine, id string, opts ...saga.BeginOption) {
	t.Helper()
	if created, err := d.Begin(t.Context(), e, id, wrapperspb.String(""), opts...); err != nil || !created {
		t.Fatalf("begin %s: %v %v", id, created, err)
	}
}

// An engine with one place takes the highest priority first, and within it
// the run that was ready first, of whatever saga.
// Guards I13.
func TestPriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m meter
		store := saga.Memory()
		n := proctest.New(t, "a").Node("a")
		urgent := saga.Define[text]("urgent", oneStep()...).Priority(saga.High).Do(first, m.effect(time.Second))
		plain := saga.Define[text]("plain", oneStep()...).Do(first, m.effect(time.Second))
		e := small(t, n, store, 1, urgent, plain)
		synctest.Wait()
		begin(t, plain, e, "at work")
		synctest.Wait()
		beginAs(t, plain, e, "lowest", saga.WithPriority(saga.Lowest))
		beginAs(t, plain, e, "low", saga.WithPriority(saga.Low))
		for i, b := range []func(){
			func() { begin(t, plain, e, "plain 1") },
			func() { beginAs(t, urgent, e, "its own", saga.WithPriority(saga.Normal)) },
			func() { begin(t, plain, e, "plain 2") },
			func() { begin(t, urgent, e, "urgent 1") },
			func() { beginAs(t, plain, e, "highest", saga.WithPriority(saga.Highest)) },
			func() { begin(t, urgent, e, "urgent 2") },
		} {
			time.Sleep(time.Duration(i+1) * time.Millisecond)
			b()
		}
		wait(t, plain, e, "lowest")
		want := []string{"at work first", "highest first", "urgent 1 first", "urgent 2 first", "plain 1 first", "its own first", "plain 2 first", "low first", "lowest first"}
		if got, _ := m.seen(); !slices.Equal(got, want) {
			t.Fatalf("ran %q, want %q", got, want)
		}
		if _, err := plain.Begin(t.Context(), e, "none", wrapperspb.String(""), saga.WithPriority(3)); err == nil || !strings.Contains(err.Error(), "a priority is from Lowest (-2) to Highest (2), not 3") {
			t.Fatalf("a priority that is none: %v", err)
		}
	})
}

// cutOff has every call an engine makes through s from now on fail.
func cutOff(s *flaky) {
	for _, op := range []string{"Renew", "Claim", "Save"} {
		s.fail(op, errors.New("store unreachable"))
	}
}

// A run goes on before those begun after it: one whose node stopped or
// died at a later step, and one whose effect failed, whether or not its steps
// wait for a slot.
// Guards I13.
func TestARunKeepsItsPlace(t *testing.T) {
	one := saga.Limit{Name: "one", Slots: 1}
	two := saga.Limit{Name: "two", Slots: 1}
	for name, under := range map[string][2][]saga.StepOption{
		"with no limit":    {},
		"under one limit":  {{saga.Under(one)}, {saga.Under(one)}},
		"under two limits": {{saga.Under(one)}, {saga.Under(two)}},
		"under the second": {nil, {saga.Under(two)}},
	} {
		for how, within := range map[string]time.Duration{
			// What is at work then, two effects at most, and a Poll; and of a
			// node that died, the lease.
			"stops": 3 * time.Second, "fails": 3 * time.Second, "dies": 33 * time.Second,
		} {
			t.Run(name+", "+how, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var m meter
					c := proctest.New(t, "a", "b")
					store := saga.Memory()
					cut := &flaky{Store: store}
					work := m.effect(time.Second)
					d := saga.Define[text]("q", twoSteps()...).
						Do(first, work, under[0]...).
						Do(second, func(ctx context.Context, r *run) error {
							if err := work(ctx, r); err != nil || how != "fails" || r.ID() != "00" || r.Attempt() > 1 {
								return err
							}
							return errors.New("refused")
						}, append(under[1], saga.Backoff(10*time.Millisecond, 10*time.Millisecond))...)
					e := small(t, c.Node("a"), cut, 1, d)
					const runs = 40 // 80 seconds of work, one at a time
					for i := range runs {
						begin(t, d, e, fmt.Sprintf("%02d", i))
						time.Sleep(time.Millisecond)
					}
					time.Sleep(1500 * time.Millisecond) // 00 is at its second step
					lost := time.Now()
					switch how {
					case "dies":
						cutOff(cut)
						c.Kill("a")
					case "stops":
						c.Stop("a")
					}
					if how != "fails" {
						e = small(t, c.Node("b"), store, 1, d)
					}
					for i := range runs {
						wait(t, d, e, fmt.Sprintf("%02d", i))
					}
					var tries []time.Time
					for i, b := range m.began {
						if b == "00 second" {
							tries = append(tries, m.at[i])
						}
					}
					if len(tries) != 2 || tries[1].Sub(lost) > within {
						t.Fatalf("run 00 was at its second step %d times, last %v after it was lost: %q", len(tries), tries[len(tries)-1].Sub(lost), m.began)
					}
				})
			})
		}
	}
}

// A run that waits for a signal has no place: it takes one when signalled,
// behind those that were ready before.
// Guards I13.
func TestAWaitGivesUpAPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m meter
		one := saga.Limit{Name: "one", Slots: 1}
		holder := saga.Define[text]("holder", oneStep()...).Do(first, m.effect(time.Minute), saga.Under(one))
		d := saga.Define[text]("s", twoSteps()...).AcceptSignal(evNext).Do(second, m.effect(time.Second), saga.Under(one))
		e := engine(t, proctest.New(t, "a").Node("a"), saga.Memory(), d, holder)
		for _, id := range []string{"signalled last", "signalled first"} {
			begin(t, d, e, id)
			time.Sleep(time.Second)
		}
		begin(t, holder, e, "h")
		for _, id := range []string{"signalled first", "signalled last"} {
			time.Sleep(time.Second)
			if err := d.Notify(t.Context(), e, id, evNext); err != nil {
				t.Fatal(err)
			}
		}
		wait(t, d, e, "signalled last")
		if began, _ := m.seen(); !slices.Equal(began, []string{"h first", "signalled first second", "signalled last second"}) {
			t.Fatalf("%q", began)
		}
	})
}

// Runs of two sagas are under one limit, on three nodes: no more than its
// slots are in their effects at once, and no fewer while there are runs.
// Guards I14.
func TestALimitIsSharedByEngines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m, free meter
		c := proctest.New(t, "a", "b", "c")
		store := saga.Memory()
		pair := saga.Limit{Name: "pair", Slots: 2}
		x := saga.Define[text]("x", twoSteps()...).Do(first, m.effect(time.Second), saga.Under(pair)).Do(second, free.effect(10*time.Second))
		y := saga.Define[text]("y", oneStep()...).Do(first, m.effect(time.Second), saga.Under(pair))
		var es []*saga.Engine
		for _, name := range []string{"a", "b", "c"} {
			es = append(es, engine(t, c.Node(name), store, x, y))
		}
		const runs = 10
		start := time.Now()
		for i := range runs {
			begin(t, x, es[i%3], fmt.Sprint("x", i))
			begin(t, y, es[(i+1)%3], fmt.Sprint("y", i))
		}
		s, err := x.Get(t.Context(), es[0], "x9")
		if err != nil || s.Limit != "pair" {
			t.Fatalf("a run that waits for a slot: %+v %v", s, err)
		}
		for i := range runs {
			wait(t, y, es[0], fmt.Sprint("y", i))
		}
		// Ten seconds of work for each slot, and a Poll at most to find it free.
		if began, most := m.seen(); most != 2 || len(began) != 2*runs || time.Since(start) > 20*time.Second {
			t.Fatalf("%d at once, %d in all, in %v", most, len(began), time.Since(start))
		}
		for i := range runs {
			wait(t, x, es[0], fmt.Sprint("x", i))
		}
		// The step after it is under none: its effects overlap.
		if _, most := free.seen(); most <= 2 {
			t.Fatalf("%d at once at a step under no limit", most)
		}
	})
}

// Messages as they come, and thousands of old ones, are fetched and judged
// under two limits of one slot, on two nodes with few places. The thousands
// wait for slots and keep no one from anything else; a new message gets each
// slot next; a node that dies loses its slots with its lease.
// Guards I13, I14.
func TestThousandsWaitForASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const waiting = 2000
		var fetch, judge, alert meter
		c := proctest.New(t, "a", "b")
		store := saga.Memory()
		fetching := saga.Limit{Name: "fetching", Slots: 1}
		judging := saga.Limit{Name: "judging", Slots: 1}
		message := saga.Define[text]("message", twoSteps()...).Priority(saga.High).
			Do(first, fetch.effect(time.Second), saga.Under(fetching)).
			Do(second, judge.effect(5*time.Second), saga.Under(judging))
		history := saga.Define[text]("history", twoSteps()...).
			Do(first, fetch.effect(time.Second), saga.Under(fetching)).
			Do(second, judge.effect(5*time.Second), saga.Under(judging))
		digest := saga.Define[text]("digest", oneStep()...).Priority(saga.Low).Do(first, alert.effect(time.Second))
		a := small(t, c.Node("a"), store, 2, message, history, digest)
		cut := &flaky{Store: store}
		b := small(t, c.Node("b"), cut, 2, message, history, digest)
		for i := range waiting {
			begin(t, history, a, fmt.Sprintf("h%04d", i))
		}
		// Slots change hands on the second: what comes next is between two.
		time.Sleep(time.Minute + 500*time.Millisecond)
		// Two limits of one slot, so two places of four: the rest are free.
		if n := working(t, c, "a") + working(t, c, "b"); n > 2 {
			t.Fatalf("%d runs at work, with two slots to hold", n)
		}
		start := time.Now()
		begin(t, digest, b, "d") // of a lower priority than all that wait
		wait(t, digest, b, "d")
		// The two that are free may both be of a, which finds it by a Poll.
		if took := time.Since(start); took > 5*time.Second {
			t.Fatalf("a step under no limit took %v", took)
		}
		start = time.Now()
		begin(t, message, b, "m")
		before, _ := fetch.seen()
		wait(t, message, b, "m")
		after, _ := fetch.seen()
		if i := slices.Index(after[len(before):], "m first"); i != 0 {
			t.Fatalf("the message was fetched after %d of the history's", i)
		}
		// Each slot had one ahead of it, and was found free by a Poll at most.
		if took := time.Since(start); took > 14*time.Second {
			t.Fatalf("the message took %v", took)
		}
		// b dies, with whatever slots it has: by the end of a lease, both limits
		// are at work again, and the runs it had are the next of theirs.
		cutOff(cut)
		c.Kill("b")
		time.Sleep(31 * time.Second)
		fetched, _ := fetch.seen()
		judged, _ := judge.seen()
		time.Sleep(time.Minute)
		more, most := fetch.seen()
		if len(more)-len(fetched) < 20 || most != 1 {
			t.Fatalf("after b died, fetched %d in a minute, %d at once", len(more)-len(fetched), most)
		}
		evenMore, most := judge.seen()
		if len(evenMore)-len(judged) < 10 || most != 1 {
			t.Fatalf("after b died, judged %d in a minute, %d at once", len(evenMore)-len(judged), most)
		}
		// No run but the few that were begun first has been touched: in order,
		// each but b's once.
		ids := map[string]int{}
		for _, r := range more {
			ids[r]++
		}
		again := 0
		for _, n := range ids {
			again += n - 1
		}
		if firsts := slices.Sorted(maps.Keys(ids)); again > 2 || firsts[len(firsts)-2] != fmt.Sprintf("h%04d first", len(firsts)-2) {
			t.Fatalf("%d fetched again; %d fetched, up to %s", again, len(firsts), firsts[len(firsts)-2])
		}
	})
}

// working is how many runs the engine of a node works on.
func working(t *testing.T, c *proctest.Cluster, node string) int {
	t.Helper()
	n := 0
	for _, p := range c.Node(node).Processes() {
		if strings.HasPrefix(p.Label, "saga:") {
			n++
		}
	}
	return n
}

// ahead is a store whose clock runs ahead of the engines': it gives a slot
// to a run before its RetryAt by theirs.
type ahead struct {
	saga.Store
	by time.Duration
}

func (a *ahead) Claim(ctx context.Context, c saga.ClaimSpec) (saga.Claimed, error) {
	got, err := a.Store.Claim(ctx, c)
	for i, r := range got.Runs {
		if r.Limit != "" && !r.RetryAt.IsZero() {
			got.Runs[i].RetryAt = r.RetryAt.Add(a.by)
		}
	}
	return got, err
}

// early is a store whose clock runs ahead of the engines': it gives a run
// before its time by theirs. A claim takes it a moment.
type early struct {
	saga.Store
	by     time.Duration
	claims atomic.Int64
}

// moved is r with its times moved by by.
func (*early) moved(r saga.Record, by time.Duration) saga.Record {
	for _, at := range []*time.Time{&r.Wake, &r.RetryAt} {
		if !at.IsZero() {
			*at = at.Add(by)
		}
	}
	return r
}

func (s *early) Claim(ctx context.Context, c saga.ClaimSpec) (saga.Claimed, error) {
	s.claims.Add(1)
	time.Sleep(time.Millisecond)
	got, err := s.Store.Claim(ctx, c)
	for i, r := range got.Runs {
		got.Runs[i] = s.moved(r, s.by)
	}
	return got, err
}

func (s *early) Save(ctx context.Context, r saga.Record) (saga.Record, error) {
	r, err := s.Store.Save(ctx, s.moved(r, -s.by))
	return s.moved(r, s.by), err
}

// A run that waits for a slot, its backoff over, is given to the engine when
// its timer has come by the store's clock, and not yet by the engine's: the
// engine asks again when it comes, and not over and over until then.
// Guards I05.
func TestATimerByAClockAhead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		one := saga.Limit{Name: "one", Slots: 1}
		store := &early{Store: saga.Memory(), by: 2 * time.Second}
		release := make(chan struct{})
		holder := saga.Define[text]("holder", oneStep()...).Do(first, func(_ context.Context, r *run) error {
			<-release
			return r.Fire(evNext)
		}, saga.Under(one))
		d := saga.Define[text]("s", append(oneStep(), saga.From(first).On(evTimeout).To(done))...).
			Do(first, func(context.Context, *run) error { return errors.New("refused") },
				saga.Under(one), saga.Backoff(5*time.Second, 5*time.Second)).
			After(first, 10*time.Second, evTimeout)
		e := engine(t, proctest.New(t, "a").Node("a"), store, d, holder)
		at := func(after time.Duration, want saga.Status) {
			t.Helper()
			time.Sleep(after)
			if s, err := d.Get(t.Context(), e, "1"); err != nil || s.Status != want {
				t.Fatalf("%+v %v, want it %v", s, err, want)
			}
		}
		begin(t, d, e, "1")
		at(time.Second, saga.Active)
		begin(t, holder, e, "1") // holds the slot past the backoff and the timer
		at(6500*time.Millisecond, saga.Active)
		before := store.claims.Load()
		at(2400*time.Millisecond, saga.Active) // due by the store's clock for 1.9s
		if n := store.claims.Load() - before; n > 10 {
			t.Errorf("%d claims in 2.4s", n)
		}
		at(200*time.Millisecond, saga.Done)
		close(release)
		wait(t, holder, e, "1")
	})
}

// rarely starts an engine on n that asks the store of its own accord once a
// minute.
func rarely(t *testing.T, n *proc.Node, store saga.Store, sagas ...saga.Saga) *saga.Engine {
	t.Helper()
	e, err := saga.Start(n, saga.Config{Store: store, Poll: time.Minute}, sagas...)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// meddler is a store that calls meddle, once, before the next save that lets
// a run of the saga go.
type meddler struct {
	saga.Store
	saga   string
	meddle atomic.Pointer[func()]
}

func (m *meddler) Save(ctx context.Context, r saga.Record) (saga.Record, error) {
	if r.Saga == m.saga && r.Owner == "" {
		if f := m.meddle.Swap(nil); f != nil {
			(*f)()
		}
	}
	return m.Store.Save(ctx, r)
}

// A run under a limit does not wait for the engine's next Poll: not for its
// next attempt, nor for a slot that is free as it comes to wait for one.
// Guards I05.
func TestALimitedRunIsTakenInTime(t *testing.T) {
	one := saga.Limit{Name: "one", Slots: 1}
	timed := append(oneStep(), saga.From(first).On(evTimeout).To(timedOut))

	t.Run("its backoff over, its timer yet to come", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var tries []time.Duration
			start := time.Now()
			d := saga.Define[text]("s", timed...).Do(first, func(_ context.Context, r *run) error {
				if tries = append(tries, time.Since(start)); r.Attempt() < 3 {
					return errors.New("refused")
				}
				return r.Fire(evNext)
			}, saga.Under(one), saga.Backoff(time.Second, time.Second)).After(first, time.Hour, evTimeout)
			e := rarely(t, proctest.New(t, "a").Node("a"), saga.Memory(), d)
			begin(t, d, e, "1")
			wait(t, d, e, "1")
			if !slices.Equal(tries, []time.Duration{0, time.Second, 2 * time.Second}) {
				t.Fatalf("tried after %v", tries)
			}
		})
	})

	t.Run("its step come under a limit, its backoff over", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, store := proctest.New(t, "a", "b"), saga.Memory()
			was := saga.Define[text]("s", oneStep()...).
				Do(first, func(context.Context, *run) error { return errors.New("refused") }, saga.Backoff(time.Hour, time.Hour))
			begin(t, was, rarely(t, c.Node("a"), store, was), "1")
			synctest.Wait()
			c.Stop("a")
			time.Sleep(2 * time.Hour)
			var m meter
			is := saga.Define[text]("s", oneStep()...).Version(1).Do(first, m.effect(0), saga.Under(one))
			start := time.Now()
			wait(t, is, rarely(t, c.Node("b"), store, is), "1")
			if m.at[0] != start {
				t.Fatalf("tried after %v", m.at[0].Sub(start))
			}
		})
	})

	t.Run("a slot freed while it has a signal, by a clock ahead", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			holder := saga.Define[text]("holder", oneStep()...).Do(first, func(_ context.Context, r *run) error {
				<-release
				return r.Fire(evNext)
			}, saga.Under(one))
			var tries []time.Time
			d := saga.Define[text]("s", append(twoSteps(), saga.From(first).On(evTimeout).To(timedOut))...).
				Do(first, func(_ context.Context, r *run) error {
					if tries = append(tries, time.Now()); r.Attempt() == 1 {
						return errors.New("refused")
					}
					return r.Fire(evNext)
				}, saga.Under(one), saga.Backoff(time.Second, time.Second)).
				After(first, time.Hour, evTimeout).AcceptSignal(evGo)
			store := &meddler{Store: &early{Store: saga.Memory(), by: 500 * time.Millisecond}, saga: "s"}
			e := rarely(t, proctest.New(t, "a").Node("a"), store, d, holder)
			begin(t, d, e, "1")
			time.Sleep(100 * time.Millisecond)
			begin(t, holder, e, "1")
			time.Sleep(10 * time.Second) // it waits for the slot, its backoff over
			freed := func() {
				close(release)
				time.Sleep(10 * time.Millisecond) // the slot is free, and the run its engine's
			}
			store.meddle.Store(&freed)
			start := time.Now()
			if err := d.Notify(t.Context(), e, "1", evGo); err != nil { // first takes no go
				t.Fatal(err)
			}
			wait(t, d, e, "1")
			if len(tries) != 2 || tries[1].Sub(start) > 100*time.Millisecond {
				t.Fatalf("signalled at %v, tried at %v", start, tries)
			}
		})
	})
}

// A slot is held for an attempt of the effect, and for nothing else: not for
// a backoff, a wait for a signal or a timer; and neither a signal nor a timer
// needs one.
// Guards I14.
func TestASlotIsForTheEffect(t *testing.T) {
	one := saga.Limit{Name: "one", Slots: 1}
	hold := func(t *testing.T, n *proc.Node, store saga.Store) (release func()) {
		t.Helper()
		ch := make(chan struct{})
		holder := saga.Define[text]("holder", oneStep()...).Do(first, func(_ context.Context, r *run) error {
			<-ch
			return r.Fire(evNext)
		}, saga.Under(one))
		e, err := saga.Start(n, saga.Config{Store: store, Name: "holder"}, holder)
		if err != nil {
			t.Fatal(err)
		}
		begin(t, holder, e, "h")
		time.Sleep(2 * time.Second)
		if s, err := holder.Get(t.Context(), e, "h"); err != nil || s.Limit != "one" {
			t.Fatalf("the holder: %+v %v", s, err)
		}
		return sync.OnceFunc(func() { close(ch) })
	}

	t.Run("it is given on at once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var m meter
			d := saga.Define[text]("s", twoSteps()...).
				Do(first, m.effect(time.Second), saga.Under(one)).
				Do(second, m.effect(time.Hour))
			e, _ := start(t, d)
			synctest.Wait()
			from := time.Now()
			for i := range 10 {
				begin(t, d, e, fmt.Sprint(i))
			}
			time.Sleep(9*time.Second + time.Millisecond)
			if began, most := m.seen(); len(began) != 19 || most != 10 {
				t.Fatalf("after %v, %q", time.Since(from), began)
			}
		})
	})

	t.Run("a backoff holds none", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var m meter
			d := saga.Define[text]("s", oneStep()...).Do(first, func(ctx context.Context, r *run) error {
				if r.ID() == "fails" && r.Attempt() == 1 {
					return errors.New("refused")
				}
				return m.effect(time.Second)(ctx, r)
			}, saga.Under(one), saga.Backoff(time.Minute, time.Minute))
			e, _ := start(t, d)
			begin(t, d, e, "fails")
			synctest.Wait()
			begin(t, d, e, "next")
			start := time.Now()
			if wait(t, d, e, "next"); time.Since(start) > 2*time.Second {
				t.Fatalf("the next waited %v for a backoff", time.Since(start))
			}
			if s := wait(t, d, e, "fails"); s.Status != saga.Done || time.Since(start) < 59*time.Second || time.Since(start) > 63*time.Second {
				t.Fatalf("the one that failed: %+v after %v", s, time.Since(start))
			}
		})
	})

	t.Run("a backoff ends at its time, by the store's clock", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := &ahead{Store: saga.Memory(), by: 50 * time.Millisecond}
			var tries []time.Time
			var fence uint64
			d := saga.Define[text]("s", oneStep()...).Do(first, func(_ context.Context, r *run) error {
				tries = append(tries, time.Now())
				if fence = r.Fence(); r.Attempt() == 1 {
					return errors.New("refused")
				}
				return r.Fire(evNext)
			}, saga.Under(one), saga.Backoff(100*time.Millisecond, 100*time.Millisecond))
			e := engine(t, proctest.New(t, "a").Node("a"), store, d)
			begin(t, d, e, "1")
			wait(t, d, e, "1")
			// Claimed once for each, though by the engine's clock the second was
			// early.
			if len(tries) != 2 || tries[1].Sub(tries[0]) != 100*time.Millisecond || fence != 2 {
				t.Fatalf("tried at %v, last with fence %d", tries, fence)
			}
		})
	})

	t.Run("a wait holds none, and what ends it needs none", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := proctest.New(t, "a").Node("a")
			store := saga.Memory()
			d := saga.Define[text]("s", twoSteps()...).
				Do(first, func(_ context.Context, r *run) error { return r.Fire(evNext) }).
				Do(second, func(_ context.Context, r *run) error {
					switch r.ID() {
					case "done, signalled", "done, timed":
						return nil // it waits in the state
					}
					return errors.New("refused")
				}, saga.Under(one), saga.Backoff(24*time.Hour, 24*time.Hour)).
				Accept(evPaid, func(data text, p *wrapperspb.StringValue) { data.Value = p.Value }).
				After(second, time.Minute, evTimeout)
			e := engine(t, n, store, d)
			ids := []string{"done, signalled", "done, timed", "failing, signalled", "failing, timed"}
			for _, id := range ids {
				begin(t, d, e, id)
			}
			time.Sleep(5 * time.Second)
			release := hold(t, n, store)
			defer release()
			for _, id := range ids {
				if strings.HasSuffix(id, "signalled") {
					if err := d.Signal(t.Context(), e, id, evPaid, wrapperspb.String("paid")); err != nil {
						t.Fatal(err)
					}
				}
			}
			start := time.Now()
			for id, want := range map[string]state{ids[0]: done, ids[1]: timedOut, ids[2]: done, ids[3]: timedOut} {
				if s := wait(t, d, e, id); s.State != want || s.Limit != "" {
					t.Errorf("%s: %+v, want %s", id, s, want)
				}
			}
			if time.Since(start) > time.Minute {
				t.Errorf("they took %v, with the slot held", time.Since(start))
			}
		})
	})

	t.Run("a signal before the first attempt waits for it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := proctest.New(t, "a").Node("a")
			store := saga.Memory()
			log := &claimLog{Store: store}
			var m meter
			d := saga.Define[text]("s", twoSteps()...).
				Do(first, m.effect(0)).
				Do(second, func(_ context.Context, r *run) error {
					r.Data.Value += "tried"
					return nil
				}, saga.Under(one)).
				Accept(evPaid, func(data text, p *wrapperspb.StringValue) { data.Value += ", " + p.Value }).
				After(second, time.Minute, evTimeout)
			release := hold(t, n, store)
			e := engine(t, n, log, d)
			begin(t, d, e, "1")
			time.Sleep(10 * time.Second)
			if err := d.Signal(t.Context(), e, "1", evPaid, wrapperspb.String("paid")); err != nil {
				t.Fatal(err)
			}
			from := time.Now()
			time.Sleep(2 * time.Minute) // past its timer as well
			if s, err := d.Get(t.Context(), e, "1"); err != nil || s.State != second || s.Limit != "one" || s.Data.Value != "" {
				t.Fatalf("with no slot yet: %+v %v", s, err)
			}
			// Meanwhile the store is asked as often as by an engine at rest.
			if asked := log.since(from); len(asked) > 124 {
				t.Fatalf("the store was asked %d times in two minutes", len(asked))
			}
			release()
			if s := wait(t, d, e, "1"); s.State != done || s.Data.Value != "tried, paid" {
				t.Fatalf("%+v", s)
			}
		})
	})
}

// The slot of an engine that died, or is cut off from the store, is another
// run's once the lease ends.
// Guards I14.
func TestASlotIsFreedByItsLease(t *testing.T) {
	for how, lose := range map[string]func(*proctest.Cluster){
		"dies":       func(c *proctest.Cluster) { c.Kill("a") },
		"is cut off": func(*proctest.Cluster) {},
	} {
		t.Run(how, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var m meter
				c := proctest.New(t, "a", "b")
				store := saga.Memory()
				cut := &flaky{Store: store}
				d := saga.Define[text]("s", oneStep()...).Do(first, func(ctx context.Context, r *run) error {
					if r.Process().Node().ID().Name == "a" {
						return m.effect(time.Hour)(ctx, r)
					}
					return m.effect(time.Second)(ctx, r)
				}, saga.Under(saga.Limit{Name: "one", Slots: 1}))
				a := engine(t, c.Node("a"), cut, d)
				synctest.Wait()
				begin(t, d, a, "1")
				synctest.Wait()
				start := time.Now()
				b := engine(t, c.Node("b"), store, d)
				begin(t, d, b, "2")
				cutOff(cut)
				lose(c)
				wait(t, d, b, "1")
				wait(t, d, b, "2")
				began, most := m.seen()
				if took := time.Since(start); most != 1 || took < 30*time.Second || took > 34*time.Second || !slices.Equal(began, []string{"1 first", "1 first", "2 first"}) {
					t.Fatalf("after %v, %q, %d at once", took, began, most)
				}
			})
		})
	}
}

// The slots of a limit are given its Spacing apart, whichever engines they go
// to, and no later than a run is there for one.
// Guards I15.
func TestSpacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m meter
		const spacing = 1500 * time.Millisecond
		c := proctest.New(t, "a", "b")
		store := saga.Memory()
		limit := saga.Limit{Name: "spaced", Slots: 3, Spacing: spacing}
		d := saga.Define[text]("s", oneStep()...).Do(first, m.effect(2*time.Second), saga.Under(limit))
		other := saga.Define[text]("other", oneStep()...).Do(first, step(""), saga.Under(saga.Limit{Name: "at once", Slots: 2}))
		a, b := engine(t, c.Node("a"), store, d, other), engine(t, c.Node("b"), store, d)
		const runs = 12
		for i := range runs {
			begin(t, d, []*saga.Engine{a, b}[i%2], fmt.Sprint(i))
		}
		for i := range runs {
			wait(t, d, a, fmt.Sprint(i))
		}
		if _, most := m.seen(); most != 2 { // two seconds each, 1.5 apart
			t.Fatalf("%d at once", most)
		}
		for i := 1; i < runs; i++ {
			if apart := m.at[i].Sub(m.at[i-1]); apart < spacing || apart > spacing+10*time.Millisecond {
				t.Fatalf("the %d'th began %v after the one before", i, apart)
			}
		}
		if got, err := c.Node("a").Inspect(t.Context(), a.PID()); err != nil || got["limit spaced"] != "3, 1.5s apart" || got["limit at once"] != "2" {
			t.Fatalf("inspect: %v %v", got, err)
		}
	})
}

// calls counts what is asked of a store.
type calls struct {
	saga.Store
	mu sync.Mutex
	n  map[string]int
}

func (c *calls) count(op string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n[op]++
}

func (c *calls) Claim(ctx context.Context, spec saga.ClaimSpec) (saga.Claimed, error) {
	c.count("claim")
	return c.Store.Claim(ctx, spec)
}

func (c *calls) Save(ctx context.Context, r saga.Record) (saga.Record, error) {
	c.count("save")
	return c.Store.Save(ctx, r)
}

// A run with no limit costs what it did: a claim, and a save before each
// effect but the first and at its end. A step under a limit costs a claim
// more. An engine whose limit has no slot asks no more often than one at
// rest.
func TestWhatALimitCosts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		one := saga.Limit{Name: "one", Slots: 1}
		for name, tc := range map[string]struct {
			under [2][]saga.StepOption // of the first step, and the second
			want  map[string]int
		}{
			"none":   {want: map[string]int{"claim": 1, "save": 2}},
			"second": {[2][]saga.StepOption{nil, {saga.Under(one)}}, map[string]int{"claim": 3, "save": 2}},
			"first":  {[2][]saga.StepOption{{saga.Under(one)}, nil}, map[string]int{"claim": 2, "save": 2}},
		} {
			store := &calls{Store: saga.Memory(), n: map[string]int{}}
			var m meter
			d := saga.Define[text]("s", twoSteps()...).Do(first, m.effect(time.Millisecond), tc.under[0]...).Do(second, m.effect(time.Millisecond), tc.under[1]...)
			e := engine(t, proctest.New(t, name).Node(name), store, d)
			synctest.Wait()
			store.mu.Lock()
			clear(store.n) // of the claim it starts with
			store.mu.Unlock()
			begin(t, d, e, "1")
			time.Sleep(100 * time.Millisecond) // before the next tick
			store.mu.Lock()
			// The claim more: for the slot, and for the one it gave back.
			if !maps.Equal(store.n, tc.want) {
				t.Errorf("%s: the store was asked %v, want %v", name, store.n, tc.want)
			}
			store.mu.Unlock()
		}
	})
}

// A program of a lower version does not know that a step came under a limit,
// in a rolling deploy: it begins runs, works on one, and has some that are to
// be tried again later, and no more than the limit's slots are at the step all
// the same.
// Guards I07, I14.
func TestALimitHoldsThroughADeploy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m meter
		c := proctest.New(t, "old", "new")
		store := saga.Memory()
		program := func(version uint64, under ...saga.StepOption) *saga.Definition[state, text] {
			return saga.Define[text]("s", twoSteps()...).Version(version).
				Do(first, func(_ context.Context, r *run) error {
					if strings.HasPrefix(r.ID(), "late") && r.Attempt() == 1 {
						return errors.New("not yet")
					}
					return r.Fire(evNext)
				}, saga.Backoff(13*time.Second, 13*time.Second)).
				Do(second, m.effect(10*time.Second), under...)
		}
		old := program(1)
		was := small(t, c.Node("old"), store, 1, old)
		for i := range 5 {
			begin(t, old, was, fmt.Sprint("late ", i))
			time.Sleep(300 * time.Millisecond)
		}
		for i := range 3 {
			begin(t, old, was, fmt.Sprint("before ", i))
			time.Sleep(time.Millisecond)
		}
		time.Sleep(time.Second) // the old program is at the step
		now := program(2, saga.Under(saga.Limit{Name: "one", Slots: 1}))
		is := engine(t, c.Node("new"), store, now)
		for i := range 3 {
			time.Sleep(7 * time.Second)
			begin(t, old, was, fmt.Sprint("by old ", i))
			begin(t, now, is, fmt.Sprint("by new ", i))
		}
		for i := range 3 {
			for _, by := range []string{"before ", "by old ", "by new "} {
				if s := wait(t, now, is, fmt.Sprint(by, i)); s.Status != saga.Done {
					t.Fatalf("%+v", s)
				}
			}
		}
		for i := range 5 {
			wait(t, now, is, fmt.Sprint("late ", i))
		}
		if began, most := m.seen(); most != 1 || len(began) != 14 {
			t.Fatalf("%d at the step at once; %q", most, began)
		}
	})
}

// A newer version that keeps the limits leaves the older program its runs, as
// one with no limit does: those it begins once the newer is gone again are run.
// Guards I07.
func TestANewerVersionWithTheSameLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m meter
		c := proctest.New(t, "old", "new")
		store := saga.Memory()
		program := func(version uint64) *saga.Definition[state, text] {
			return saga.Define[text]("s", oneStep()...).Version(version).
				Do(first, m.effect(time.Second), saga.Under(saga.Limit{Name: "one", Slots: 1}))
		}
		old, now := program(1), program(2)
		was := engine(t, c.Node("old"), store, old)
		synctest.Wait() // it has asked the store, which knows its limits now
		is := engine(t, c.Node("new"), store, now)
		for i := range 3 {
			begin(t, old, was, fmt.Sprint("by old ", i))
			begin(t, now, is, fmt.Sprint("by new ", i))
		}
		for i := range 3 {
			wait(t, old, was, fmt.Sprint("by old ", i))
			wait(t, now, is, fmt.Sprint("by new ", i))
		}
		c.Stop("new")
		begin(t, old, was, "after it")
		if s := wait(t, old, was, "after it"); s.Status != saga.Done {
			t.Fatalf("%+v", s)
		}
		if began, most := m.seen(); most != 1 || len(began) != 7 {
			t.Fatalf("%d at the step at once; %q", most, began)
		}
	})
}

// A program that has gone back to the version before the limit's is told, once,
// that its runs are left to the newer one; and one at a version after that,
// with no limit, is given them all.
// Guards I07.
func TestALimitTakenBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log logs
		c := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, "new", "old", "next")
		store := saga.Memory()
		program := func(version uint64, under ...saga.StepOption) *saga.Definition[state, text] {
			return saga.Define[text]("s", oneStep()...).Version(version).Do(first, step(""), under...)
		}
		now := program(2, saga.Under(saga.Limit{Name: "one", Slots: 1}))
		is := engine(t, c.Node("new"), store, now)
		begin(t, now, is, "by new")
		wait(t, now, is, "by new")
		c.Stop("new")

		old := program(1)
		was := engine(t, c.Node("old"), store, old)
		created, err := old.Begin(t.Context(), was, "by new", wrapperspb.String(""))
		if synctest.Wait(); created || err != nil || log.count("left to a newer version") != 0 {
			t.Fatalf("begun again: %v %v, and warned of it", created, err)
		}
		for i := range 3 {
			begin(t, old, was, fmt.Sprint("by old ", i))
		}
		time.Sleep(time.Minute)
		if all, own := log.count("left to a newer version"), log.count(" saga=s version=1\n"); all != 1 || own != 1 {
			t.Fatalf("warned %d times, %d of them of this saga", all, own)
		}
		for i := range 3 {
			if s, err := old.Get(t.Context(), was, fmt.Sprint("by old ", i)); err != nil || s.Status != saga.Active {
				t.Fatalf("%+v %v", s, err)
			}
		}
		next := program(3)
		e := engine(t, c.Node("next"), store, next)
		for i := range 3 {
			wait(t, next, e, fmt.Sprint("by old ", i))
		}
	})
}

// A run that waits for a slot of a limit its saga no longer has goes on with
// none, and one whose step came under another waits for that.
// Guards I05.
func TestALimitThatChanged(t *testing.T) {
	one := saga.Limit{Name: "one", Slots: 1}
	another := []saga.StepOption{saga.Under(saga.Limit{Name: "another", Slots: 1})}
	still := saga.Define[text]("other", oneStep()...).Do(first, step(""), saga.Under(one))
	for name, tc := range map[string]struct {
		under  []saga.StepOption
		want   string
		others []saga.Saga
	}{
		"to none":                              {},
		"to another":                           {another, "another", nil},
		"to none, another saga still under":    {nil, "", []saga.Saga{still}},
		"to another, another saga still under": {another, "another", []saga.Saga{still}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var m meter
				c := proctest.New(t, "a", "b", "c", "d")
				store := saga.Memory()
				cut := &flaky{Store: store}
				was := saga.Define[text]("s", oneStep()...).
					Do(first, m.effect(time.Hour), saga.Under(one))
				a := engine(t, c.Node("a"), store, was)
				begin(t, was, a, "1")
				begin(t, was, a, "2")
				synctest.Wait()
				c.Stop("a")
				is := saga.Define[text]("s", oneStep()...).Version(1).Do(first, m.effect(time.Minute), tc.under...)
				b := engine(t, c.Node("b"), store, append(tc.others, is)...)
				time.Sleep(2 * time.Second)
				if s, err := is.Get(t.Context(), b, "1"); err != nil || s.Limit != tc.want {
					t.Fatalf("%+v %v", s, err)
				}
				// It goes on as well if its engine is stopped, or dies, with it.
				c.Stop("b")
				small(t, c.Node("c"), cut, 64, append(tc.others, is)...)
				time.Sleep(2 * time.Second)
				cutOff(cut)
				c.Kill("c")
				b = engine(t, c.Node("d"), store, append(tc.others, is)...)
				wait(t, is, b, "1")
				wait(t, is, b, "2")
			})
		})
	}
}

// The steps and undos of a Sequence may be under a limit, as any state's
// effect.
func TestASequenceUnderALimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limit := saga.Limit{Name: "one", Slots: 1}
		var under []string
		var d *saga.Definition[saga.Stage, text]
		var e *saga.Engine
		look := func(name string, err error) saga.Effect[saga.Stage, text] {
			return func(ctx context.Context, r *stage) error {
				s, gerr := d.Get(ctx, e, r.ID())
				under = append(under, name+" "+s.Limit)
				return errors.Join(err, gerr)
			}
		}
		var err error
		d, err = saga.Sequence("order",
			saga.Step("reserve", look("reserve", nil), saga.Under(limit)).Undo(look("release", nil), saga.Under(limit)),
			saga.Step("charge", look("charge", saga.Permanent(errors.New("refused")))))
		if err != nil {
			t.Fatal(err)
		}
		e = engine(t, proctest.New(t, "a").Node("a"), saga.Memory(), d)
		if _, err := d.Begin(t.Context(), e, "1", wrapperspb.String("")); err != nil {
			t.Fatal(err)
		}
		if s, err := d.Wait(bounded(t), e, "1"); err != nil || s.State != saga.StageFailed {
			t.Fatalf("%+v %v", s, err)
		}
		if want := []string{"reserve one", "charge ", "release one"}; !slices.Equal(under, want) {
			t.Fatalf("ran %q, want %q", under, want)
		}
	})
}

// Guards I09.
func TestStartRefusesALimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		under := func(name string, l saga.Limit) *saga.Definition[state, text] {
			return saga.Define[text](name, twoSteps()...).Do(first, step(""), saga.Under(l))
		}
		for want, sagas := range map[string][]saga.Saga{
			"saga x: first: a Limit needs a Name": {under("x", saga.Limit{})},
			"UTF-8 with no NUL, at least one":     {under("x", saga.Limit{Name: "\x00", Slots: 1})},
			"at least one slot":                   {under("x", saga.Limit{Name: "l"})},
			"Name, UTF-8":                         {under("x", saga.Limit{Slots: 1})},
			"no negative Spacing":                 {under("x", saga.Limit{Name: "l", Slots: 1, Spacing: -1})},
			"first: an effect is under one limit at most, not 2": {saga.Define[text]("x", twoSteps()...).
				Do(first, step(""), saga.Under(saga.Limit{Name: "l", Slots: 1}), saga.Under(saga.Limit{Name: "m", Slots: 1}))},
			`two limits named "l"`: {under("x", saga.Limit{Name: "l", Slots: 1}), under("y", saga.Limit{Name: "l", Slots: 2})},
			"not -3":               {saga.Define[text]("x", twoSteps()...).Priority(saga.Lowest - 1)},
		} {
			if _, err := saga.Start(n, saga.Config{Store: saga.Memory()}, sagas...); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("want %q, got %v", want, err)
			}
		}
	})
}
