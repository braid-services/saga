package saga_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc/proctest"
	"braid.services/saga"
)

// FuzzEngines runs one saga on three nodes, an engine on each, that share a
// store, through the operations the input spells, two bytes each: runs
// begun, signalled and resumed through any node, with effects that take
// time, some longer than a lease, and fail for a while or for good; nodes
// stopped, killed and restarted; a node's way to the store cut, made to
// hang, made slow, so that a write lands after its caller gave up on it,
// and healed; and time going by. Then it heals everything, lets the
// cluster go quiet, and checks what the package promises: every run ended,
// is stuck, or waits for a signal with none unseen; no save landed under an
// epoch not the run's; each visit to a state with an effect had it run;
// each attempt's key names a visit the run made; no two attempts of a run
// overlap; nothing a failed attempt wrote to the run's data was kept; each
// signal sent was taken once or waits; no claim passed over a run for one
// behind it, and no run lost its place but by waiting; and no more attempts
// were under the limit at once than it has slots, which were given its
// spacing apart. synctest fails a run that leaves a goroutine blocked once
// the cluster stops.
// Guards I01, I02, I03, I04, I05, I13, I14, I15.
func FuzzEngines(f *testing.F) {
	for _, seed := range [][]byte{
		{},                                    // nothing
		{0, 0, 6, 120},                        // a run that waits out b's timer
		{0, 1, 1, 1, 6, 60},                   // a run paid while in a: the signal waits for b
		{0, 0, 6, 2, 2, 4, 2, 8, 1, 0, 6, 60}, // notes through b and c, taken in b, then paid
		{0, 48, 6, 120},                       // a fails for good: Otherwise to failed
		{0, 216, 1, 0, 6, 100, 7, 0, 6, 60},   // c fails for good: stuck, then resumed
		{0, 13, 1, 1, 6, 60},                  // a fails once, paid while it waits to try again
		{0, 1, 3, 3, 6, 80, 3, 0, 6, 60},      // a's way to the store cut while it works, then healed
		{0, 2, 3, 6, 6, 80, 3, 0},             // a's way to the store hangs while it works
		{0, 2, 4, 0, 6, 80, 4, 0},             // a stopped while it works, then restarted
		{0, 2, 5, 0, 6, 80, 5, 0},             // a killed while it works, then restarted
		{0, 1, 0, 5, 1, 9, 6, 60},             // one run begun through a and b, paid through c
		{0, 1, 6, 2, 3, 9, 6, 200, 3, 0},      // a's save lands after its lease, when b has the run
		{0, 2, 6, 2, 3, 3, 6, 200, 3, 0},      // a cut off while an effect longer than a lease runs
		{0, 0, 6, 120, 1, 0, 6, 20},           // paid while in late, which waits for nothing else
		{0, 8, 0, 5, 0, 50, 0, 11, 6, 200},    // four runs of as many priorities, for two slots
		{0, 8, 0, 5, 0, 2, 5, 0, 6, 200},      // a killed with the slots, and one more run begun
		{0, 8, 0, 5, 3, 3, 0, 2, 6, 200},      // a cut off with the slots, and one more run begun
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, ops []byte) {
		synctest.Test(t, func(t *testing.T) { newFuzzWorld(t).run(ops) })
	})
}

// The fuzzer's saga: a takes time and fails for a while, or for good, to
// failed; b waits for paid, taking notes as they come, until its timer, and
// late then waits for paid with no timer; c fails for a while, or for
// good, and is then stuck. a and c are under one limit. A failed attempt
// writes "!" to the run's data.
type fstate string

const (
	fA      fstate = "a"
	fB      fstate = "b"
	fLate   fstate = "late"
	fC      fstate = "c"
	fDone   fstate = "done"
	fFailed fstate = "failed"
)

var (
	fNext    = saga.NewEvent[saga.Unit]("next")
	fFail    = saga.NewEvent[saga.Unit]("fail")
	fPaid    = saga.NewEvent[*wrapperspb.StringValue]("paid")
	fNote    = saga.NewEvent[*wrapperspb.StringValue]("note")
	fTimeout = saga.NewEvent[saga.Unit]("timeout")

	fuzzLimit = saga.Limit{Name: "fz", Slots: 2, Spacing: 3 * time.Second}

	fuzzNodes = []string{"a", "b", "c"}
)

// The operations, an input's even bytes modulo opCount; the byte after each
// is its argument.
const (
	opBegin  = iota // run arg%4 through node arg/4%3, its priority arg%5, its plan the rest of arg
	opPaid          // a paid signal to run arg%4 through node arg/4%3
	opNote          // a note to run arg%4 through node arg/4%3
	opStore         // node arg%3's way to the store: healed, cut, hanging or slow, by arg/3%4
	opStop          // node arg%3 stopped, or restarted if it is down
	opKill          // node arg%3 killed, or restarted if it is down
	opSleep         // arg half-seconds go by
	opResume        // run arg%4 resumed through node arg/4%3
	opCount
)

// plan is how a run's effects go: how many of a's attempts fail before one
// works (4 or more: a fails for good), how many of c's (3: c fails for
// good), and how long each attempt takes, 0, 7s, or 40s, longer than a
// lease.
type plan struct {
	aFails, cFails int
	takes          time.Duration
}

// attempt is one run of an effect.
type attempt struct {
	run, key   string
	state      fstate
	start, end time.Time
}

type fuzzWorld struct {
	t       *testing.T
	c       *proctest.Cluster
	mem     saga.Store
	stores  map[string]*fuzzStore
	engines map[string]*saga.Engine // the running nodes'
	def     *saga.Definition[fstate, text]
	signals int // payloads sent, for their ids

	mu       sync.Mutex
	plans    map[string]plan
	tries    map[string]int             // attempts of a run's state, by "run/state"
	attempts []attempt                  // ended
	visits   map[string]map[string]bool // each run's visits, "state/visit", by the records written
	sent     map[string]string          // the run each signal Signal took went to, by payload id
	given    time.Time                  // when the last slot was
	broken   []string
}

func newFuzzWorld(t *testing.T) *fuzzWorld {
	w := &fuzzWorld{
		t: t, c: proctest.New(t, fuzzNodes...), mem: saga.Memory(),
		stores: map[string]*fuzzStore{}, engines: map[string]*saga.Engine{},
		plans: map[string]plan{}, tries: map[string]int{}, visits: map[string]map[string]bool{}, sent: map[string]string{},
	}
	apply := func(data text, p *wrapperspb.StringValue) { data.Value += "|" + p.Value + ";" }
	w.def = saga.Define[text]("fz",
		saga.Initial(fA),
		saga.From(fA).On(fNext).To(fB),
		saga.From(fA).On(fFail).To(fFailed),
		saga.From(fB).On(fPaid).To(fC),
		saga.From(fB).On(fNote).Stay(),
		saga.From(fB).On(fTimeout).To(fLate),
		saga.From(fLate).On(fPaid).To(fC),
		saga.From(fLate).On(fNote).Stay(),
		saga.From(fC).On(fNext).To(fDone),
	).
		Do(fA, w.effect(fA), saga.Attempts(4), saga.Backoff(time.Second, 4*time.Second), saga.Otherwise(fFail), saga.Under(fuzzLimit)).
		Do(fB, w.effect(fB)).
		Do(fC, w.effect(fC), saga.Attempts(3), saga.Backoff(time.Second, 2*time.Second), saga.Under(fuzzLimit)).
		After(fB, 40*time.Second, fTimeout).
		Accept(fPaid, apply).
		Accept(fNote, apply)
	for _, n := range fuzzNodes {
		w.stores[n] = &fuzzStore{Store: w.mem, w: w}
		w.start(n)
	}
	synctest.Wait()
	return w
}

func (w *fuzzWorld) start(node string) {
	e, err := saga.Start(w.c.Node(node), saga.Config{Store: w.stores[node]}, w.def)
	if err != nil {
		w.t.Fatalf("start %s's engine: %v", node, err)
	}
	w.engines[node] = e
}

// effect notes each attempt, takes the run's time unless its ctx ends, and
// fails as the run's plan says.
func (w *fuzzWorld) effect(st fstate) saga.Effect[fstate, text] {
	return func(ctx context.Context, r *run2) error {
		w.mu.Lock()
		p := w.plans[r.ID()]
		w.tries[r.ID()+"/"+string(st)]++
		try := w.tries[r.ID()+"/"+string(st)]
		w.mu.Unlock()
		a := attempt{run: r.ID(), key: r.Key(), state: st, start: time.Now()}
		defer func() {
			a.end = time.Now()
			w.mu.Lock()
			w.attempts = append(w.attempts, a)
			w.mu.Unlock()
		}()
		select {
		case <-time.After(p.takes):
		case <-ctx.Done():
			return ctx.Err()
		}
		switch {
		case st == fA && try <= p.aFails, st == fC && try <= p.cFails:
			r.Data.Value += "!"
			return errors.New(string(st) + " fails")
		case st == fB:
			return nil // b waits
		}
		return r.Fire(fNext)
	}
}

type run2 = saga.Run[fstate, text]

func (w *fuzzWorld) run(ops []byte) {
	for i := 0; i+1 < len(ops); i += 2 {
		w.op(ops[i]%opCount, int(ops[i+1]))
		synctest.Wait()
	}
	for _, n := range fuzzNodes {
		w.stores[n].set(storeOK)
		if w.engines[n] == nil {
			w.c.Restart(n)
			w.start(n)
		}
	}
	// Long enough for every run to settle: slow writes land, leases run out,
	// b's timer fires, and a's and c's attempts are spent, two at once.
	time.Sleep(25 * time.Minute)
	synctest.Wait()
	w.check()
}

// op does one operation. A call through an engine is given 5s, which a
// hanging store takes.
func (w *fuzzWorld) op(op byte, arg int) {
	ctx, cancel := context.WithTimeout(w.t.Context(), 5*time.Second)
	defer cancel()
	id, node := "r"+strconv.Itoa(arg%4), fuzzNodes[arg/4%3]
	e := w.engine(node)
	if e == nil && op != opStore && op != opStop && op != opKill && op != opSleep {
		return // every node is down
	}
	switch op {
	case opBegin:
		w.mu.Lock()
		if _, ok := w.plans[id]; !ok {
			w.plans[id] = plan{aFails: arg / 12 % 6, cFails: arg / 72 % 4, takes: []time.Duration{0, 7 * time.Second, 40 * time.Second}[arg%3]}
		}
		w.mu.Unlock()
		_, _ = w.def.Begin(ctx, e, id, wrapperspb.String(""), saga.WithPriority(saga.Priority(arg%5)+saga.Lowest))
	case opPaid, opNote:
		ev := fPaid
		if op == opNote {
			ev = fNote
		}
		w.signals++
		pid := "p" + strconv.Itoa(w.signals)
		if w.def.Signal(ctx, e, id, ev, wrapperspb.String(pid)) == nil {
			w.mu.Lock()
			w.sent[pid] = id
			w.mu.Unlock()
		}
	case opStore:
		w.stores[fuzzNodes[arg%3]].set(arg / 3 % 4)
	case opStop, opKill:
		n := fuzzNodes[arg%3]
		switch {
		case w.engines[n] == nil:
			w.c.Restart(n)
			w.start(n)
		case op == opStop:
			delete(w.engines, n)
			w.c.Stop(n)
		default:
			delete(w.engines, n)
			w.c.Kill(n)
		}
	case opSleep:
		time.Sleep(time.Duration(arg) * 500 * time.Millisecond)
	case opResume:
		_ = w.def.Resume(ctx, e, id)
	}
}

// engine is node's engine, or a running node's if it is down, or nil if
// every node is: an engine's methods need only its store.
func (w *fuzzWorld) engine(node string) *saga.Engine {
	if e := w.engines[node]; e != nil {
		return e
	}
	for _, n := range fuzzNodes {
		if e := w.engines[n]; e != nil {
			return e
		}
	}
	return nil
}

// broke records a promise broken, named first. Called with w.mu held.
func (w *fuzzWorld) broke(format string, args ...any) {
	w.broken = append(w.broken, fmt.Sprintf(format, args...))
}

// visit notes the visit r is in, as a record written has it.
func (w *fuzzWorld) visit(r saga.Record) {
	if w.visits[r.ID] == nil {
		w.visits[r.ID] = map[string]bool{}
	}
	w.visits[r.ID][r.State+"/"+strconv.FormatUint(r.Visit, 10)] = true
}

// claimed checks what a Claim of at most n took, of the runs as they were
// before it. Called with w.mu held.
func (w *fuzzWorld) claimed(was []saga.Record, got []saga.Record, n int) {
	now := time.Now()
	ahead := func(a, b saga.Record) bool {
		return a.Priority > b.Priority || a.Priority == b.Priority && a.Since.Before(b.Since)
	}
	held := 0
	left := map[string]saga.Record{} // the runs that could have been taken
	for _, r := range was {
		switch {
		case r.LeaseUntil.After(now):
			if r.Limit != "" {
				held++
			}
		case r.Status == saga.Active:
			left[r.ID] = r
		}
	}
	slots := 0
	for _, r := range got {
		delete(left, r.ID)
		if r.Limit != "" {
			slots++
		}
	}
	if slots > 0 {
		if apart := now.Sub(w.given); held+slots > fuzzLimit.Slots || slots > 1 || apart < fuzzLimit.Spacing {
			w.broke("Spacing: %d slots given, with %d held, %v after the last", slots, held, apart)
		}
		w.given = now
	}
	for _, r := range left {
		due := !r.Wake.IsZero() && !r.Wake.After(now) || len(r.Inbox) > 0 && r.Inbox[len(r.Inbox)-1].Seq > r.Seen
		waits := !due && r.Limit != "" && !r.RetryAt.After(now)
		for _, c := range got {
			if ahead(r, c) && (due || waits && c.Limit != "") {
				w.broke("Order: run %s was passed over for %s", r.ID, c.ID)
			}
		}
		if len(got) < n && (due || waits && held+slots < fuzzLimit.Slots && now.Sub(w.given) >= fuzzLimit.Spacing) {
			w.broke("Order: run %s was left, with a place for it", r.ID)
		}
	}
}

func (w *fuzzWorld) check() {
	ctx := w.t.Context()
	w.mu.Lock()
	defer w.mu.Unlock()
	under := slices.DeleteFunc(slices.Clone(w.attempts), func(a attempt) bool { return a.state == fB })
	for _, a := range under {
		n := 0
		for _, b := range under {
			if !b.start.After(a.start) && b.end.After(a.start) {
				n++
			}
		}
		if n > fuzzLimit.Slots {
			w.broke("Limit: %d attempts were under it as that of %s began", n, a.key)
		}
	}
	effects := map[string]bool{string(fA): true, string(fB): true, string(fC): true} // late has none
	for id := range w.plans {
		r, ok, err := w.mem.Get(ctx, "fz", id)
		if err != nil || !ok {
			continue // never begun: its Begin met a store cut off
		}
		unseen := len(r.Inbox) > 0 && r.Inbox[len(r.Inbox)-1].Seq > r.Seen
		if r.Owner != "" || r.Status == saga.Active && (r.State != string(fLate) || unseen) {
			w.broke("Settled: run %s is %v in %s, owned by %q, %d signals waiting, once all is quiet", id, r.Status, r.State, r.Owner, len(r.Inbox))
		}
		for v := range w.visits[id] {
			state, _, _ := strings.Cut(v, "/")
			key := "fz/" + id + "/" + v
			if effects[state] && !slices.ContainsFunc(w.attempts, func(a attempt) bool { return a.key == key }) {
				w.broke("AtLeastOnce: run %s's visit %s had no attempt of its effect", id, v)
			}
		}
		var mine []attempt
		for _, a := range w.attempts {
			if a.run != id {
				continue
			}
			mine = append(mine, a)
			if rest, ok := strings.CutPrefix(a.key, "fz/"+id+"/"); !ok || !w.visits[id][rest] || !strings.HasPrefix(rest, string(a.state)+"/") {
				w.broke("Keys: an attempt of run %s's %s has key %q, of no visit the run made", id, a.state, a.key)
			}
		}
		slices.SortFunc(mine, func(a, b attempt) int { return a.start.Compare(b.start) })
		for i := 1; i < len(mine); i++ {
			if mine[i].start.Before(mine[i-1].end) {
				w.broke("OneAtATime: run %s's attempts of %s and %s overlap", id, mine[i-1].key, mine[i].key)
			}
		}
		data := &wrapperspb.StringValue{}
		_ = proto.Unmarshal(r.Data, data)
		if strings.Contains(data.Value, "!") {
			w.broke("Rollback: run %s kept what a failed attempt wrote: %q", id, data.Value)
		}
		for pid, to := range w.sent {
			if to != id {
				continue
			}
			n := strings.Count(data.Value, "|"+pid+";")
			for _, s := range r.Inbox {
				p := &wrapperspb.StringValue{}
				if proto.Unmarshal(s.Payload, p) == nil && p.Value == pid {
					n++
				}
			}
			if n != 1 {
				w.broke("SignalsOnce: signal %s to run %s was taken or kept %d times", pid, id, n)
			}
		}
	}
	if len(w.broken) > 0 {
		w.t.Fatalf("%q", w.broken)
	}
}

// What a node's way to the store does.
const (
	storeOK   = iota
	storeCut  // every call fails at once
	storeHang // every call waits for its ctx to end, or the way to heal
	storeSlow // every call reaches the store slowAfter it was made, whatever its ctx
)

// slowAfter is longer than a lease: a write made slow lands after its
// caller has given its run up.
const slowAfter = 40 * time.Second

var errCut = errors.New("fuzz: the store is cut off")

// fuzzStore is a node's way to the shared store. It notes each record
// written, and checks that a save lands only under the run's epoch.
type fuzzStore struct {
	saga.Store
	w *fuzzWorld

	mu     sync.Mutex
	mode   int
	healed chan struct{} // closed when a hang ends
}

func (s *fuzzStore) set(mode int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case mode == storeHang && s.mode != storeHang:
		s.healed = make(chan struct{})
	case mode != storeHang && s.mode == storeHang:
		close(s.healed)
	}
	s.mode = mode
}

// way fails or waits as the mode says, and says whether the call is slow;
// nil lets the call through.
func (s *fuzzStore) way(ctx context.Context) (slow bool, err error) {
	for {
		s.mu.Lock()
		mode, healed := s.mode, s.healed
		s.mu.Unlock()
		switch mode {
		case storeCut:
			return false, errCut
		case storeHang:
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-healed:
			}
		default:
			return mode == storeSlow, nil
		}
	}
}

// call makes f's call to the shared store through the node's way to it. A
// slow call lands slowAfter it was made, whether or not its caller, whose
// ctx may end first, still waits for it.
func call[T any](s *fuzzStore, ctx context.Context, f func(context.Context) (T, error)) (T, error) {
	var none T
	slow, err := s.way(ctx)
	if err != nil {
		return none, err
	}
	if !slow {
		s.w.mu.Lock()
		defer s.w.mu.Unlock()
		return f(ctx)
	}
	type result struct {
		v   T
		err error
	}
	landed := make(chan result, 1)
	go func() {
		time.Sleep(slowAfter)
		s.w.mu.Lock()
		defer s.w.mu.Unlock()
		v, err := f(context.WithoutCancel(ctx))
		landed <- result{v, err}
	}()
	select {
	case r := <-landed:
		return r.v, r.err
	case <-ctx.Done():
		return none, ctx.Err()
	}
}

// found is a Create's or a Get's record, and its bool.
type found struct {
	r  saga.Record
	ok bool
}

func (s *fuzzStore) Create(ctx context.Context, r saga.Record) (saga.Record, bool, error) {
	f, err := call(s, ctx, func(ctx context.Context) (found, error) {
		kept, created, err := s.Store.Create(ctx, r)
		if err == nil && created {
			s.w.visit(kept)
		}
		return found{kept, created}, err
	})
	return f.r, f.ok, err
}

func (s *fuzzStore) Claim(ctx context.Context, c saga.ClaimSpec) (saga.Claimed, error) {
	return call(s, ctx, func(ctx context.Context) (saga.Claimed, error) {
		was, _ := s.List(ctx, "fz")
		got, err := s.Store.Claim(ctx, c)
		s.w.claimed(was, got.Runs, c.N)
		return got, err
	})
}

func (s *fuzzStore) Save(ctx context.Context, r saga.Record) (saga.Record, error) {
	return call(s, ctx, func(ctx context.Context) (saga.Record, error) {
		was, _, _ := s.Store.Get(ctx, r.Saga, r.ID)
		kept, err := s.Store.Save(ctx, r)
		if err == nil {
			if was.Epoch != r.Epoch {
				s.w.broke("Fenced: a save under epoch %d landed on run %s, whose epoch was %d", r.Epoch, r.ID, was.Epoch)
			}
			s.w.visit(kept)
			waits := kept.EffectDone || kept.State == string(fLate)
			if kept.Status == saga.Active && !waits && !kept.Since.Equal(was.Since) {
				s.w.broke("Place: run %s, ready since %v, was saved as ready since %v", r.ID, was.Since, kept.Since)
			}
		}
		return kept, err
	})
}

func (s *fuzzStore) Renew(ctx context.Context, name, id string, epoch uint64, ttl time.Duration) error {
	_, err := call(s, ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, s.Store.Renew(ctx, name, id, epoch, ttl)
	})
	return err
}

func (s *fuzzStore) Signal(ctx context.Context, name, id string, sig saga.Signal) error {
	_, err := call(s, ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, s.Store.Signal(ctx, name, id, sig)
	})
	return err
}

func (s *fuzzStore) Resume(ctx context.Context, name, id string) error {
	_, err := call(s, ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, s.Store.Resume(ctx, name, id)
	})
	return err
}

func (s *fuzzStore) Get(ctx context.Context, name, id string) (saga.Record, bool, error) {
	f, err := call(s, ctx, func(ctx context.Context) (found, error) {
		r, ok, err := s.Store.Get(ctx, name, id)
		return found{r, ok}, err
	})
	return f.r, f.ok, err
}
