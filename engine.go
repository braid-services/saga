package saga

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
)

// Config configures an Engine.
type Config struct {
	// Store keeps the runs. Required. Engines that share one share the runs.
	Store Store
	// Name is the name the engine's process is registered under on its node.
	// Default "saga".
	Name string
	// Poll is how often the engine asks the store for runs that are due, and
	// how often Wait asks about a run. A run begun, signalled or resumed
	// through this engine is claimed at once. Default 1s.
	Poll time.Duration
	// Lease is how long a claim holds a run without being renewed: how long
	// a run whose engine died waits for another. The engine renews it a
	// quarter of that after each claim or renewal, and tries one that failed
	// again a sixteenth later; an effect whose engine could not renew it,
	// with a quarter of it left, has its ctx ended. Default 30s; at least a
	// millisecond.
	Lease time.Duration
	// Concurrency is how many runs the engine works on at once. Default 64.
	// A run that waits, for a slot of a Limit too, is not one of them.
	Concurrency int
}

// errNoCalls answers a call to an engine, which takes none.
var errNoCalls = errors.New("saga: an engine takes no calls")

// Saga is a Definition, of any state and data type, as Start takes it.
type Saga interface {
	sagaName() string
	sagaVersion() uint64
	validate() error
	limits() map[string]Limit
	work(ctx context.Context, e *Engine, p *proc.Process[proto.Message], r Record)
}

// Engine runs sagas on a node: it claims runs that are due from the store
// and works on each in a process of its own.
type Engine struct {
	n     *proc.Node
	cfg   Config
	sagas map[string]Saga
	// versions is the sagas the engine runs, and the version of each here:
	// what it claims.
	versions map[string]uint64
	// limits are those its sagas' effects are under, each once, and limited
	// the name of each such effect's, by saga and state.
	limits  []Limit
	limited map[string]map[string]string
	// pid is the engine's process, set by its loop before it claims a run.
	pid atomic.Pointer[proc.PID]
	// working is the runs at work, "saga/id" by their processes, each until
	// its process's Down. The loop alone, and its inspect, which runs on the
	// loop's goroutine, touch it.
	working map[proc.PID]string
}

// Start runs sagas on n, from cfg.Store, until n stops. The engine is a
// process, named cfg.Name; each run it works on is one too, labelled
// "saga:" and the saga's name, for as long as the run has work.
func Start(n *proc.Node, cfg Config, sagas ...Saga) (*Engine, error) {
	if cfg.Store == nil {
		return nil, errors.New("saga: Config.Store is required")
	}
	cfg.Name = cmp.Or(cfg.Name, "saga")
	cfg.Poll = cmp.Or(cfg.Poll, time.Second)
	cfg.Lease = cmp.Or(cfg.Lease, 30*time.Second)
	cfg.Concurrency = cmp.Or(cfg.Concurrency, 64)
	if cfg.Lease < time.Millisecond ||
		cfg.Poll < 0 || cfg.Concurrency < 0 { //nomutant:conditionals-boundary 0 is a default, set above
		return nil, errors.New("saga: Config.Poll and Concurrency must not be negative, and Lease is at least a millisecond")
	}
	e := &Engine{n: n, cfg: cfg, sagas: map[string]Saga{}, versions: map[string]uint64{},
		limited: map[string]map[string]string{}, working: map[proc.PID]string{}}
	var errs []error
	limits := map[string]Limit{}
	for _, s := range sagas {
		if _, dup := e.sagas[s.sagaName()]; dup {
			errs = append(errs, fmt.Errorf("saga: two sagas named %q", s.sagaName()))
		}
		e.sagas[s.sagaName()], e.versions[s.sagaName()] = s, s.sagaVersion()
		errs = append(errs, s.validate())
		under := map[string]string{}
		for state, l := range s.limits() {
			if same, ok := limits[l.Name]; ok && same != l {
				errs = append(errs, fmt.Errorf("saga %s: two limits named %q: %+v and %+v", s.sagaName(), l.Name, same, l))
			}
			limits[l.Name], under[state] = l, l.Name
		}
		if len(under) > 0 {
			e.limited[s.sagaName()] = under
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	e.limits = slices.SortedFunc(maps.Values(limits), func(a, b Limit) int { return cmp.Compare(a.Name, b.Name) })
	addr, err := n.Spawn(e.loop, proc.WithName(cfg.Name), proc.WithLabel("saga engine"),
		proc.WithInspect(e.inspect))
	if err != nil {
		return nil, err
	}
	pid := addr.PID()
	e.pid.Store(&pid)
	return e, nil
}

// PID is the engine's process.
func (e *Engine) PID() proc.PID { return *e.pid.Load() }

// resume makes a stuck run active, and has the engine claim it at once.
func (e *Engine) resume(ctx context.Context, saga, id string) error {
	if err := e.cfg.Store.Resume(ctx, saga, id); err != nil {
		return err
	}
	e.nudge()
	return nil
}

// nudge has the engine ask the store now rather than at its next tick.
func (e *Engine) nudge() {
	_ = proc.AddrOf[*emptypb.Empty](e.PID()).Send(context.Background(), e.n, &emptypb.Empty{})
}

// outdated has the engine warn, once, that the runs of saga begun here are a
// newer version's.
func (e *Engine) outdated(saga string) {
	_ = proc.AddrOf[*wrapperspb.StringValue](e.PID()).Send(context.Background(), e.n, wrapperspb.String(saga))
}

// wakeAt has the engine ask the store at t, when a run it let go is due,
// rather than at the tick after.
func (e *Engine) wakeAt(t time.Time) {
	_ = proc.AddrOf[*timestamppb.Timestamp](e.PID()).Send(context.Background(), e.n, timestamppb.New(t))
}

// inspect is what the engine shows the Inspector: each saga it runs, with
// its version here, each limit they are under, with its slots and spacing
// here, how many runs it works on, and each of them, "run saga/id", with its
// process.
func (e *Engine) inspect() map[string]string {
	out := map[string]string{"working": strconv.Itoa(len(e.working))}
	for name, v := range e.versions {
		out["saga "+name] = "v" + strconv.FormatUint(v, 10)
	}
	for _, l := range e.limits {
		out["limit "+l.Name] = strconv.Itoa(l.Slots)
		if l.Spacing > 0 {
			out["limit "+l.Name] += ", " + l.Spacing.String() + " apart"
		}
	}
	for pid, run := range e.working {
		out["run "+run] = pid.String()
	}
	return out
}

// loop is the engine's process: it claims what is due, on a tick, when
// nudged, at the time a run it let go said it would be due, or the store
// that a slot may be given, if that is within the tick, and when a run's
// work ends while it is full. It keeps the runs at work until the Downs of
// their processes. It answers a call with an error: it takes none.
func (e *Engine) loop(p *proc.Process[proto.Message]) error {
	pid := p.PID()
	e.pid.Store(&pid)
	var wakes []time.Time // when the runs let go are due, soonest first
	outdated := map[string]bool{}
	for {
		// Read before the claim: a wake the store's clock has not reached
		// by then is kept.
		now := time.Now()
		wakes = slices.DeleteFunc(wakes, func(t time.Time) bool { return !t.After(now) })
		again := e.claim(p, e.cfg.Concurrency-len(e.working))
		// The store is asked again at the tick, at the soonest wake, by its
		// own clock, or once nudged, or once a run ends with the engine
		// full: never sooner, so a store whose clock runs ahead of this one
		// is not asked again and again for a run due by its clock only.
		asked := time.Now()
		next := asked.Add(e.cfg.Poll)
		due := false
		for {
			at := next
			if again > 0 {
				at = soonest(at, asked.Add(again))
			}
			if len(wakes) > 0 {
				at = soonest(at, wakes[0])
			}
			wait := time.Until(at)
			if due { // everything queued is taken first: a burst of nudges is one claim
				wait = 0
			}
			m, err := p.ReceiveTimeout(max(wait, 0))
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}
			if err != nil {
				return err
			}
			switch {
			case m.Down != nil:
				if len(e.working) >= e.cfg.Concurrency {
					due = true // a place came free
				}
				delete(e.working, m.Down.PID)
			case m.IsCall():
				_ = m.Reply(nil, errNoCalls)
			default:
				switch body := m.Body.(type) {
				case *timestamppb.Timestamp:
					if at := body.AsTime(); at.Before(next) { // later than that, the tick is in time
						i, _ := slices.BinarySearchFunc(wakes, at, time.Time.Compare)
						wakes = slices.Insert(wakes, i, at)
					}
				case *wrapperspb.StringValue:
					if saga := body.Value; !outdated[saga] {
						outdated[saga] = true
						p.Log().Warn("saga: runs begun here are left to a newer version", "saga", saga, "version", e.versions[saga])
					}
				default: // a nudge
					due = true
				}
			}
		}
	}
}

// claim takes up to n due runs and starts a process for each, which works
// on it until its Down. It returns how long to wait for a slot that only its
// limit's Spacing keeps back, 0 for none.
func (e *Engine) claim(p *proc.Process[proto.Message], n int) (again time.Duration) {
	if n <= 0 || p.Context().Err() != nil {
		return 0
	}
	// A claim the store made as the node stops comes back, to be let go,
	// rather than ending with ctx and leaving its runs to their leases.
	ctx, done := outlive(p.Context(), time.Second)
	defer done()
	// A lease is counted from before the call, by this clock, not the store's.
	claimed := time.Now()
	got, err := e.cfg.Store.Claim(ctx, ClaimSpec{
		Owner: e.n.ID().Name, Lease: e.cfg.Lease, N: n, Sagas: e.versions, Limits: e.limits, Limited: e.limited,
	})
	if err != nil {
		if p.Context().Err() == nil { // not cut short by the stop
			p.Log().Warn("saga: claim", "err", err)
		}
		return 0
	}
	for i, r := range got.Runs {
		addr, _, err := p.SpawnMonitor(func(w *proc.Process[proto.Message]) error {
			e.work(w, r, claimed)
			return nil
		}, proc.WithLabel("saga:"+r.Saga), proc.LinkParent())
		if err != nil {
			// It fails only once the engine is told to exit or its node
			// stops, which may have let r go just before the claim took it.
			e.letGo(ctx, got.Runs[i:]...)
			return 0
		}
		e.working[addr.PID()] = r.Saga + "/" + r.ID
	}
	return got.Again
}

// outlive returns a context that ends d after parent does, or when done is
// called.
func outlive(parent context.Context, d time.Duration) (ctx context.Context, done func()) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	grace := time.AfterFunc(d, cancel)
	grace.Stop()
	stop := context.AfterFunc(parent, func() { grace.Reset(d) })
	return ctx, func() { stop(); grace.Stop(); cancel() }
}

// letGo gives up the leases on runs, within ctx, so that another engine need
// not wait them out.
func (e *Engine) letGo(ctx context.Context, runs ...Record) {
	for _, r := range runs {
		_ = e.cfg.Store.Renew(ctx, r.Saga, r.ID, r.Epoch, 0)
	}
}

// work is a run's process, its lease counted from claimed: it keeps the
// lease while the saga works on the run, and ends the work once the lease is
// lost, or has run out unrenewed.
func (e *Engine) work(p *proc.Process[proto.Message], r Record, claimed time.Time) {
	ctx, cancel := context.WithCancelCause(p.Context())
	var renewing sync.WaitGroup
	renewing.Go(func() {
		every := e.cfg.Lease / 4
		// Given up at last, a quarter before the lease ends, unless renewed.
		last := claimed.Add(e.cfg.Lease - every)
		next := time.Now().Add(min(every, time.Until(last)/2))
		wake := time.NewTimer(time.Until(soonest(next, last)))
		defer wake.Stop()
		failing := false // since the last renewal that got through
		for {
			select {
			case <-ctx.Done():
				return
			case <-wake.C:
			}
			asked := time.Now()
			if !asked.Before(last) {
				cancel(ErrLost)
				return
			}
			rctx, done := context.WithDeadline(ctx, soonest(asked.Add(every), last))
			err := e.cfg.Store.Renew(rctx, r.Saga, r.ID, r.Epoch, e.cfg.Lease)
			done()
			switch {
			case err == nil:
				last, next, failing = asked.Add(e.cfg.Lease-every), asked.Add(every), false
			case errors.Is(err, ErrLost):
				cancel(ErrLost)
				return
			case ctx.Err() != nil:
				return // cut short by the end of the work, not failed
			default:
				if !failing {
					p.Log().Warn("saga: renew", "saga", r.Saga, "run", r.ID, "err", err)
				}
				failing, next = true, time.Now().Add(every/4)
			}
			wake.Reset(time.Until(soonest(next, last)))
		}
	})
	e.sagas[r.Saga].work(ctx, e, p, r)
	lost := errors.Is(context.Cause(ctx), ErrLost)
	cancel(nil)
	renewing.Wait()
	if p.Context().Err() != nil && !lost {
		// Told to exit with the run in hand.
		ctx, done := outlive(p.Context(), time.Second)
		defer done()
		e.letGo(ctx, r)
	}
}

// save writes r, which its caller owns, and takes the record as the store
// keeps it. A store that fails is asked again, a Poll apart, for as long as
// the run is the caller's. It reports false when it no longer is.
func (e *Engine) save(ctx context.Context, p *proc.Process[proto.Message], r *Record) bool {
	for {
		kept, err := e.cfg.Store.Save(ctx, *r)
		if err == nil {
			*r = kept
			return true
		}
		if errors.Is(err, ErrLost) || ctx.Err() != nil {
			return false
		}
		p.Log().Warn("saga: save", "saga", r.Saga, "run", r.ID, "err", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(e.cfg.Poll):
		}
	}
}

// release saves r and lets the run go: it has no work until at, zero for
// never, a signal, or a slot.
func (e *Engine) release(ctx context.Context, p *proc.Process[proto.Message], r *Record, at time.Time) {
	r.Owner, r.LeaseUntil = "", time.Time{}
	if !e.save(ctx, p, r) || r.Status != Active {
		return
	}
	switch {
	case r.unseen(): // a signal came meanwhile
		e.nudge()
	case !at.IsZero() && time.Until(at) < e.cfg.Poll: //nomutant:conditionals-boundary the loop keeps only a wake before its tick
		e.wakeAt(at)
	}
}

// soonest is the earlier of a, zero for none, and b, which is set.
func soonest(a, b time.Time) time.Time {
	if a.IsZero() || b.Before(a) {
		return b
	}
	return a
}

// work takes a run its engine has claimed as far as it goes: through the
// effects of the states it enters, the signals its machine takes and its
// timer, until it waits, ends, is stuck, or is lost. It saves before each
// effect, so that what came before is kept, and when it lets the run go. A
// run whose effect is under a limit, and that has no slot of it, it lets go,
// to be claimed with one: with r.Limit set, r has the slot.
func (d *Definition[S, D]) work(ctx context.Context, e *Engine, p *proc.Process[proto.Message], r Record) {
	r.SagaVersion = max(r.SagaVersion, d.version)
	unsaved := false
	// The slot it came with is free once the run is saved without it, or let
	// go, and one it comes to wait for may be: the engine asks who is next.
	ask := r.Limit != ""
	// Its timer has come by the store's clock, and not yet by this one: the
	// store would give it again at once. With a signal, it was given for that.
	early := !r.unseen() && r.Wake.After(time.Now())
	defer func() {
		if ask {
			e.nudge()
		}
	}()
	for ctx.Err() == nil {
		if r.SagaVersion > d.version {
			// A newer program signalled it since it was claimed: the run is
			// that program's now, its signals with it.
			e.release(ctx, p, &r, time.Time{})
			return
		}
		now := time.Now()
		st, data, err := d.decode(&r)
		if err != nil {
			// Its version says this program can read it, and it cannot.
			r.Status, r.Error, r.Wake, r.Limit = Stuck, err.Error(), time.Time{}, ""
			e.release(ctx, p, &r, time.Time{})
			return
		}
		effect := d.effects[st]
		pending := effect != nil && !r.EffectDone
		// The effect of a visit runs before anything moves the run on from
		// it; once it has, a signal or the timer may come before its next
		// attempt.
		entered := pending && r.Attempts == 0
		limit := ""
		if pending {
			limit = d.limitOf(st)
		}
		if r.Limit != limit {
			// It has no slot, or one of a limit that its effect, if it has one
			// to run, is under no more. It is due if its owner dies.
			r.Limit, r.Wake, unsaved = "", now, true
		}
		// With a slot, the store's clock has said that it is time.
		ready := pending && r.Limit == limit && (limit != "" || !r.RetryAt.After(now))
		switch {
		case d.m.ends(st):
			r.Status, r.Wake, r.RetryAt, r.Deadline = Done, time.Time{}, time.Time{}, time.Time{}
			e.release(ctx, p, &r, time.Time{})
			return
		case !entered && d.takeSignal(p, &r, st, data, now):
			unsaved = true
		case !entered && !r.Deadline.IsZero() && !r.Deadline.After(now):
			d.timeout(&r, st, now)
			unsaved = true
		case ready && !unsaved:
			if !d.run(ctx, e, p, &r, st, data, effect) {
				return
			}
			unsaved = true
		case ready:
			// Saved before the effect, and looked at again: the save brings
			// the signals that came.
			if !e.save(ctx, p, &r) {
				return
			}
			unsaved = false
			if ask && r.Limit == "" {
				ask = false
				e.nudge()
			}
		default: // it waits: for its next attempt, a slot, its timer, or a signal
			r.Wake, r.Limit = r.Deadline, limit
			switch {
			case !pending:
				r.Since = time.Time{} // its place is taken when it is woken
			case limit == "":
				r.Wake = soonest(r.Wake, r.RetryAt)
			case entered: // nothing but the effect moves it on
				ask = true
				r.Wake = time.Time{}
				if n := len(r.Inbox); n > 0 {
					r.Seen = max(r.Seen, r.Inbox[n-1].Seq)
				}
			}
			at := r.Wake
			if !r.RetryAt.IsZero() && (!early || r.RetryAt.After(now)) { // with a Limit, Wake is not that
				at = soonest(at, r.RetryAt)
			}
			e.release(ctx, p, &r, at)
			return
		}
	}
}

// timeout fires the timer of st, which is due. It fires once: a machine
// that does not take it stays in st with no timer, and so does a state this
// program gives none, and a machine that takes it by an internal transition.
func (d *Definition[S, D]) timeout(r *Record, st S, now time.Time) {
	if t, timed := d.timers[st]; timed {
		if e, ok := d.m.next(st, t.ev); ok && !e.stay {
			d.enter(r, e.to, now)
			return
		}
	}
	r.Deadline = time.Time{}
}

// takeSignal gives the machine the first signal waiting that it takes in st,
// and reports whether the run's record changed. Signals the machine does not
// take now stay. One that cannot be delivered, of an event the saga does not
// accept, with a payload that does not decode, or whose taking panics, is
// dropped.
func (d *Definition[S, D]) takeSignal(p *proc.Process[proto.Message], r *Record, st S, data D, now time.Time) bool {
	for i, s := range r.Inbox {
		r.Seen = max(r.Seen, s.Seq)
		ok, stays, err := false, false, error(undeliverable{errors.New("not an event the saga accepts")})
		if a, known := d.signals[s.Event]; known {
			ok, err = safely(func() (took bool, err error) {
				took, stays, err = a.take(&st, data, s.Payload)
				return took, err
			})
		}
		if err == nil && !ok {
			continue
		}
		var b []byte
		if err == nil {
			if b, err = proto.Marshal(data); err != nil {
				err = undeliverable{err}
			}
		}
		if err != nil {
			// st and data may be half changed: the pass ends here, and the
			// next reads the record again.
			p.Log().Warn("saga: signal dropped", "saga", d.name, "run", r.ID, "event", s.Event, "err", err)
			r.consume(i)
			return true
		}
		r.consume(i)
		r.Data = b
		if !stays { // an internal transition begins no visit
			d.enter(r, st, now)
		}
		return true
	}
	return false
}

// safely runs f, which calls into the machine and the saga's own functions,
// and makes an error of its panic, one that asking again will not get past.
func safely(f func() (bool, error)) (ok bool, err error) {
	defer func() {
		if v := recover(); v != nil {
			ok, err = false, undeliverable{fmt.Errorf("panic: %v", v)}
		}
	}()
	return f()
}

// run runs the effect of st once and writes what came of it to r. It
// reports false when the work on the run ends here: the run is stuck and was
// let go, or is no longer this engine's.
func (d *Definition[S, D]) run(ctx context.Context, e *Engine, p *proc.Process[proto.Message], r *Record, st S, data D, effect Effect[S, D]) bool {
	run := &Run[S, D]{Data: data, def: d, rec: r, state: st, p: p}
	ectx := proc.WithMetadata(ctx, proc.Metadata{
		MetadataKey: keyOf(r), MetadataFence: strconv.FormatUint(r.Epoch, 10),
	})
	var msg string // err's, read where its panic is the effect's
	ok, err := safely(func() (bool, error) {
		err := effect(ectx, run)
		if err != nil {
			msg = err.Error()
		}
		return true, err
	})
	if !ok {
		msg = err.Error()
	}
	if ctx.Err() != nil {
		return false // told to exit, or the run is another's: nothing is saved
	}
	r.Limit = "" // its slot was for this attempt
	now := time.Now()
	var b []byte
	if err == nil {
		if b, err = proto.Marshal(run.Data); err != nil {
			err = Permanent(fmt.Errorf("encode: %w", err))
			msg = err.Error()
		}
	}
	if err == nil {
		r.Data, r.Error, r.RetryAt = b, "", time.Time{}
		if run.moved {
			d.enter(r, run.state, now)
		} else {
			r.EffectDone = true
		}
		return true
	}

	s := d.steps[st]
	r.Attempts++
	r.Error = msg
	_, forGood := errors.AsType[permanent](err)
	if !forGood && (s.attempts == 0 || r.Attempts < s.attempts) {
		r.RetryAt = now.Add(s.wait(r.Attempts))
		return true // it waits for that, unless a signal or its timer comes first
	}
	if s.otherwise != nil {
		if to, ok := d.m.next(st, *s.otherwise); ok {
			r.Cause = r.Error
			if to.stay { // an internal transition: the run waits in this visit
				r.EffectDone, r.Attempts, r.Error, r.RetryAt = true, 0, "", time.Time{}
			} else {
				d.enter(r, to.to, now)
			}
			return true
		}
	}
	r.Status, r.Wake, r.RetryAt = Stuck, time.Time{}, time.Time{}
	e.release(ctx, p, r, time.Time{})
	return false
}
