package saga

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
)

// Effect is what runs when a run enters a state. It fires the event that
// moves the run on, with Run.Fire, or returns nil without firing, and the run
// waits in the state for a signal or its timer. An error has it run again,
// after a backoff; what it wrote to Run.Data is then dropped.
//
// It runs at least once per visit: after a crash, or a lost lease, the next
// owner runs it again, with the same Run.Key. ctx ends when the run's process
// is told to exit or its engine loses the run, and carries the key and the
// fence as metadata, so what the effect sends with ctx carries them too.
type Effect[S comparable, D proto.Message] func(ctx context.Context, r *Run[S, D]) error

// Run is a run as its effect sees it.
type Run[S comparable, D proto.Message] struct {
	// Data is the run's data. What an effect writes to it is saved when the
	// effect returns nil, with the state it fired to.
	Data D

	def   *Definition[S, D]
	rec   *Record
	state S
	fired bool // the effect fired an event the machine took
	moved bool // and it was not an internal transition: the run enters a state
	p     *proc.Process[proto.Message]
}

// ID is the run's, as Begin was given it.
func (r *Run[S, D]) ID() string { return r.rec.ID }

// State is the state the run is in.
func (r *Run[S, D]) State() S { return r.state }

// Attempt is which attempt of the effect this is in this visit, from 1.
func (r *Run[S, D]) Attempt() int { return r.rec.Attempts + 1 }

// Key names this visit to this state, the same for every attempt: the
// idempotency key of what the effect asks of others. It is the saga's name,
// the run's id, the state and how many states the run has entered, joined by
// '/', each with its '%' and '/' escaped as %25 and %2F.
func (r *Run[S, D]) Key() string { return keyOf(r.rec) }

// Fence grows with each owner the run has. A participant that keeps the
// highest it has seen for a key can refuse an old owner's late request.
func (r *Run[S, D]) Fence() uint64 { return r.rec.Epoch }

// Process is the process the run is worked on by: the Caller of the effect's
// sends and calls.
func (r *Run[S, D]) Process() *proc.Process[proto.Message] { return r.p }

// Fire moves the run on by ev. An effect fires once: another Fire is
// ErrFired, a Permanent error. An event the machine
// does not take in this state is a Permanent error: trying again will not
// change the machine. An internal transition (Stay) is taken without leaving
// the state: the run then waits in it, as if the effect had not fired.
func (r *Run[S, D]) Fire[P any](ev Event[P]) error {
	if r.fired {
		return Permanent(ErrFired)
	}
	e, ok := r.def.m.next(r.state, ev.ref())
	if !ok {
		return Permanent(fmt.Errorf("saga %s: no transition from %v on %q", r.def.name, r.state, ev.name))
	}
	r.fired, r.moved = true, !e.stay
	r.state = e.to
	return nil
}

// keyOf is a visit's key: the saga's name, the run's id, the state and the
// visit, each part's '%' and '/' escaped, so that no two visits share one.
func keyOf(r *Record) string {
	return fmt.Sprintf("%s/%s/%s/%d", keyPart.Replace(r.Saga), keyPart.Replace(r.ID), keyPart.Replace(r.State), r.Visit)
}

var keyPart = strings.NewReplacer("%", "%25", "/", "%2F")

// StepOption says how a state's effect is tried.
type StepOption func(*step)

// step is a state's effect and how it is tried, without its types.
type step struct {
	attempts  int
	min, max  time.Duration
	otherwise *eventRef
	under     []Limit // one at most
}

// Attempts bounds how many times an effect is run in one visit before it has
// failed for good. The default, 0, is no bound.
func Attempts(n int) StepOption { return func(s *step) { s.attempts = n } }

// Backoff is the wait before an effect that failed is run again: lo after
// the first failure, doubling to hi. The default is 100ms to a minute.
func Backoff(lo, hi time.Duration) StepOption { return func(s *step) { s.min, s.max = lo, hi } }

// Otherwise fires ev when the effect has failed for good: it returned a
// Permanent error, or ran out of Attempts. The error is kept as the run's
// Cause. With none, or if the machine does not take ev in the state, the run
// is Stuck. One the machine takes by an internal transition keeps the run in
// the state, waiting for a signal or its timer.
func Otherwise[P any](ev Event[P]) StepOption {
	return func(s *step) { s.otherwise = new(ev.ref()) }
}

// wait is how long to wait before attempt n+1, after n failures.
func (s *step) wait(n int) time.Duration {
	d := s.min
	for range n - 1 {
		if d > s.max/2 { // doubled, it would pass max, or overflow
			return s.max
		}
		d *= 2
	}
	return d
}

// Definition is a saga: its machine, the type of its runs' data, the effects
// of its states, their timers, and the events it takes from outside. Build
// it with Define and its methods, then give it to Start. Its other methods
// begin runs and ask about them, through an Engine.
type Definition[S comparable, D proto.Message] struct {
	name     string
	version  uint64
	priority Priority
	m        *machine[S]
	states   map[string]S
	names    map[S]string

	effects map[S]Effect[S, D]
	steps   map[S]*step
	timers  map[S]timer
	signals map[string]accepted[S, D]
	errs    []error
}

type timer struct {
	after time.Duration
	ev    eventRef
}

// accepted is an event a saga takes from outside: its payload's type, and
// how a signal of it is taken.
type accepted[S comparable, D proto.Message] struct {
	payload reflect.Type
	take    take[S, D]
}

// take applies a signal's payload to a run: whether the machine took it, and
// whether it stays in its state for it, by an internal transition.
type take[S comparable, D proto.Message] func(st *S, data D, payload []byte) (took, stays bool, err error)

// Define begins a saga named name, whose runs are states of the machine rules
// make, with a D beside them. The rules have one Initial state, where a run
// begins. A state with no transition out but internal ones ends a run. The
// states must print differently, as UTF-8 with no NUL, since a run's state is
// kept as fmt prints it. Mistakes here and in the methods are reported by
// Start.
func Define[D proto.Message, S comparable](name string, rules ...Rule[S]) *Definition[S, D] {
	d := &Definition[S, D]{
		name: name, states: map[string]S{}, names: map[S]string{},
		effects: map[S]Effect[S, D]{}, steps: map[S]*step{}, timers: map[S]timer{}, signals: map[string]accepted[S, D]{},
	}
	switch {
	case name == "":
		d.errs = append(d.errs, errors.New("saga: a saga needs a name"))
	case !isText(name):
		d.errs = append(d.errs, fmt.Errorf("saga %q: a name is UTF-8 with no NUL", name))
	}
	m, errs := newMachine(rules)
	d.m = m
	for _, err := range errs {
		d.errs = append(d.errs, fmt.Errorf("saga %s: %w", name, err))
	}
	for _, s := range m.states {
		n := fmt.Sprint(s)
		if _, dup := d.states[n]; dup {
			d.errs = append(d.errs, fmt.Errorf("saga %s: two states print as %q", name, n))
		}
		if !isText(n) {
			d.errs = append(d.errs, fmt.Errorf("saga %s: the state %q does not print as UTF-8 with no NUL", name, n))
		}
		d.states[n], d.names[s] = s, n
	}
	return d
}

// isText reports whether every store keeps s as text: UTF-8 with no NUL.
func isText(s string) bool { return utf8.ValidString(s) && !strings.Contains(s, "\x00") }

// started is ErrNotStarted unless e was started with d.
func (d *Definition[S, D]) started(e *Engine) error {
	if e.sagas[d.name] != Saga(d) {
		return fmt.Errorf("saga %s: %w", d.name, ErrNotStarted)
	}
	return nil
}

// known reports a state of the machine that is not one of its ends, or
// records why it is not.
func (d *Definition[S, D]) known(what string, s S) bool {
	_, ok := d.names[s]
	switch {
	case !ok:
		d.errs = append(d.errs, fmt.Errorf("saga %s: %s for %v, which is not a state of the machine", d.name, what, s))
	case d.m.ends(s):
		d.errs = append(d.errs, fmt.Errorf("saga %s: %s for %v, which ends the run", d.name, what, s))
	default:
		return true
	}
	return false
}

// taken reports an event some transition takes, or records why it is not.
func (d *Definition[S, D]) taken(what string, ev eventRef) bool {
	if d.m.takes(ev) {
		return true
	}
	d.errs = append(d.errs, fmt.Errorf("saga %s: %s %q, with a %v payload, which no transition takes", d.name, what, ev.name, ev.payload))
	return false
}

// Version says which version of the saga this program has; 0 if it never
// says. A run keeps the highest version that began, signalled or worked on
// it, and an engine works only on runs its version reaches. So raise it when
// the machine gains a state, an event or a timer, or an effect comes Under a
// limit: in a rolling deploy, the old program then leaves alone the runs the
// new one has touched, which it could not read, or would work on with no
// slot. Runs of an older version are taken up as they are.
func (d *Definition[S, D]) Version(v uint64) *Definition[S, D] {
	d.version = v
	return d
}

// Priority is that of the runs begun from here on, unless Begin gives one
// its own; Normal if the saga never says. A run keeps it to its end.
func (d *Definition[S, D]) Priority(p Priority) *Definition[S, D] {
	if err := p.valid(); err != nil {
		d.errs = append(d.errs, fmt.Errorf("saga %s: %w", d.name, err))
	}
	d.priority = p
	return d
}

// Do gives state its effect: what runs when a run enters it. It runs before
// any signal or timer moves the run on from this visit.
func (d *Definition[S, D]) Do(state S, effect Effect[S, D], opts ...StepOption) *Definition[S, D] {
	if !d.known("an effect", state) {
		return d
	}
	if _, dup := d.effects[state]; dup {
		d.errs = append(d.errs, fmt.Errorf("saga %s: two effects for %v", d.name, state))
	}
	st := &step{min: 100 * time.Millisecond, max: time.Minute}
	for _, opt := range opts {
		opt(st)
	}
	if st.min <= 0 || st.max < st.min || st.attempts < 0 {
		d.errs = append(d.errs, fmt.Errorf("saga %s: %v: Backoff needs 0 < lo <= hi, Attempts n >= 0", d.name, state))
	}
	if st.otherwise != nil {
		d.taken("Otherwise fires", *st.otherwise)
	}
	if n := len(st.under); n > 1 {
		d.errs = append(d.errs, fmt.Errorf("saga %s: %v: an effect is under one limit at most, not %d", d.name, state, n))
	}
	for _, l := range st.under {
		if err := l.valid(); err != nil {
			d.errs = append(d.errs, fmt.Errorf("saga %s: %v: %w", d.name, state, err))
		}
	}
	d.effects[state], d.steps[state] = effect, st
	return d
}

// After fires ev on a run that is still in the same visit to state once
// after has passed since it entered it. The time is kept in the run's record,
// so it outlasts the engine that set it.
func (d *Definition[S, D]) After[P any](state S, after time.Duration, ev Event[P]) *Definition[S, D] {
	if !d.known("a timer", state) || !d.taken("a timer fires", ev.ref()) {
		return d
	}
	if _, dup := d.timers[state]; dup || after <= 0 {
		d.errs = append(d.errs, fmt.Errorf("saga %s: %v: one timer a state, of a positive duration", d.name, state))
	}
	d.timers[state] = timer{after, ev.ref()}
	return d
}

// Accept lets ev reach a run from outside, by Signal. apply, unless nil,
// writes the payload to the run's data when the machine takes the event. A
// state that takes it by an internal transition (Stay) keeps its visit: its
// effect is not run again, and its timer stands.
func (d *Definition[S, D]) Accept[P proto.Message](ev Event[P], apply func(data D, p P)) *Definition[S, D] {
	d.accept(ev.ref(), func(st *S, data D, payload []byte) (bool, bool, error) {
		p := newMessage[P]()
		if err := proto.Unmarshal(payload, p); err != nil {
			return false, false, undeliverable{err}
		}
		e, ok := d.m.next(*st, ev.ref())
		if !ok {
			return false, false, nil
		}
		if apply != nil {
			apply(data, p)
		}
		*st = e.to
		return true, e.stay, nil
	})
	return d
}

// AcceptSignal is Accept for an event with no payload, sent by Notify.
func (d *Definition[S, D]) AcceptSignal(ev Event[Unit]) *Definition[S, D] {
	d.accept(ev.ref(), func(st *S, _ D, _ []byte) (bool, bool, error) {
		e, ok := d.m.next(*st, ev.ref())
		if ok {
			*st = e.to
		}
		return ok, e.stay, nil
	})
	return d
}

func (d *Definition[S, D]) accept(ev eventRef, t take[S, D]) {
	if !d.taken("it accepts", ev) {
		return
	}
	if _, dup := d.signals[ev.name]; dup {
		d.errs = append(d.errs, fmt.Errorf("saga %s: event %q accepted twice", d.name, ev.name))
	}
	d.signals[ev.name] = accepted[S, D]{ev.payload, t}
}

// undeliverable marks an error that asking again will not get past: a
// signal's payload that does not decode, a panic in what takes it.
type undeliverable struct{ error }

// newMessage returns an empty M: M is a pointer to a generated message.
func newMessage[M proto.Message]() M {
	var zero M
	return zero.ProtoReflect().New().Interface().(M)
}

func (d *Definition[S, D]) sagaName() string { return d.name }

func (d *Definition[S, D]) sagaVersion() uint64 { return d.version }

func (d *Definition[S, D]) validate() error { return errors.Join(d.errs...) }

// limits are the limits of the effects that are under one, by the state's
// name.
func (d *Definition[S, D]) limits() map[string]Limit {
	out := map[string]Limit{}
	for st, s := range d.steps {
		for _, l := range s.under {
			out[d.names[st]] = l
		}
	}
	return out
}

// limitOf names the limit st's effect is under, "" for none.
func (d *Definition[S, D]) limitOf(st S) string {
	if s := d.steps[st]; s != nil && len(s.under) > 0 {
		return s.under[0].Name
	}
	return ""
}

// Snapshot is a run as Get and Wait report it.
type Snapshot[S comparable, D proto.Message] struct {
	ID       string
	State    S
	Data     D
	Status   Status
	Attempts int    // failures of the state's effect in this visit
	Error    string // the last, or why the run is Stuck
	Cause    string // the error an Otherwise last fired with
	Limit    string // the Limit, by Name, its effect waits for a slot of, or runs with one
	Updated  time.Time
}

// Begin starts a run with id and data, in the machine's Initial state, and
// reports whether it did: a saga has one run of an id, so beginning it again
// is no error and changes nothing. id is the run's idempotency key for
// whoever begins it, UTF-8 with no NUL. e must have been started with d, as
// for every method that takes an engine.
func (d *Definition[S, D]) Begin(ctx context.Context, e *Engine, id string, data D, opts ...BeginOption) (bool, error) {
	if err := d.started(e); err != nil {
		return false, err
	}
	if id == "" || !isText(id) {
		return false, fmt.Errorf("saga %s: a run's id is UTF-8 with no NUL, and not empty: %q", d.name, id)
	}
	as := beginning{priority: d.priority}
	for _, opt := range opts {
		opt(&as)
	}
	if err := as.priority.valid(); err != nil {
		return false, fmt.Errorf("saga %s: run %s: %w", d.name, id, err)
	}
	b, err := proto.Marshal(data)
	if err != nil {
		return false, fmt.Errorf("saga %s: encode: %w", d.name, err)
	}
	now := time.Now()
	r := Record{Saga: d.name, ID: id, SagaVersion: d.version, Data: b, Priority: as.priority, Since: now}
	d.enter(&r, d.m.initial, now)
	if r.Limit = d.limitOf(d.m.initial); r.Limit != "" {
		r.Wake = time.Time{} // it waits for a slot, and nothing else
	}
	kept, created, err := e.cfg.Store.Create(ctx, r)
	if err != nil {
		return false, err
	}
	if created && kept.SagaVersion > d.version {
		e.outdated(d.name)
	}
	e.nudge()
	return created, nil
}

// Signal sends ev with its payload to a run. It is kept with the run until
// its machine is in a state that accepts it; of the signals a state accepts,
// the earlier is taken first. ev must be one the saga Accepts.
func (d *Definition[S, D]) Signal[P proto.Message](ctx context.Context, e *Engine, id string, ev Event[P], p P) error {
	b, err := proto.Marshal(p)
	if err != nil {
		return fmt.Errorf("saga %s: encode: %w", d.name, err)
	}
	return d.signal(ctx, e, id, ev.ref(), Signal{Event: ev.name, Payload: b, Version: d.version})
}

// Notify sends ev, an event with no payload, to a run, as Signal does.
func (d *Definition[S, D]) Notify(ctx context.Context, e *Engine, id string, ev Event[Unit]) error {
	return d.signal(ctx, e, id, ev.ref(), Signal{Event: ev.name, Version: d.version})
}

func (d *Definition[S, D]) signal(ctx context.Context, e *Engine, id string, ev eventRef, s Signal) error {
	if err := d.started(e); err != nil {
		return err
	}
	if a, ok := d.signals[ev.name]; !ok || a.payload != ev.payload {
		return fmt.Errorf("saga %s: event %q, with a %v payload, is not one it accepts", d.name, ev.name, ev.payload)
	}
	if err := e.cfg.Store.Signal(ctx, d.name, id, s); err != nil {
		return err
	}
	e.nudge()
	return nil
}

// Resume has a Stuck run tried again, from the state it is in.
func (d *Definition[S, D]) Resume(ctx context.Context, e *Engine, id string) error {
	if err := d.started(e); err != nil {
		return err
	}
	return e.resume(ctx, d.name, id)
}

// Get returns a run as it stands; ErrNoRun if there is none.
func (d *Definition[S, D]) Get(ctx context.Context, e *Engine, id string) (Snapshot[S, D], error) {
	if err := d.started(e); err != nil {
		return Snapshot[S, D]{}, err
	}
	r, ok, err := e.cfg.Store.Get(ctx, d.name, id)
	if err != nil {
		return Snapshot[S, D]{}, err
	}
	if !ok {
		return Snapshot[S, D]{}, ErrNoRun
	}
	st, data, err := d.decode(&r)
	if err != nil {
		return Snapshot[S, D]{}, err
	}
	return Snapshot[S, D]{ID: r.ID, State: st, Data: data, Status: r.Status, Attempts: r.Attempts, Error: r.Error, Cause: r.Cause, Limit: r.Limit, Updated: r.UpdatedAt}, nil
}

// Wait returns a run once it is Done or Stuck, asking the store every
// Config.Poll until then, or until ctx ends. Like Get, it fails for a run
// whose record this program cannot read: one a later Version wrote.
func (d *Definition[S, D]) Wait(ctx context.Context, e *Engine, id string) (Snapshot[S, D], error) {
	for {
		s, err := d.Get(ctx, e, id)
		if err != nil || s.Status != Active {
			return s, err
		}
		select {
		case <-ctx.Done():
			return s, ctx.Err()
		case <-time.After(e.cfg.Poll):
		}
	}
}

// decode reads a record's state and data.
func (d *Definition[S, D]) decode(r *Record) (S, D, error) {
	st, ok := d.states[r.State]
	data := newMessage[D]()
	if !ok {
		return st, data, fmt.Errorf("saga %s: run %s is in state %q, which the machine does not have", d.name, r.ID, r.State)
	}
	if err := proto.Unmarshal(r.Data, data); err != nil {
		return st, data, fmt.Errorf("saga %s: run %s: decode: %w", d.name, r.ID, err)
	}
	return st, data, nil
}

// enter puts a run in st: a new visit, its effect to run, its timer set. It
// keeps its place among the runs that are ready.
func (d *Definition[S, D]) enter(r *Record, st S, now time.Time) {
	r.State = d.names[st]
	r.Visit++
	r.EffectDone, r.Attempts, r.Error = false, 0, ""
	r.Wake, r.RetryAt, r.Deadline = now, time.Time{}, time.Time{}
	if t, ok := d.timers[st]; ok {
		r.Deadline = now.Add(t.after)
	}
}
