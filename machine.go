package saga

import (
	"fmt"
	"reflect"
	"slices"
)

// Unit is the payload of an event that carries none.
type Unit = struct{}

// Event is a way out of a state, kept in a run's record by its name. P is
// the payload a signal of it carries, from Signal to the function Accept
// gives it: a protobuf message, or Unit for none, as Notify sends.
type Event[P any] struct {
	name string
	own  bool // the package's own, which no NewEvent makes
}

// NewEvent returns the event named name, whose signals carry a P. Two
// events of one name are one event; Sequence's own events are none that
// NewEvent makes.
func NewEvent[P any](name string) Event[P] { return Event[P]{name: name} }

// ownEvent is an event of the package's own, which a caller cannot name.
func ownEvent[P any](name string) Event[P] { return Event[P]{name: name, own: true} }

// Name is the event's name, as a record keeps it.
func (e Event[P]) Name() string { return e.name }

func (e Event[P]) String() string { return e.name }

// ref is the event without its type parameter: what tells it from others,
// and the type of its payload.
func (e Event[P]) ref() eventRef { return eventRef{eventKey(e), reflect.TypeFor[P]()} }

// eventKey tells events apart: by name, and the package's own from those
// NewEvent makes.
type eventKey struct {
	name string
	own  bool
}

type eventRef struct {
	eventKey
	payload reflect.Type
}

// Rule is a part of a saga's machine, as Define takes it: its Initial state,
// or a transition, From(s).On(ev).To(t) or From(s).On(ev).Stay().
type Rule[S comparable] struct {
	initial bool
	from    S
	event   eventKey
	payload reflect.Type
	to      S
	stay    bool
}

// Initial is the state a run begins in. A machine has one.
func Initial[S comparable](s S) Rule[S] { return Rule[S]{initial: true, from: s} }

// From begins a transition out of s.
func From[S comparable](s S) FromStep[S] { return FromStep[S]{s} }

// FromStep is a transition that has its state; On gives it its event.
type FromStep[S comparable] struct{ from S }

// On is the event the transition takes.
func (f FromStep[S]) On[P any](ev Event[P]) OnStep[S] {
	ref := ev.ref()
	return OnStep[S]{from: f.from, event: ref.eventKey, payload: ref.payload}
}

// OnStep is a transition that has its state and its event; To or Stay ends
// it.
type OnStep[S comparable] struct {
	from    S
	event   eventKey
	payload reflect.Type
}

// To moves the run into s: a new visit to it, whose effect runs and whose
// timer starts, even when s is the state the run was in.
func (o OnStep[S]) To(s S) Rule[S] {
	return Rule[S]{from: o.from, event: o.event, payload: o.payload, to: s}
}

// Stay takes the event without leaving the state, an internal transition:
// the visit goes on, so its effect is not run again and its timer stands.
func (o OnStep[S]) Stay() Rule[S] {
	return Rule[S]{from: o.from, event: o.event, payload: o.payload, to: o.from, stay: true}
}

// machine is the transitions of a saga's states. A transition is a lookup:
// nothing it does can fail.
type machine[S comparable] struct {
	initial  S
	states   []S // in the order the rules name them
	edges    map[S]map[eventKey]edge[S]
	payloads map[eventKey]reflect.Type // of each event a transition takes
}

type edge[S comparable] struct {
	to   S
	stay bool
}

// newMachine builds the machine rules make, and says what is wrong with
// them.
func newMachine[S comparable](rules []Rule[S]) (*machine[S], []error) {
	m := &machine[S]{edges: map[S]map[eventKey]edge[S]{}, payloads: map[eventKey]reflect.Type{}}
	var errs []error
	initial := false
	for _, r := range rules {
		m.declare(r.from)
		if r.initial {
			switch {
			case initial && r.from != m.initial:
				errs = append(errs, fmt.Errorf("two Initial states, %v and %v", m.initial, r.from))
			case initial:
				errs = append(errs, fmt.Errorf("Initial %v given twice", r.from))
			}
			m.initial, initial = r.from, true
			continue
		}
		if r.event.name == "" {
			errs = append(errs, fmt.Errorf("a transition from %v on an event with no name", r.from))
			continue
		}
		if !isText(r.event.name) {
			errs = append(errs, fmt.Errorf("a transition from %v on %q, a name that is not UTF-8 with no NUL", r.from, r.event.name))
		}
		if p, ok := m.payloads[r.event]; ok && p != r.payload {
			errs = append(errs, fmt.Errorf("event %q carries %v in one transition and %v in another", r.event.name, p, r.payload))
		}
		m.payloads[r.event] = r.payload
		if _, dup := m.edges[r.from][r.event]; dup {
			errs = append(errs, fmt.Errorf("two transitions from %v on %q", r.from, r.event.name))
		}
		if m.edges[r.from] == nil {
			m.edges[r.from] = map[eventKey]edge[S]{}
		}
		m.edges[r.from][r.event] = edge[S]{to: r.to, stay: r.stay}
		m.declare(r.to)
	}
	if !initial {
		return m, append(errs, fmt.Errorf("no Initial state"))
	}
	if m.ends(m.initial) {
		errs = append(errs, fmt.Errorf("the Initial state %v has no transition out: a run would end as it began", m.initial))
	}
	reached := m.reached()
	for _, s := range m.states {
		if !reached[s] {
			errs = append(errs, fmt.Errorf("no transition reaches %v from the Initial state %v", s, m.initial))
		}
	}
	return m, errs
}

// reached is the states a run can be in: the Initial state, and those its
// transitions lead to.
func (m *machine[S]) reached() map[S]bool {
	reached := map[S]bool{m.initial: true}
	for next := []S{m.initial}; len(next) > 0; {
		s := next[0]
		next = next[1:]
		for _, e := range m.edges[s] {
			if !reached[e.to] {
				reached[e.to] = true
				next = append(next, e.to)
			}
		}
	}
	return reached
}

func (m *machine[S]) declare(s S) {
	if !slices.Contains(m.states, s) {
		m.states = append(m.states, s)
	}
}

// next is where ev takes a run from from, and whether the machine takes it
// there.
func (m *machine[S]) next(from S, ev eventRef) (edge[S], bool) {
	e, ok := m.edges[from][ev.eventKey]
	return e, ok && m.takes(ev)
}

// takes reports whether some transition takes ev.
func (m *machine[S]) takes(ev eventRef) bool {
	p, ok := m.payloads[ev.eventKey]
	return ok && p == ev.payload
}

// ends reports whether s has no way out: no transition but internal ones.
func (m *machine[S]) ends(s S) bool {
	for _, e := range m.edges[s] {
		if !e.stay {
			return false
		}
	}
	return true
}
