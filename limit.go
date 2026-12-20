package saga

import (
	"errors"
	"fmt"
	"time"
)

// Priority orders the runs an engine may take: a higher one first, and a
// lower one only when no higher is ready, however long it waits.
type Priority int

// The priorities, lowest first. Normal is the zero value: a run's unless
// its Definition or its Begin says otherwise.
const (
	Lowest Priority = iota - 2
	Low
	Normal
	High
	Highest
)

// valid is why p is no priority, or nil.
func (p Priority) valid() error {
	if p < Lowest || p > Highest {
		return fmt.Errorf("a priority is from Lowest (%d) to Highest (%d), not %d", Lowest, Highest, p)
	}
	return nil
}

// Limit bounds how many runs, of all the sagas and engines that share a
// store, are in the effects Under it at once. A run holds a slot while its
// effect runs; one that waits for a slot is a record in the store and no
// more: no process, no place of Config.Concurrency, no lease.
type Limit struct {
	// Name tells the limits of a store apart, as UTF-8 with no NUL.
	Name string
	// Slots is how many runs may hold the limit at once, at least 1. Each
	// engine asks with its own: while programs differ, the lower one waits
	// for the runs of the higher.
	Slots int
	// Spacing is the least time from one slot given to the next, by the
	// store's clock. 0, the default, is none.
	Spacing time.Duration
}

// valid is why l is no limit, or nil.
func (l Limit) valid() error {
	if l.Name == "" || !isText(l.Name) || l.Slots < 1 || l.Spacing < 0 {
		return errors.New("a Limit needs a Name, UTF-8 with no NUL, at least one slot, and no negative Spacing")
	}
	return nil
}

// Under has an effect run only with a slot of l, which it gives back
// as it returns: waiting for its next attempt, a signal or its timer, a run
// holds none, and needs none to take a signal or its timer. Raise the saga's
// Version when an effect comes under a limit, or under another: a program
// that does not know of it would run the effect with no slot. An effect is
// under one limit at most.
func Under(l Limit) StepOption { return func(s *step) { s.under = append(s.under, l) } }

// BeginOption says how one run is begun.
type BeginOption func(*beginning)

type beginning struct{ priority Priority }

// WithPriority gives a run a priority of its own, in place of its
// Definition's.
func WithPriority(p Priority) BeginOption { return func(b *beginning) { b.priority = p } }
