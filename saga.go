package saga

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"braid.services/proc"
)

// Status is where a run stands with its engine.
type Status uint8

const (
	// Active is a run that goes on: at work, or waiting for a signal, a
	// timer or its next attempt.
	Active Status = iota
	// Done is a run whose machine reached a state with no way out.
	Done
	// Stuck is a run whose effect failed for good with no Otherwise to
	// fire. It is kept as it is until Resume.
	Stuck
)

func (s Status) String() string {
	switch s {
	case Active:
		return "active"
	case Done:
		return "done"
	case Stuck:
		return "stuck"
	}
	return "status(" + strconv.Itoa(int(s)) + ")"
}

// Record is a run as a Store keeps it.
type Record struct {
	Saga string // the Definition's name
	ID   string // the run's, unique within its saga
	// SagaVersion is the highest Definition.Version that began, signalled or
	// worked on the run. An engine claims a run only if its saga's version
	// is at least that: an older program leaves a newer one's runs alone.
	SagaVersion uint64

	State string // the machine's state, as fmt prints it
	Data  []byte // the run's data, a protobuf encoding
	// Visit counts the states the run has entered, the first included. It
	// tells two visits to one state apart, in Run.Key and for a timer.
	Visit uint64
	// EffectDone is set once the state's effect is through for this visit:
	// it returned nil without firing, or failed for good and its Otherwise
	// kept the run in the state. The run waits, and the effect is not run
	// again in this visit.
	EffectDone bool
	Attempts   int    // how many times the effect failed in this visit, while it is tried
	Error      string // why it failed last while it is tried, or why the run is Stuck
	// Cause is the error an Otherwise last fired with: why the run left its
	// way, kept for the rest of it.
	Cause string

	Status Status
	// Priority is the run's as it was begun, and Since its place among the
	// runs of that priority, the earliest first: when it became ready, by
	// its Begin, its timer, a signal or a Resume. It keeps its place from
	// there on, from state to state, between the attempts of an effect and
	// while it waits for a slot, until it waits for a timer or a signal
	// again. A Since of zero, or past a Wake that is set, is the Wake.
	Priority Priority
	Since    time.Time
	// Limit is the Limit, by Name, that the state's effect is Under, until
	// it has run: a run with an owner holds a slot of it, and one with none
	// waits for a slot, from RetryAt on.
	Limit string
	// Wake is when the run is next due, with no slot: the sooner of RetryAt
	// and Deadline when its owner let it go, or Deadline if it waits for a
	// slot. Zero is never. A signal its owner has not seen makes a run due
	// whatever its Wake.
	Wake time.Time
	// RetryAt is when the effect, having failed, is next tried; zero if it
	// is not waiting for that.
	RetryAt time.Time
	// Deadline is when the timer of this visit fires; zero if it has none.
	Deadline time.Time

	// Owner is the engine working on the run, "" for none, until
	// LeaseUntil. Epoch counts the claims of the run: it is the fence a
	// Save must present.
	Owner      string
	LeaseUntil time.Time
	Epoch      uint64

	// Inbox is the signals waiting, in the order they came. A Save removes
	// those in Consumed, by Seq, and says in Seen the highest Seq its owner
	// has looked at. A record a store returns has no Consumed.
	Inbox    []Signal
	Consumed []uint64
	Seen     uint64

	Revision  uint64 // counts the writes to the record
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Signal is an event sent to a run from outside it, kept until its machine
// is in a state that takes it.
type Signal struct {
	Seq     uint64 // set by the Store, growing per run
	Event   string // the event's name
	Payload []byte // its payload, a protobuf encoding; nil for a signal with none
	// Version is the Definition.Version of the program that sent it: the
	// run's SagaVersion is raised to it.
	Version uint64
}

// MaxInbox is how many signals a run holds before Store.Signal refuses more.
// A signal no state of the run takes is held until the run ends, so a sender
// that repeats itself can fill it.
const MaxInbox = 64

// ClaimSpec is what an engine asks of Store.Claim.
type ClaimSpec struct {
	Owner string        // the engine
	Lease time.Duration // how long each run is claimed for
	N     int           // how many runs, at most
	// Sagas are the sagas the engine runs, and the version it has of each.
	Sagas map[string]uint64
	// Limits are those its sagas' effects are Under, and Limited the name of
	// each such effect's, by saga and state.
	Limits  []Limit
	Limited map[string]map[string]string
}

// Claimed is what Store.Claim answers.
type Claimed struct {
	Runs []Record
	// Again is how long it is until a Claim may have more to give: a run that
	// waits for a slot that is free, and that the limit's Spacing keeps back
	// now; or, at once, runs that the store has not looked at. 0 if it knows
	// of none.
	Again time.Duration
}

// consume takes the i'th signal out of the inbox, for the owner and, at its
// next Save, for the store.
func (r *Record) consume(i int) {
	r.Consumed = append(r.Consumed, r.Inbox[i].Seq)
	r.Inbox = slices.Delete(r.Inbox, i, i+1)
}

// unseen reports whether the run holds a signal its owner has not looked at.
func (r *Record) unseen() bool {
	n := len(r.Inbox)
	return n > 0 && r.Inbox[n-1].Seq > r.Seen
}

// A Store keeps the runs. It is the one thing a saga needs that outlasts a
// process: everything else is the engine's, which has no state of its own.
// sagatest.Store checks an implementation.
//
// One engine owns a run at a time, by a lease, and only the owner writes its
// state; anyone adds signals, which are kept beside it. Every claim raises
// the run's Epoch, and a Save or Renew with another is refused with ErrLost,
// so an engine that lost its lease cannot write over its successor.
//
// Every method returns when its ctx ends: an engine gives up a lease it
// could not renew in time, and a Renew that outlasts its ctx would keep it
// from knowing.
type Store interface {
	// Create adds r, unless its saga has a run with its ID: then it returns
	// that run, and false. The run added has no owner, lease, epoch or
	// signals, and a Seen of 0, whatever r says; with a Limit, it waits for a
	// slot.
	Create(ctx context.Context, r Record) (Record, bool, error)
	// Claim gives c.Owner up to c.N runs, each for c.Lease, of c.Sagas, whose
	// SagaVersion is no more than the version given there. Only an Active run
	// is claimed that has no owner, or one whose lease ended, and
	//
	//   - is due: its Wake has come, or it holds a signal past its Seen; or
	//   - waits for a slot, its RetryAt is past, and c.Limits has its Limit,
	//     with a slot free and its Spacing gone by since the last was given.
	//     A slot is free while fewer than Slots runs, of whatever saga, have
	//     the Limit, an owner and a lease that has not ended; or
	//   - waits for a slot, its RetryAt is past, and c.Limits does not have
	//     its Limit: its saga has changed.
	//
	// Of those, it takes the highest Priority first, then the earliest Since,
	// then by saga and ID, and returns them so. It raises each one's Epoch.
	// A run claimed for a slot keeps its Limit: it holds the slot until a
	// Save takes the Limit from it or lets it go, or its lease ends. One that
	// waited for a slot and was claimed with none has no Limit, and a Wake of
	// now, so that it is due if its owner dies. Claims made at once, by
	// whatever programs, never give more than Slots.
	//
	// The first Claim with a saga in c.Limited at its version takes that saga
	// from the programs of lower versions, which would run those effects with
	// no slot, unless the last such version was one lower and had the same in
	// c.Limited: it raises the SagaVersion of every run of it that is not Done,
	// and of every one begun later, to that version, and a run one of them is
	// at work on, in a state of c.Limited, holds a slot of its limit until
	// they save it or let it go, or its lease ends.
	Claim(ctx context.Context, c ClaimSpec) (Claimed, error)
	// Save writes the state of a run its caller owns: every field but its
	// lease, Priority, Inbox, CreatedAt and Revision, and its SagaVersion
	// only if r's is higher: a signal may have raised it since the caller
	// read it. It removes the signals in r.Consumed; one past r.Seen is
	// waiting since now at the latest. The lease stays as Claim and Renew
	// left it, unless r.Owner is "": that lets the run go. Save returns the
	// record as it is kept, its inbox as it is now; ErrLost if r.Epoch is
	// not the run's.
	Save(ctx context.Context, r Record) (Record, error)
	// Renew extends the lease of a run to ttl from now; ErrLost if epoch is
	// not the run's, the run has no owner, or it held a slot and its lease
	// has ended: the slot may be another's.
	Renew(ctx context.Context, saga, id string, epoch uint64, ttl time.Duration) error
	// Signal adds s to a run's inbox, with the next Seq, which makes an
	// Active run due, and raises the run's SagaVersion to s.Version and its
	// UpdatedAt. A Since to come, or of zero, is now. ErrNoRun if there is
	// none, ErrEnded if it is Done, ErrInboxFull if it holds MaxInbox.
	Signal(ctx context.Context, saga, id string, s Signal) error
	// Resume makes a Stuck run Active, due at once and since now, its
	// attempts counted from none, its RetryAt cleared and its UpdatedAt
	// raised. ErrNoRun if there is none; a run that is not Stuck is left as
	// it is.
	Resume(ctx context.Context, saga, id string) error
	// Get returns a run, and whether there is one.
	Get(ctx context.Context, saga, id string) (Record, bool, error)
	// List returns the runs of a saga, by ID, as Go orders strings: byte by
	// byte, whatever a database's collation.
	List(ctx context.Context, saga string) ([]Record, error)
}

var (
	// ErrLost is a write by an engine that no longer owns the run.
	ErrLost = errors.New("saga: the run has another owner")
	// ErrNoRun is a signal to, or a question about, a run that is not there.
	ErrNoRun = errors.New("saga: no such run")
	// ErrEnded is a signal to a run that is Done.
	ErrEnded = errors.New("saga: the run has ended")
	// ErrInboxFull is a signal to a run that holds MaxInbox already.
	ErrInboxFull = errors.New("saga: the run's inbox is full")
	// ErrFired is a second Fire from one effect, which Fire returns as a
	// Permanent error.
	ErrFired = errors.New("saga: the effect has fired already")
	// ErrNotStarted is a run asked of an engine that was not started with
	// the saga's Definition.
	ErrNotStarted = errors.New("saga: the engine was not started with this saga")
)

// The metadata an effect's ctx carries, and so every send and call made with
// it: the run's key, the same for every attempt of one visit to a state, and
// its fence, which grows with each owner the run has.
const (
	MetadataKey   = "braid-saga-key"
	MetadataFence = "braid-saga-fence"
)

// KeyOf reads the key and the fence that came with the message ctx was made
// for, by proc's Msg.Context or a handler's ctx: those of the effect that
// sent it, or whose request its sender was handling, as proc passes a
// message's metadata on to what its handler sends (proc's WithOnlyMetadata
// sends without). The key names a visit to a state, not a request: a
// participant keeps what it did by the key and what it was asked, to answer
// a repeat as it answered before, and refuses a fence lower than it has seen
// for the key. ok is false for a message with no effect behind it.
func KeyOf(ctx context.Context) (key string, fence uint64, ok bool) {
	md := proc.MetadataFrom(ctx)
	key, ok = md[MetadataKey]
	fence, err := strconv.ParseUint(md[MetadataFence], 10, 64)
	return key, fence, ok && err == nil
}

// permanent marks an error no attempt will get past.
type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Permanent marks err as one that trying again cannot get past: the effect
// that returns it is not run again. Its state's Otherwise fires, or the run
// is Stuck. Permanent(nil) is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanent{err}
}
