<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# saga

[![CI](https://github.com/braid-services/saga/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/saga/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/saga/actions/workflows/ci.yml)

Sagas for [braid.services/proc](https://github.com/braid-services/proc),
package `saga`: durable workflows across services. Reserve, charge, ship,
and undo what was done when a later step cannot be. Each run is kept in a
store, so with a store that outlasts the program, a crash, a restart or a
lost node is followed by the run going on from where it was. The stores
are in memory, which the nodes of one program can share; in PostgreSQL, in
[`braid.services/saga/postgres`](postgres/README.md); and in a SQLite file,
which the programs of one machine can share, in
[`braid.services/saga/sqlite`](sqlite/README.md) (see [Stores](#stores)).

```sh
go get braid.services/saga
```

## Sequence

The saga of the textbooks is steps done in order, each with what undoes
it:

```go
orders, err := saga.Sequence("order",
    saga.Step("reserve", reserve).Undo(release),
    saga.Step("charge", charge).Undo(refund).Pivot(),
    saga.Step("ship", ship),
)

eng, err := saga.Start(node, saga.Config{Store: store}, orders)
created, err := orders.Begin(ctx, eng, "order-123", &ordersv1.Order{Sku: "apple"})
snap, err := orders.Wait(ctx, eng, "order-123") // once it is Done or Stuck
```

A step is an effect, a function of the run's ctx and the run:

```go
func charge(ctx context.Context, r *saga.Run[saga.Stage, *ordersv1.Order]) error {
    _, err := payments.Call[*paymentsv1.Charged](ctx, r.Process(), &paymentsv1.Charge{Order: r.ID()})
    return err // tried again, with the same key, until it works
}
```

Returning `nil` is the step done. A step that fails for good up to the
pivot has the steps done so far undone, last first, itself included,
since it may have happened; the run then ends in `StageFailed`, with why
in its `Cause`. After the pivot the run only goes forward, and a step that
fails for good leaves it `Stuck`. Without a pivot, the last step is it. A
step fails for good only by a `Permanent` error or by running out of its
`Attempts`; with neither, it is tried until it works.

An undo must do nothing for a step that never happened, or the rest of one
that happened in part. The run's stages are the steps' names, `undo
<name>` while that step is undone, `StageDone` and `StageFailed`.
[`example_test.go`](example_test.go) runs two orders through a sequence,
one whose card is declined.

## A machine of its own

A saga that is more than a line of steps declares its machine: its states,
of any comparable type, its events, and the transitions between them.

```go
var (
    reserved = saga.NewEvent[saga.Unit]("reserved")
    refused  = saga.NewEvent[saga.Unit]("refused")
    charged  = saga.NewEvent[saga.Unit]("charged")
    declined = saga.NewEvent[saga.Unit]("declined")
    released = saga.NewEvent[saga.Unit]("released")
)

orders := saga.Define[*ordersv1.Order]("order",
    saga.Initial(Reserving),
    saga.From(Reserving).On(reserved).To(Charging),
    saga.From(Reserving).On(refused).To(Refused),
    saga.From(Charging).On(charged).To(Done),
    saga.From(Charging).On(declined).To(Releasing),
    saga.From(Releasing).On(released).To(Refused),
).
    Do(Reserving, func(ctx context.Context, r *saga.Run[State, *ordersv1.Order]) error {
        res, err := stock.Call[*inventoryv1.Reserved](ctx, r.Process(), &inventoryv1.Reserve{Order: r.ID(), Sku: r.Data.Sku})
        if err != nil {
            return err // tried again, with the same key
        }
        if res.Refused != "" {
            r.Data.Refusal = res.Refused
            return r.Fire(refused)
        }
        return r.Fire(reserved)
    }).
    Do(Charging, charge).
    Do(Releasing, release)
```

An event's type parameter is the payload a signal of it carries, `Unit`
for none (see [Signals](#signals)). Two events of one name are one event.
`From(s).On(ev).Stay()` is an internal transition: it takes the event
without leaving the state. A transition is a lookup of a state and an
event, with no guard and no action: an effect fires the event it chooses,
and `Accept` writes a signal's payload.

`Start` refuses a machine with no `Initial` state or two, an `Initial`
state with no way out, a state no transition reaches, two transitions from
one state on one event, or one event name with two payload types; and a
definition with an effect or a timer for a state the machine lacks or that
ends a run, or an `After`, `Otherwise` or `Accept` of an event no
transition takes. A run's state is kept as `fmt` prints it, so states must
print differently, and as UTF-8 with no NUL, as must the saga's name and
its events' names.

## A run is a state and its data

A run is one state of the machine and one value of the saga's protobuf
message, kept together as one record. `Begin` starts a run in the
`Initial` state; its id, UTF-8 with no NUL, is unique within the saga, so
beginning it again is no error and changes nothing, and the id is the
idempotency key of whoever begins it. `Begin`, `Signal`, `Notify`,
`Resume`, `Get` and `Wait` take an engine started with the definition
itself, and refuse any other with `ErrNotStarted`.

`Do` gives a state its *effect*, the function that runs when a run enters
the state. The effect does its work and fires the event that moves the run
on, with `Run.Fire`; what it wrote to `Run.Data` is saved with the new
state. An effect that returns `nil` without firing has done its part, and
the run waits in the state, for a signal or its timer. A state with no
effect waits from the start. A state with no transition out but internal
ones ends the run: it is `Done`.

Nothing is replayed. After a crash, the code that runs is the effect of the
state the record is in, so an effect is ordinary Go, goroutines and
`select` included, and a new version of the program takes a run up where
the record says it is. That is the difference from Temporal, which replays
a history through the workflow's code and forbids both, and from DBOS,
which runs the function again and asks for the same steps in the same
order.

| `Run` | |
| --- | --- |
| `Data` | the run's data; saved when the effect returns `nil`, dropped when it fails |
| `ID()`, `State()` | as `Begin` was given it, and the state it is in |
| `Fire(ev)` | moves the run on; once the machine has taken an event, another `Fire` is `ErrFired`, a `Permanent` error |
| `Process()` | the run's process: the `Caller` of the effect's sends and calls |
| `Key()`, `Fence()` | the idempotency key of this visit, and the run's epoch, raised by each claim of it |
| `Attempt()` | which attempt of the effect this is in this visit, from 1 |

An event the machine does not take in the state is a `Permanent` error:
trying again would not change the machine. An internal transition takes
its event without a new visit: the effect is not run again, and the
state's timer stands.

## An effect runs at least once

The record is saved before each effect and when the run waits, not as an
effect returns, so a crash after an effect and before the next save runs the
effect again, on whichever node takes the run up. That cannot be avoided,
only made safe: what an effect asks of others must be safe to ask twice.

`Run.Key` names the visit to the state, the same for every attempt of it:
the saga's name, the run's id, the state and how many states the run has
entered, as in `order/order-123/Charging/2`, each part with its `%` and
`/` escaped as `%25` and `%2F`, so that no two visits share a key. The
effect's `ctx` carries the key and the fence as proc metadata
(`braid-saga-key`, `braid-saga-fence`), so every send and call it makes
with that `ctx` carries them too. A participant reads them with `KeyOf`, from its
message's context, keeps the key with what it did, and answers a repeat
with what it answered before:

```go
ctx, cancel := m.Context(p.Context())
defer cancel()
if key, fence, ok := saga.KeyOf(ctx); ok {
    prev, seen := payments.Find(key, req.Order) // what it did for this key and request
    switch {
    case seen && fence < prev.Fence:
        return m.Reply(nil, errStale) // an earlier owner's request, late
    case seen:
        payments.RaiseFence(key, fence) // the highest seen for key
        return m.Reply(prev.Answer, nil)
    }
}
// charge, then keep key, the request, fence and the answer
```

The fence grows with each engine that claims the run, so a participant
that keeps the highest it has seen for a key can refuse a request a
previous owner sent before it lost the run.

The key names a visit, not a request: an effect may ask one participant
two things, and proc passes a message's metadata on to what its handler
sends, so a participant's own participants see the key too. Keep what was
done by the key and what was asked. A participant that sends on without
the key sends with proc's `WithOnlyMetadata`.

## Failures

An effect that returns an error is run again after a backoff, with the same
key; how many times it failed, and why, are in the record. A call that
timed out may have been handled, so the effect returns its error and is
tried again; it is never taken for a refusal. A refusal is an answer, and
the effect fires an event for it.

| Option of `Do` | |
| --- | --- |
| `Backoff(lo, hi)` | the wait after the first failure, doubling to `hi`; 100ms to a minute by default |
| `Attempts(n)` | the tries in one visit before the effect has failed for good; 0, the default, is no bound |
| `Otherwise(ev)` | fires `ev` once the effect has failed for good |
| `Under(limit)` | runs the effect with a slot of `limit` only (see [Limits](#limits)) |

`Permanent(err)` marks an error trying again cannot get past: the effect is
not run again; `Permanent(nil)` is nil. An effect that panics, or returns an
error whose `Error` panics, has failed, and is tried again. Once an effect has failed for good, by a `Permanent` error or
by running out of `Attempts`, its `Otherwise` fires and the run goes on from
where the machine takes it; the error is kept as the run's `Cause`. One the
machine takes by an internal transition leaves the run waiting in the state,
for a signal or its timer. With no `Otherwise`, or one the machine does not
take in the state, the run is `Stuck`: kept as it is, and shown as such,
until `Resume` has its effect tried again, its attempts counted from none.
A compensation that keeps failing has no automatic answer, and a run that is
dropped is worse than one that waits for a person.

## Signals

A signal is an event sent to a run from outside it: a payment confirmed, a
person who approved, a parcel delivered. `Accept` names the events a saga
takes from outside, and how a payload is written to the run's data;
`AcceptSignal` takes one with no payload.

```go
var (
    paid      = saga.NewEvent[*paymentsv1.Paid]("paid")
    cancelled = saga.NewEvent[saga.Unit]("cancelled")
)

orders.
    Accept(paid, func(o *ordersv1.Order, p *paymentsv1.Paid) { o.PaymentId = p.Id }).
    AcceptSignal(cancelled)

err := orders.Signal(ctx, eng, "order-123", paid, &paymentsv1.Paid{Id: "pay-9"})
err = orders.Notify(ctx, eng, "order-123", cancelled) // no payload
```

A signal is kept with the run until its machine is in a state that takes it.
In each state the machine takes the first signal waiting that the state
takes, so of the signals a state takes, the earlier is taken first; one
that comes early waits for its state while later ones go by. The effect of a
visit runs before any signal moves the run on from it. A run holds
`MaxInbox` (64) signals that wait, and `Signal` refuses more with
`ErrInboxFull`; one that no state takes waits until the run ends, so a
sender that repeats itself can fill it. A run that has ended refuses signals
with `ErrEnded`, and an id with no run is `ErrNoRun`; an event the saga does
not `Accept`, or of another payload type, is refused before it is sent.

A signal that cannot be delivered, with a payload that does not decode or
whose `Accept` function panics, is dropped and logged, and the run stays as
it was.

## Timers

```go
orders.After(AwaitingPayment, 24*time.Hour, expired)
```

`After` fires an event on a run still in the same visit to the state once
the time has passed since it entered it, between attempts if its effect is
failing. The time is a field of the record, and the store finds the runs
whose time has come, so a timer outlasts the engine that set it, and no
process waits for it. It fires once: a machine that does not take it, or
takes it by an internal transition, stays in the state with no timer.

## Priorities

A run has a priority: `Lowest`, `Low`, `Normal`, `High` or `Highest`. Its
definition gives it, `Normal` if it says nothing, and `Begin` may give one
run its own; it stays the run's to its end.

```go
message := saga.Define[*feedv1.Message]("message", rules...).Priority(saga.High)
history := saga.Define[*feedv1.Message]("history", rules...)

_, err := history.Begin(ctx, eng, "42", m, saga.WithPriority(saga.Low))
```

Of the runs an engine may take, of all its sagas, it takes the highest
priority first. The order is strict: while higher runs are always ready, a
lower one waits, however long. An engine whose places are all taken takes
nothing until one comes free; it stops no run for another.

Within a priority, the run that has been ready longest is first: since it was
begun, or, if it waited for a signal or its timer, since that came. It keeps
that place until it waits for one again, from state to state, between the
attempts of an effect and when its engine stops or dies. So a run that was
interrupted, or failed, goes on before those that became ready after it.

## Limits

A limit bounds how many runs are in the effects under it at once, of all the
sagas, on all the engines that share the store: for a service that takes one
request at a time, say.

```go
feed := saga.Limit{Name: "feed", Slots: 1, Spacing: 1500 * time.Millisecond}
model := saga.Limit{Name: "model", Slots: 1}

message.
    Do(Fetching, fetch, saga.Under(feed)).
    Do(Judging, judge, saga.Under(model)).
    Do(Alerting, alert)
history.
    Do(Fetching, fetch, saga.Under(feed)).
    Do(Judging, judge, saga.Under(model))
```

A run holds a slot while its effect runs, and no longer: it gives it back as
the effect returns, and holds none while it waits for its next attempt, a
signal or its timer. It needs none to take a signal or its timer either. A
free slot goes to the first run that waits for it, by its priority and its
place, of whatever saga. A run that goes from one effect under a limit to
another under the same one gives its slot back between them, and a run of a
higher priority may have it first.

A run that waits for a slot is a record and no more: no process, no place of
`Config.Concurrency`, no lease. Thousands that wait for one limit keep no
one from a step under another, or under none. `Spacing` is the least time
from one slot given to the next, by the store's clock, whichever engines they
go to; 0 is none.

The promise is as strong as that of one owner for a run. A slot is held
under the run's lease, so an engine that dies frees its slots as its leases
end, and one that is cut off from the store ends its effects before that. The
engine that frees a slot gives it on at once, if it has a run and a place for
it; the other engines find it at their next `Poll`.

The name is what makes a limit one: in an engine, two limits of one name must
be the same. Programs may differ, while a change is rolled out. Each then
claims by its own `Slots` and `Spacing`, so with a lower count in one, that
one waits until enough slots are free. A step that comes under a limit needs
the saga's [`Version`](#two-versions-of-a-program) raised. An effect is
under one limit at most. A step of a `Sequence`, and its `Undo`, take `Under`
as any option of `Do`.

The time of `After` counts from the state's entry, the wait for a slot
included, but the effect's first attempt comes before the timer, as always.
A step under a limit costs a claim more than one under none, to take the
slot, and one to give it on.

## Engines

`Start` runs sagas on a node, from a store, until the node stops. Engines
on several nodes that share a store share the runs.

| `Config` | |
| --- | --- |
| `Store` | keeps the runs; required |
| `Name` | the engine's process's registered name; `saga` by default |
| `Poll` | how often the engine asks the store for runs that are due, and `Wait` about a run; 1s |
| `Lease` | how long a claim holds a run without being renewed; 30s |
| `Concurrency` | how many runs the engine works on at once, those that wait not among them; 64 |

The engine is a process. It claims the runs that have something to do on
each tick; at once when a run is begun, signalled or resumed through it;
at the time a run it let go said it would be due, or a limit's `Spacing`
ends, if that comes before the next tick, by the engine's own clock; as soon
as a run of its own gives back a slot; and as soon as a run's work ends
while it is full. For each run it claims it spawns a process, labelled
`saga:<name>` and linked to it, which lives while the run has work and
exits when it waits. A run that waits is a record and no more.

Each claim is for a lease, and raises the run's epoch. While the run is
worked on, the engine renews the lease a quarter of it after the claim and
after each renewal, and tries a renewal that failed again a sixteenth of it
later, logging the first failure. It counts the lease by its own clock,
from before it asked for the claim. Only the owner writes the run's state,
and the store refuses a write with an older epoch, so an engine that was
cut off, and whose lease another took, cannot save over it. An effect's
`ctx` ends when the store says the run is another's, or when a quarter of
the lease is left and no renewal got through, before another engine may
have it; the new owner runs the effect again, with the same key.

When the node stops, a run's `ctx` is cancelled, nothing is saved, and its
lease is let go, so another engine claims it at its next `Poll`, without
waiting the lease out. A claim under way as it stops has a second, in
all, to answer and to let its runs go likewise; past that they wait out
their leases. A node that dies leaves the lease to run out.

## Two versions of a program

In a rolling deploy the old program meets the new one's runs, in states its
machine lacks. So a saga has a version, `Definition.Version(v)`, and a run
keeps the highest that began, signalled or worked on it. An engine claims
only the runs its version reaches: the old program leaves alone what the
new one has touched, and the new one takes up the old one's runs as they
are. Raise the version when the machine gains a state, an event or a timer.
A record a program cannot read though its version says it can is `Stuck`,
with why.

Raise it too when an effect comes under a limit, or under another one: the
old program would run it with no slot, or one of the limit it was under.
Once an engine of the new version has asked the store for runs, the old
program is given none of that saga, not even those it begins, and a run it is
at the effect of then holds a slot until it is done: of the limit it had, or,
if it had none, of the new one. So each limit holds through the deploy. A
program that does not raise the version has no such promise.

A version raised by one that leaves the saga's limits as they are takes
nothing: the old program keeps them too, and goes on with its runs. Raised by
more, it takes them all, since what the versions between had is not known.

It stays so if the old program is deployed again: the runs it begins wait for
a newer one, and its engine logs a warning at the first. So to take a limit
back, deploy the machine without it under a version higher still, which is
given all the runs. The READMEs of [postgres](postgres/README.md#going-back)
and [sqlite](sqlite/README.md#going-back) say how to give them to a program of
a lower version.

## Asking about a run

`Get` returns a run as it stands, `Wait` once it is `Done` or `Stuck`, both
as a `Snapshot`: its state, data, status, the failures of the state's
effect in this visit, the last error, the `Cause`, and the `Limit` its effect
waits for a slot of, or runs with one of. A run is `Active`
while it goes on, at work or waiting for a signal, a timer or its next
attempt. `Store.List` returns the records of a saga, by id.

From outside the program, the node's Inspector shows each engine's inspect
map: each saga it runs with its version (`saga order: v2`), each limit they
are under as it has it (`limit feed: 1, 1.5s apart`), how many runs
it works on (`working`), and each of them with its process
(`run order/order-123: <a.1.7>`). The engine takes no calls: it answers
one with an error. A run's data stays in the store.

## Stores

`Store` is one interface: `Create` if absent, `Claim`, `Save` (fenced by
the epoch), `Renew`, `Signal`, `Resume`, `Get` and `List`. The engine has no
state of its own: ownership is a lease in the store, a timer is a field of
the record, a slot of a limit is a lease on a run that names it, and nothing
is published, so the store is the only part that must outlast a process.

`saga.Memory()` keeps the runs in memory: for tests, and for sagas that
need not outlast their program.
[`braid.services/saga/postgres`](postgres/README.md) keeps them in
PostgreSQL:

```go
store, err := postgres.NewStore(db, "braid_sagas") // db is a *sql.DB
err = store.Migrate(ctx)                            // or apply store.Schema() yourself
eng, err := saga.Start(node, saga.Config{Store: store}, orders)
```

[`braid.services/saga/sqlite`](sqlite/README.md) keeps them in SQLite, in a
file that may be the application's own: for a service on one machine, with
nothing else to run. It is made the same way, and its README says what the
application sets on its connections:

```go
store, err := sqlite.NewStore(db, "braid_sagas") // db is a *sql.DB
```

A store of your own must pass
[`sagatest.Store`](sagatest/store.go), which checks what an engine relies
on:

```go
func TestStore(t *testing.T) {
    sagatest.Store(t, func(t *testing.T) saga.Store { return openEmpty(t) })
}
```

Every method returns when its `ctx` ends, and `Save` and `Renew` with
another epoch than the run's return `ErrLost`.

## Not built yet

Stores in etcd and in a leader's checkpoint, a wrapper for participants
that answers a repeated key and refuses a lower fence, steps that run side
by side, and retention of finished runs.

The guide is [Sagas](https://braid.services/docs/sagas) on braid.services.

[docs/DESIGN.md](docs/DESIGN.md) has the reasons behind the design,
[docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises and the
tests that hold it to that, and [CHANGES.md](CHANGES.md) how to move from
floatdrop/grpcproc's saga.
