# Design

A saga is work that spans services and outlasts a process: reserve, charge,
ship, and undo what was done when a later step cannot be. Done in memory by
one process, it is lost with that process, and what was half done is left
for whoever reconciles orders. `saga` keeps each run in a store, so that a
crash, a restart or a lost node is followed by the run going on from where
it was. It is built on braid.services/proc's public API alone.

The [README](../README.md) says what the package does;
[INVARIANTS.md](INVARIANTS.md) what it promises, and the tests that hold it
to that. This file says why each part is as it is.

## A run is a record

- **A run is a state and a protobuf message.** The machine keeps no state
  of its own: the state is a value in the record, beside the data, and the
  two are saved whole. Nothing is replayed: the code that runs after a
  crash is the effect of the state the record is in, so an effect is
  ordinary Go, goroutines and `select` included, and a new version of the
  program takes a run up where the record says it is. Temporal replays a
  history through the workflow's code, which forbids both; DBOS runs the
  function again and skips the steps it has, which still asks for the same
  steps in the same order.
- **Two versions of a program can share a store.** In a rolling deploy the
  old program meets the new one's runs, in states its machine lacks. So a
  saga has a version (`Definition.Version`), a run keeps the highest that
  began, signalled or worked on it, and an engine claims only the runs its
  version reaches: the old program leaves alone what the new one has
  touched, and the new one takes up the old one's runs as they are. Raise
  it when the machine gains a state, an event or a timer. A record a
  program cannot read though its version says it can is `Stuck`, with why.
- **A state has an effect, or waits.** `Do` gives a state the function that
  runs when a run enters it. The effect fires the event that moves the run
  on, with `Run.Fire`; what it wrote to `Run.Data` is saved with the new
  state. One that returns `nil` without firing has done its part, and the
  run waits in the state, to leave it by a signal or its timer. A state
  with no transition out but internal ones ends the run: it is `Done`. An
  internal transition (`Stay`) takes its event without a new visit: the
  effect is not run again, and the state's timer stands.
- **Signals wait for the state that takes them.** `Signal` saves an event
  and its payload with the run; the machine takes it when it is in a state
  that takes it, the earlier first, and those it takes go by one it does
  not. One that comes early is kept, where luno/workflow drops it. `Accept`
  names the events a saga takes from outside. A signal makes its run due
  without cutting a backoff short (`RetryAt`). One the saga does not
  accept, that does not decode, or whose `Accept` function panics is
  dropped. A run holds 64 that wait, and refuses more.
- **A timer is a time in the record.** `After(state, d, ev)` fires `ev` on
  a run still in that visit to `state` when `d` has passed, between
  attempts if its effect is failing. The store finds the runs whose time
  has come; no process waits for them. It fires once: a machine that does
  not take it, or takes it by an internal transition, stays with no timer.

## The machine is saga's own

grpcproc's saga took its machine from `github.com/floatdrop/fsm`. Here the
machine is part of the package, so a saga is declared with saga's API alone
and reads like the rest of braid: states of any comparable type, events
that `NewEvent` makes, `Initial`, and `From(s).On(ev).To(t)` or `.Stay()`.

- **A transition is a lookup.** There are no guards and no transition
  actions: an effect fires the event it chooses, and `Accept` writes a
  signal's payload. So taking a signal or a timer cannot fail, but by a
  panic in `Accept`'s function, which drops the signal: grpcproc's retry of
  a signal or a timer whose action failed, a `Poll` later, has no cause
  left. `Run.Fire(ev)` takes no ctx and no argument.
- **An event is its name and its payload type.** The record keeps a
  signal's event by name, so two events of one name are one event, and
  `Start` refuses one name with two payload types. The type parameter is
  what a signal of the event carries, from `Signal` to `Accept`'s function,
  `Unit` for none, so a payload of the wrong type does not compile, or is
  refused before it is sent. `Sequence`'s events are its own, which
  `NewEvent` cannot make, as fsm told its declarations apart: a caller's
  `done` is not a step's.
- **`Start` checks what fsm checked.** One `Initial` state, with a way
  out; every state reached from it; one transition from a state on an
  event. A machine that would end every run as it began, or that names a
  state no run can reach, is a mistake found before a run is begun.

## Effects run at least once

The record is saved after the effect, before the next one or as the run
waits, so a crash between the two runs the effect again. That cannot be
avoided, only made safe:

- **`Run.Key` is the same for every attempt** of one visit to a state (the
  saga's name, the run's id, the state and how many states the run has
  entered), and it travels, with the fence, in the metadata of every send
  and call the effect makes with its ctx, through proc's `WithMetadata`.
  `KeyOf` reads them from the context of the message a participant
  handles. A participant that keeps the key with what it did answers a
  repeat with what it answered before.
- **The key names a visit, not a request.** proc passes a message's
  metadata on to what its handler sends, as trace context goes, so a
  participant's own participants see the key: what an effect starts keeps
  its key however far it goes. A participant keeps what it did by the key
  and what it was asked, and one that must not pass the key on sends with
  `WithOnlyMetadata`.
- **An error is tried again; an unknown outcome is an error.** An effect
  that returns an error is run again after a backoff that doubles
  (`Backoff`, 100ms to a minute by default); how many times it failed, and
  why, are in the record. A call that timed out may have been handled, so
  the effect returns its error and is tried again with the same key, never
  taken for a refusal. A refusal is an answer, and the effect fires an
  event for it. `Attempts(n)` bounds the tries, and `Permanent(err)` ends
  them at once. Then `Otherwise(ev)` fires `ev`, for a machine that has a
  way on from there, and keeps the error as the run's `Cause`; with none,
  the run is `Stuck`, kept as it is, until `Resume` has it tried again. A
  compensation that keeps failing has no automatic answer, and a run that
  is dropped is worse than one that waits for a person.

## One owner at a time

```mermaid
sequenceDiagram
    participant E1 as engine on a
    participant S as Store
    participant E2 as engine on b
    E1->>S: Claim the runs that are due (lease 30s)
    S-->>E1: run r, epoch 5
    Note over E1: a process for r runs the state's effect, renewing the lease every quarter of it
    E1->>S: Save(r, epoch 5): the state after the effect
    Note over E1: a is cut off: renewals fail, so the effect's ctx ends with a quarter of the lease left
    E2->>S: Claim, once r's lease is out
    S-->>E2: run r, epoch 6
    E1--xS: Save(r, epoch 5): refused, an older epoch
    Note over E2: the effect runs again with the same Run.Key, with epoch 6 as the fence in its metadata
```

Each claim raises the run's epoch, and the store refuses a write with an
older one, so an engine that was cut off cannot save over the new owner,
however late its write reaches the store. Its effect's ctx ends when the
store says the run is another's, or when a quarter of its lease is left
and no renewal got through; a renewal that hangs is one that failed, tried
again a sixteenth of the lease later. The engine counts the lease by its
own clock, from before it asked, so a store's clock or a late answer
cannot make it keep a run past its lease. The owner saves before each
effect and when it lets the run go, so a run that waits costs one write; a
save the store fails is asked again, a `Poll` apart, while the lease
holds, and a save leaves the lease as it is. Signals are added by anyone,
beside the state, and a run let go while one is unseen stays due.

- **The store is the only moving part.** luno/workflow needs a record store
  with an outbox, an event stream, a role scheduler and a timeout store.
  Here the next step is driven by the process that owns the run, ownership
  is a lease in the store, a timer is a field of the record, and nothing is
  published, so `Store` is one interface: `Create` if absent, `Claim`,
  `Save` (fenced), `Renew`, `Signal`, `Resume`, `Get` and `List`.
  `saga.Memory` keeps the runs in memory; `braid.services/saga/postgres`
  keeps them in PostgreSQL, a row per run with its inbox on it, so every
  change to a run is one statement on its row, and `Claim` skips a row
  another statement holds; `braid.services/saga/sqlite` keeps the same row
  in SQLite (see [One file](#one-file-one-writer)); `sagatest.Store` is what
  every store must pass.
- **The lease stays on the run's record.** A lease of its own, in a part
  of the store keyed apart from the runs, would let other modules reuse
  saga's fencing, at the cost of a transaction for every `Save` in
  PostgreSQL. `Renew` takes the run's saga, id and epoch, so such a move
  would stay inside the stores.
- **A run at work is a process.** The engine is a process on each node that
  runs sagas, named `saga`; it claims on a tick (`Config.Poll`, a second),
  when told a run has something to do, at the time a run it let go said it
  would be due, and when a run's work ends while it is full; never sooner,
  so a store whose clock runs ahead of the engine's is not asked again and
  again for a run due by its clock only. It spawns a process per run it
  claims, labelled `saga:<name>` and linked to it, which lives while the
  run has work. So a run at work is in the process list, its effect's calls
  come from it, and the node's stop ends it: its ctx is cancelled, nothing
  is saved, its lease is let go, and another engine claims the run at its
  next tick, a claim under way as the node stops given a second to do the
  same. A node that dies leaves the lease to run out (`Config.Lease`, 30s).
  A run that waits is a record and no more.
- **The Inspector sees what is at work, not the runs.** proc has no query
  path, so the engine answers no question about the store: its inspect map
  gives each saga it runs with its version, and each run it works on with
  its process, from the claim to the process's `Down`. A run's process has
  no map of its own, as it does not call `Receive` while it works, and proc
  answers an inspect from there. A console page of runs, with their data,
  waits for a query path in proc; `Get`, `Wait`, `List` and `Resume` are
  the Go API meanwhile.
- **`Sequence` is the saga of the textbooks, as a machine.** Steps in
  order, each with what undoes it: a step that fails for good up to the
  pivot has the steps done so far undone, last first, itself included,
  since it may have happened, and the run ends `failed`, with why in its
  `Cause`; after the pivot the steps are tried until they work, and one
  that cannot is `Stuck`. An undo must do nothing for a step that never
  happened. It builds a `Definition` like any other, so its runs are begun
  and asked about as any other's.

## One file, one writer

A service on one machine whose state is a SQLite file wants its sagas in
that file, not a PostgreSQL beside it. `braid.services/saga/sqlite` is
`postgres` made again for what SQLite is: a file with one write lock and no
server.

- **A change is a transaction that writes from its start.** There are no
  row locks and no `SKIP LOCKED`, and none are missed: under `BEGIN
  IMMEDIATE` nothing else writes, so a claim takes its runs, and a refused
  signal learns why, with nothing changing between two statements. A
  transaction begun as a read would have to become a write, which SQLite
  refuses at once if another wrote meanwhile.
- **The store waits for the lock itself.** An engine counts on every method
  returning when its `ctx` ends, a `Renew` above all, and SQLite's own wait,
  `busy_timeout`, does not end with it in mattn/go-sqlite3, nor in older
  modernc.org/sqlite. So the store sets it to 0 on the connection it
  borrows, asks again until it has the lock or its `ctx` ends, and puts it
  back; and it does not wait past its `ctx` for a driver that meets a lock
  as it opens a connection. Returning `SQLITE_BUSY` instead would be right
  too, as an engine tries again what failed, but a busy file would then cost
  renewals, and in the end leases, and fail a `Begin` that had only to wait.
  It knows the error by SQLite's words, "database is locked", the one thing
  drivers have in common, as the module requires none.
- **A claim does not wait for long.** `postgres`'s skips the rows another
  statement holds, and is answered at once; here it waits for whoever
  writes, and an application's import may write for longer than a lease. The
  engine counts a lease from before it asks for the claim, so one counted
  from when the lock came would be given up by its engine while the store
  kept everyone from the run for the whole of it. So the store counts from
  the call as well, and a claim that has waited half a lease is given up.
- **It asks every millisecond.** SQLite's lock goes to whoever asks as it
  comes free, so a wait that backs off, as `busy_timeout`'s does, loses to a
  program that writes without a pause: with waits that grew to 32 ms, a
  renewal beside such a writer took up to five seconds, and engines lost
  their leases. At one millisecond the median was 20 to 90 ms, and the worst
  about a second. It costs little, as the writes of one `Store` take turns
  in the program first, and one of them asks.
- **The clock is the program's.** SQLite has no other: its `now` is the
  same wall clock, to the millisecond. The store passes `time.Now`, kept in
  microseconds as `postgres` keeps its times. Programs on one machine share
  it, which is as far as a SQLite file is shared. It goes on while the
  machine sleeps and an engine's monotonic clock does not, so after a long
  sleep the store's leases are over before the engine's: I02 holds while
  the two agree, and what it does not cover, the key and the fence do.

## No wire of its own

saga has no proto. grpcproc's saga had one, for the Inspector's queries
and controls, and proc has no queries: the engine's inspect map shows what
is at work, and `Get`, `List`, `Wait` and `Resume` ask the store. What
travels between programs is three names, each changed only in a minor
release: the metadata keys `braid-saga-key` and `braid-saga-fence`, and
the name of `postgres`'s advisory lock, `braid.services/saga/postgres`
and the version table's name.

## Checked from outside

What the package promises shows in the records a store holds and in what
effects and participants see, so each promise has a test, and
`FuzzEngines` checks them all on every input: three nodes, an engine on
each, sharing a store through ways to it that fail, hang, or deliver a
write after its caller gave up; nodes stopped, killed and restarted; runs
begun, signalled and resumed through any node. `scripts/bugs.sh` puts
each bug of its list back and checks that a test, or the fuzzer, finds it.
There is no model of the claim and save protocol: one comes if a bug put
back escapes the fuzzer.

Not built: stores in etcd and in a leader's checkpoint, a wrapper for
participants, steps side by side, and retention of finished runs.
