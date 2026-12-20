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
  it when the machine gains a state, an event or a timer, or an effect comes
  under a limit (see [below](#a-limit-holds-through-a-deploy)). A record a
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
  every store must pass. Claims under a limit take turns, or two that count at
  once would both find the one slot free: in PostgreSQL on a row for each
  limit, which only they lock. An engine whose sagas are under none claims
  with one statement, as before, and locks no such row. That turn is a
  transaction of a few statements, so a program that vanishes between two of
  them, its host gone, would keep the others from claiming for as long as TCP
  takes to notice. So the server is told to end such a transaction after five
  seconds of silence, or half a lease if that is less, and a claim waits for
  its turn no longer than half a lease: after that its engine would give up
  what it got.
- **The lease stays on the run's record.** A lease of its own, in a part
  of the store keyed apart from the runs, would let other modules reuse
  saga's fencing, at the cost of a transaction for every `Save` in
  PostgreSQL, and a limit would count two kinds of lease. `Renew` takes the
  run's saga, id and epoch, so such a move would stay inside the stores.
- **A run at work is a process.** The engine is a process on each node that
  runs sagas, named `saga`; it claims on a tick (`Config.Poll`, a second),
  when told a run has something to do, at the time a run it let go said it
  would be due, when a run of its own gives back a slot, and when a run's work
  ends while it is full; never sooner,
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

## Who goes first

Engines took the runs that were due by their `Wake`, the time each became
due. That was right while there were places for all, and wrong for a long
queue. Every state a run entered set its `Wake` to the moment it did, and a
failure, to the end of its backoff. So a run that its engine lost at its
second step, or whose effect failed once, was due later than thousands that
had waited at their first since they were begun, and went on after all of
them. One interrupted at its first step kept its place. A queue of work that
takes hours made that hours for a run that was half done.

- **A place is a time of its own.** `Record.Since` is when the run became
  ready: by its `Begin`, its timer, a signal or a `Resume`. `Wake` says when
  it may be claimed, and `Since` in what order. It stays from state to state,
  between attempts, while the run waits for a slot, and when its owner dies;
  a wait for a signal or a timer ends it, as the run has nothing to be ready
  for. So what was begun first is finished first, and a run is passed only by
  those that were ready before it: a number that does not grow, so none of
  its priority waits for ever. The time is by the clock of whoever set it, an
  engine's or the store's, so clocks set apart order runs wrong by as much.
- **Not by when it came to its step.** The other choice was a new place at
  each step under a limit, behind those already there. With fewer places than
  work that brings back what was wrong: a run lost at its second step is
  behind every run that waits at its first. Its price is that a run which goes
  round a limit many times with no wait between, by a machine with a loop,
  has the slot each time until it is done.
- **Five priorities, and a strict order.** A priority says which of two runs
  goes first, and five levels say it for any saga: Temporal has as many. The
  order is strict, so a lower run waits while any higher is ready. A share for
  the lower ones, or ages that raise them, would make the one question a
  priority answers, whether this goes before that, depend on what else there
  is. It is the run's, as it was begun, and no `Save` changes it. An engine
  stops no effect for a run of a higher priority: an effect cut short runs
  again, and for a place to be free there are `Concurrency` and the limits,
  whose waiting runs take none.

## A limit is counted by leases

A service that takes one request at a time was kept from more by each program
for itself: a gate in memory, an engine with one place for each kind of work,
a loop beside the sagas. None of that holds on two nodes.

```mermaid
sequenceDiagram
    participant E1 as engine on a
    participant S as Store
    participant E2 as engine on b
    Note over S: runs r and q wait for limit L, of one slot: no owner, Limit L
    E1->>S: Claim, with L: 1 slot
    S-->>E1: run r, epoch 5, Limit L: it has an owner and a lease, so it holds the slot
    E2->>S: Claim, with L: 1 slot
    S-->>E2: none: one lease on a run with Limit L
    Note over E1: the effect runs, and returns
    E1->>S: Save(r, epoch 5), Limit "" or let go: the slot is free
    E1->>S: Claim, as it freed a slot
    S-->>E1: run q, epoch 2, Limit L
```

- **The store counts, and counts leases.** The record of a run whose effect is
  under a limit names it until the effect has run. With no owner, it waits for
  a slot; with one, it holds one. So a slot is a lease on a run, and there is
  no count to keep beside them, to be wrong after a crash: what frees the run
  of an engine that died frees its slot, at the same moment. The promise is
  that of one owner at a time, no more: an engine that lost its lease ends its
  effect a quarter of a lease before another may have the slot, and what the
  clocks do not agree on, the key and the fence cover. So a store refuses to
  renew a lease that has ended on a run that names a limit, which it allows
  otherwise: no one else may have the run, and someone the slot.
- **A run comes to a limited step by letting go.** The owner saves the run
  with the limit's name and no owner, and the next `Claim` gives a slot to
  whoever is first in line, which may be a run of another saga, on another
  node. A claim that kept its run and waited would hold a place and a lease
  for nothing. A step under a limit costs a claim more, and one to give its
  slot on; a step under none costs what it did.
- **Waiting runs are not due.** `Claim` finds them apart from the runs that
  are due, by limit, and takes no more than there are slots. So a queue of
  tens of thousands is read as far as the few it takes, by an index that SQL
  stores keep for it, and no other step waits behind it.
- **What needs no slot takes none.** A signal, or the timer, may come to a run
  between two attempts of an effect under a limit. It is then claimed as any
  run that is due, and loses the limit's name until its engine finds that its
  effect is still to run. Before the first attempt neither can move the run
  on, so it has no `Wake`, and a signal that came is marked as seen: the
  effect is followed by a look at all that wait.
- **Two steps under one limit give the slot back between them.** Holding it
  would save a claim and let a run of two steps keep one of a higher priority
  out for both. The run keeps its place, so of its own priority none that came
  after goes between.
- **`Slots` and `Spacing` come with the claim.** The store keeps of a limit its
  name and when a slot was last given. An engine asks with what its program
  declares, so a change of a number is a deploy and no migration. While two
  programs differ, each is right by its own count: the lower one waits for
  the higher one's runs, and the higher may go past the lower's count. Within
  one engine two limits of a name must be equal, which `Start` checks.
- **A name no program knows is no limit.** A run may wait for a slot of a
  limit that the program has dropped. An engine that runs the saga and does
  not have the limit takes the run with no slot, and has it go on as its
  definition says now.
- **The engine that frees a slot asks at once, the others at their `Poll`.**
  Nothing is published between engines, so a slot freed on one node is found
  by another within a `Poll`. That matters only if the one that freed it has
  no place or no run for it. `Spacing` is different: the store knows when the
  next slot may be given, so `Claim` says how long that is (`Claimed.Again`),
  and the engine asks then.

### A limit holds through a deploy

In a rolling deploy the old program knows of no limit, or runs a step that
has come under one as it always did, with no slot. A new version of the saga
keeps it from the runs the new program has touched, and that is not enough:
the old program would begin a run, or take one of its own, and be at the
effect beside whoever holds the slot.

So the first claim with a saga under a limit, at a version the store has not
met, takes the saga from lower versions. It raises the version of every run
that has not ended, and of every one begun from then on: in `postgres` and
`sqlite` by a trigger on the table, since the program that begins them is one
that was written before. A run an old program is at work on is told apart by
its lease. If its state is under a limit now and it holds no slot, it is
counted as holding one; one that holds a slot, of the limit its step was under
before, keeps that, since the old program's effect is under that one. Its
program learns at its next save that the run is a newer one's, as it does after
a newer program's signal, and lets it go before another effect. Sagas that are
under no limit are left to both, as before.

This holds for a program on v0.6, whose store knew of no limits: to its claim
a run that waits for a slot is not due, and its versions are raised as those
of any other. Its save leaves a run's limit and its place as they were, so the
SQL stores keep beside them how often the run had been saved when they were
written: after a save by such a program neither counts, and the place is when
the run became due. It rests on the version being raised with the limit. Two
programs that give a saga one version and differ in its limits are two that
claim to be the same.

A later version that changes no limit has no need of this, and would take all
the saga's runs from every node not yet deployed, and leave them to no one if
it were rolled back. So the store keeps the last version that claimed, and
which states were under which limits there, and takes nothing for the version
one above it with the same. Over a gap it takes the saga, as the versions
between may have had other limits, on programs that have not claimed yet.

The saga stays taken: a store cannot tell a rollback from a deploy whose new
nodes are away for a minute, and if it gave the saga back then, the limit
would not hold when they return. So after a rollback the old program begins
runs that no engine claims. It says so in its log, and the way back is a
version that is higher still, or a statement someone runs knowing that the
newer programs are gone.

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
begun, signalled and resumed through any node. Two of the saga's steps are
under one limit, and each claim is checked against the runs as they were
before it: none was passed over for one behind it. `scripts/bugs.sh` puts
each bug of its list back and checks that a test, or the fuzzer, finds it.
There is no model of the claim and save protocol: one comes if a bug put
back escapes the fuzzer.

Not built: stores in etcd and in a leader's checkpoint, a wrapper for
participants, steps side by side, and retention of finished runs.
