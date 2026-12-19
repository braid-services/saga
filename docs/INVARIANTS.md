# Invariants

What `saga` promises, a section each, as the code keeps it now. Each says
where the code keeps the promise, the invariants of
[proc](https://github.com/braid-services/proc/blob/main/docs/INVARIANTS.md)
it **Builds on**, and which tests fail when it does not: every test named
under **Guards** failed when the invariant was broken on purpose (the edit
is under **Broken on purpose**), and says so in the line above its func
(`// Guards I07.`). **FuzzEngines** names the promises its checker reports
broken, `"Name: how"`. `scripts/invariants.sh` fails CI when no test
guards an invariant, a guard names none, two sections share an ID, or a
section's **Guards** item differs from the tests marked for it.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The breaks were made on 2026-12-09, each put back by `scripts/bugs.sh`,
which runs `go test -race` over the package with it. A break marked for
the fuzzer is found by FuzzEngines too: `scripts/bugs.sh fuzz` replays the
corpus in `testdata` and the seeds, and then fuzzes from them, each bug
alone. Each of those was found by the seeds, in 3 to 4 s, build included.

- [I01](#i01-a-runs-state-is-written-only-under-its-epoch): A run's state is written only under its epoch
- [I02](#i02-the-attempts-of-a-run-do-not-overlap): The attempts of a run do not overlap
- [I03](#i03-each-visits-effect-runs-at-least-once-with-the-visits-key): Each visit's effect runs at least once, with the visit's key
- [I04](#i04-a-signal-is-taken-once-or-waits): A signal is taken once, or waits
- [I05](#i05-a-run-that-is-due-is-claimed): A run that is due is claimed
- [I06](#i06-a-timer-fires-at-most-once-a-visit): A timer fires at most once a visit
- [I07](#i07-a-run-a-newer-version-touched-is-left-to-it): A run a newer version touched is left to it
- [I08](#i08-a-sequence-undoes-what-it-did-up-to-its-pivot): A Sequence undoes what it did, up to its pivot
- [I09](#i09-start-takes-a-whole-machine-only): Start takes a whole machine only, and an engine its own sagas
- [I10](#i10-a-backoff-doubles-up-to-its-hi): A Backoff doubles up to its hi
- [I11](#i11-the-inspect-map-names-each-run-at-work): The inspect map names each run at work
- [I12](#i12-an-effect-fails-for-good-only-by-a-permanent-error-or-its-attempts): An effect fails for good only by a Permanent error, or its Attempts

## I01 A run's state is written only under its epoch

A `Save` lands only if the record's epoch is the run's: each claim raises
the epoch, so the save of an engine whose claim was taken over is refused
with `ErrLost`, however late it reaches the store.

- **Enforced by:** `Store.Save` compares the epoch it is given with the
  run's (`memory.Save`; `postgres`'s and `sqlite`'s `UPDATE ... WHERE
  epoch`), and `Claim` raises it; an engine saves under the epoch of its
  claim (`Engine.save`). `sagatest.Store` checks every store
- **Builds on:** nothing of proc
- **Guards:** FuzzEngines, TestMemoryStore
- **FuzzEngines:** Fenced
- **Broken on purpose:** `staleSave`, `Save` not comparing epochs:
  TestMemoryStore; FuzzEngines (Fenced, a save that a slow way to the
  store delivered after the run's lease ran out).

## I02 The attempts of a run do not overlap

An engine ends its work on a run, and cancels the effect's ctx with
`ErrLost`, a quarter of a lease before the lease it holds ends unrenewed,
counted by its own clock from before its claim or its last renewal. So
while the engines' clocks and the store's agree to within that quarter, no
other engine claims the run while an effect of it runs. An engine whose
node stops ends its work the same way, saves nothing of an effect cut
short, and lets the run go only once its renewer has ended, so that a
renewal answered late does not take the lease back.

- **Enforced by:** `Engine.work`'s renewer: it renews every quarter of a
  lease, and cancels the work at `last`; `Definition.run` and
  `Engine.save` save nothing once the work's ctx has ended; `Engine.work`
  waits for the renewer before `letGo`
- **Builds on:** nothing of proc
- **Guards:** FuzzEngines, TestALostLease, TestARenewThatHangs,
  TestTheLeaseIsGivenUpAQuarterBeforeItEnds,
  TestAnEffectCutShortSavesNothing, TestASaveCutShortByAStop,
  TestTheLeaseIsLetGoAfterTheLastRenewal
- **FuzzEngines:** OneAtATime
- **Broken on purpose:** `keptPastLease`, the work not cancelled at
  `last`: FuzzEngines and the three tests of the lease. `letGoBeforeRenewal`,
  the run let go before the renewer has ended:
  TestTheLeaseIsLetGoAfterTheLastRenewal.

## I03 Each visit's effect runs at least once, with the visit's key

A run that enters a state with an effect runs it before a signal or the
timer moves it on, and again after each failure until it works or fails
for good. Every attempt of one visit has the same `Run.Key`, which its ctx
carries, with the fence, to every send and call made with it, and no two
visits share a key. What a failed attempt wrote to `Run.Data` is not kept.
A visit is saved before its effect runs, and begins with no backoff: its
effect runs at once, whatever the visit before was waiting for.

- **Enforced by:** `Definition.work` runs a pending effect before it
  looks at signals or the timer (`entered`), and saves before it runs it
  (`unsaved`); `Definition.enter` clears the visit's `RetryAt`; `keyOf`
  is the saga, the id, the state and the visit, each part's `%` and `/`
  escaped (`keyPart`); `Definition.run` puts the key and the fence in
  the effect's ctx with `proc.WithMetadata`, and keeps `Run.Data` only
  when the effect returns nil; each pass decodes the data from the record
- **Builds on:** proc's I42 (a message's context carries its metadata)
- **Guards:** FuzzEngines, TestAKeyTellsVisitsApart,
  TestANewerSignalDuringWork, TestAnEffectThatFailsIsRunAgain,
  TestASignalLeavesABackoff, TestATimersStateIsSavedFirst,
  TestDataThatDoesNotEncode, TestTheEffectRunsFirst
- **FuzzEngines:** AtLeastOnce, Keys, Rollback
- **Broken on purpose:** `keyPerAttempt`, the key counting attempts:
  TestAnEffectThatFailsIsRunAgain; FuzzEngines (Keys). `failedSaved`, a
  failed attempt's data saved: TestAnEffectThatFailsIsRunAgain,
  TestDataThatDoesNotEncode; FuzzEngines (Rollback). `signalBeforeEffect`,
  a signal taken before the visit's effect ran: TestANewerSignalDuringWork,
  TestTheEffectRunsFirst; FuzzEngines (AtLeastOnce). `keyUnescaped`, the
  id put in the key as it is: TestAKeyTellsVisitsApart.

## I04 A signal is taken once, or waits

A signal that `Signal` or `Notify` put in a run's inbox is taken once, in
the order it came, when the run is in a state that takes it; until then
it waits, and holds back none behind it. One the saga cannot deliver, whose
payload does not decode, or whose `Accept` function panics, is dropped and
logged.

- **Enforced by:** `takeSignal` takes the first signal the state takes,
  and consumes only that one; a `Save` removes the consumed by `Seq`
- **Builds on:** nothing of proc
- **Guards:** FuzzEngines, TestASignalDoesNotCutABackoffShort, TestSignals
- **FuzzEngines:** SignalsOnce
- **Broken on purpose:** `earlyDropped`, a signal the state does not take
  dropped: TestASignalDoesNotCutABackoffShort, TestSignals; FuzzEngines
  (SignalsOnce).

## I05 A run that is due is claimed

A run is due when it is `Active`, its lease is free, and its `Wake` has
come or it holds a signal past its `Seen`. An engine asks the store for
due runs at each tick, at the wake of a run it let go, by its own clock,
when nudged by `Begin`, `Signal`, `Notify` or `Resume` through it, and as
soon as a run's work ends while it is full; never sooner. So once nothing
is due, every run is `Done`, `Stuck`, or waits for a signal or its timer.

- **Enforced by:** `Store.Claim` (`memory.Claim`, `unseen`; `postgres`'s
  and `sqlite`'s claim queries); `Engine.loop`; `Engine.release` nudges for
  a signal that came while it worked, and tells the loop of a wake within
  the tick
- **Builds on:** proc's I21 (a monitor fires once, when it is due)
- **Guards:** FuzzEngines, TestAClusterSharingAStore,
  TestASignalAsTheRunIsLetGo, TestASignalDoesNotCutABackoffShort,
  TestAnEngineClaimsWhenARunIsDue, TestAResumedRunIsClaimedAtOnce,
  TestDataThatDoesNotEncode, TestInternalTransitions, TestMemoryStore,
  TestSignals, TestTimers, TestVersions
- **FuzzEngines:** Settled
- **Broken on purpose:** `letGoUnseen`, a run with an unseen signal not
  due: TestAClusterSharingAStore, TestASignalAsTheRunIsLetGo,
  TestASignalDoesNotCutABackoffShort, TestDataThatDoesNotEncode,
  TestInternalTransitions, TestMemoryStore, TestSignals, TestTimers,
  TestVersions; FuzzEngines (Settled). `wakeClaimsAtOnce`, a wake claimed
  at once as well as at its time; `fullWaitsForTick`, a full engine
  waiting for its tick when a run's work ends; `zeroWakeAsked`, a run let
  go with no wake asked for at once: each failed
  TestAnEngineClaimsWhenARunIsDue.

## I06 A timer fires at most once a visit

A state's timer is set as the run enters it, and fires once: into the
state its event leads to, as a new visit; or, if the machine takes the
event by an internal transition, or not at all, the run stays in the
visit with no timer.

- **Enforced by:** `Definition.enter` sets `Deadline`; `Definition.timeout`
  clears it unless the event leaves the state
- **Builds on:** nothing of proc
- **Guards:** TestInternalTransitions
- **Broken on purpose:** `timerTwice`, a timer taken by an internal
  transition entering the state again: TestInternalTransitions.

## I07 A run a newer version touched is left to it

An engine claims only runs whose `SagaVersion` is at most its saga's
`Version`, and lets go at once a run a newer program signalled while it
worked on it.

- **Enforced by:** `Store.Claim`'s version filter; `Definition.work`
  checks `SagaVersion` on each pass
- **Builds on:** nothing of proc
- **Guards:** TestANewerSignalDuringWork, TestMemoryStore
- **Broken on purpose:** `olderClaims`, `Claim` taking a run one version
  newer: TestMemoryStore. `olderWorks`, the engine working on a run a
  newer version signalled: TestANewerSignalDuringWork.

## I08 A Sequence undoes what it did, up to its pivot

A step that fails for good, up to the pivot, has the steps done so far
undone, last first, itself included, since it may have happened; the run
then ends in `StageFailed`, with why in its `Cause`. Its events are its
own: no event `NewEvent` makes is one of them.

- **Enforced by:** `Sequence`'s rules (`back`), `Otherwise(stepFailed)` on
  each step up to the pivot; `ownEvent`
- **Builds on:** nothing of proc
- **Guards:** TestASequencesEventsAreItsOwn, TestSequence
- **Broken on purpose:** `undoSkipsFailed`, the failed step not undone:
  TestASequencesEventsAreItsOwn, TestSequence. `forgedDone`, the
  Sequence's done an event `NewEvent` makes:
  TestASequencesEventsAreItsOwn.

## I09 Start takes a whole machine only, and an engine its own sagas

`Start` refuses a definition whose machine has no `Initial` state, or two;
whose `Initial` state has no way out; with a state no transition reaches;
with two transitions from one state on one event, or one event of two
payload types; with an effect or a timer for a state the machine lacks or
that ends a run, or two for one state; with an `After`, `Otherwise` or
`Accept` of an event no transition takes; and with a name, a state as
printed, or an event's name that is not UTF-8 with no NUL, which no store
need keep. `Begin` refuses such an id. So every record an engine writes is
one each store keeps. A definition's `Begin`, `Signal`, `Notify`,
`Resume`, `Get` and `Wait` refuse an engine not started with it, so no run
is written that no engine claims.

- **Enforced by:** `newMachine`, `Define`, `Definition.known`,
  `Definition.taken`, `isText`, `Definition.started`
- **Builds on:** nothing of proc
- **Guards:** TestStartRefuses, TestAnEngineRunsOnlyItsSagas
- **Broken on purpose:** `unreachableTaken`, a state no transition
  reaches taken: TestStartRefuses. `stateNotText`, a state that prints
  with invalid UTF-8 taken, and `eventNotText`, an event named with a NUL
  taken: TestStartRefuses. `notStartedBegins`, `Begin`
  on an engine not started with the saga: TestAnEngineRunsOnlyItsSagas.

## I10 A Backoff doubles up to its hi

An effect that failed n times waits `lo` doubled n-1 times, but never
more than `hi`, whatever `hi` is.

- **Enforced by:** `step.wait`
- **Builds on:** nothing of proc
- **Guards:** TestBackoffDoublesUpToHi
- **Broken on purpose:** `backoffOverflow`, a doubling past what a
  `Duration` holds: TestBackoffDoublesUpToHi.

## I11 The inspect map names each run at work

An engine's inspect map has `saga <name>` with the version of each saga
it runs, `working` with how many runs it works on, and `run <name>/<id>`
with the process of each, from its claim until its process's `Down`.

- **Enforced by:** `Engine.inspect`, `Engine.claim`, `Engine.loop`
- **Builds on:** proc's I21 (a monitor fires once, when it is due), I41
  (the map Inspect returns is the caller's)
- **Guards:** TestTheEngineShowsItsSagas
- **Broken on purpose:** `inspectNoRuns`, no `run` entries:
  TestTheEngineShowsItsSagas.

## I12 An effect fails for good only by a Permanent error, or its Attempts

An effect that returns an error is tried again after its backoff, until
it works, it returns a `Permanent` error, or it has failed `Attempts`
times; then its `Otherwise` fires, or the run is `Stuck`. A second `Fire`
from one effect returns `ErrFired` as a `Permanent` error, since trying
again would fire twice again. `Permanent(nil)` is nil, and an error whose
`Error` panics is a panic of the effect, tried again like any error.

- **Enforced by:** `Definition.run`, which reads the error's message
  inside `safely`; `Run.Fire`; `Permanent`
- **Builds on:** nothing of proc
- **Guards:** TestErrorsThatAreNot, TestFire
- **Broken on purpose:** `firedRetried`, `ErrFired` not `Permanent`:
  TestFire. `permanentNil`, `Permanent(nil)` an error, and `errorUnsafe`,
  the message read outside `safely`: TestErrorsThatAreNot.
