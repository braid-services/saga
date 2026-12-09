# Plan: braid.services/saga

The saga package of floatdrop/grpcproc, ported to braid.services/proc. A
saga is work that spans services and outlasts a process. A run is an fsm
state and a protobuf message, kept as one record in a `Store`. Engines on
every node that share the store claim the runs that are due. A run that
cannot finish undoes what it did.

The source is grpcproc's `saga` at v0.17.0: 1811 lines, 2151 of tests
(39 tests), `sagatest` (334 lines) and 109 lines of proto,
`grpcproc.saga.v1`. Beside it is the nested module `saga/postgres`: 498
lines, whose 653 lines of tests are the module `saga/postgres/integration`.
grpcproc is frozen: no fixes land there.

The port keeps the design that grpcproc's DESIGN.md argues:
- nothing is replayed;
- an effect runs at least once, with a key and a fence;
- the lease and the epoch are in the store;
- signals wait on the record, and a timer is a field of it;
- versions keep runs safe in a rolling deploy;
- a run at work is a process.

It changes what proc changed under it, and fixes what reading it finds.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

Drafted 2026-12-09. Q1 was settled the same day, as D10, and Q6 as D11.
Phase 0 is done: CI runs on the three empty modules, and
`GOPROXY=direct go list -m` resolves `braid.services/saga` and
`braid.services/saga/postgres` from outside the repository. Phase 1 is
done: the port, read claim by claim against grpcproc's docs, with Q2 and
Q5 settled as D12 and D13. Phase 2 is done but for the night of fuzzing
and the mutation passes in CI: `FuzzEngines`, `scripts/bugs.sh` with
twenty-six bugs, each caught, `docs/INVARIANTS.md` with twelve
invariants, and the nightly and mutation workflows; gremlins leaves no
survivor, and go-mutesting none but those `testdata/mutation` explains.
Q4 is settled as D14. Phase 3 is done, Q3 settled as D15, with the
site's page on a branch until the tag. Phase 4: `RELEASING.md` and the
notes are written.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/saga`, package `saga` at its root. The repository is github.com/braid-services/saga, MIT, and braid.services serves the import path | The site's `src/modules.ts` lists the module, as a prerelease until v0.1.0, and `src/content/strands.ts` no longer does |
| D2 | The design carries over. `Define`, `Do` with `Backoff`, `Attempts` and `Otherwise`, `Permanent`, `Accept`, `AcceptSignal`, `After`, `Version`, `Begin`, `Signal`, `Notify`, `Get`, `Wait`, `Resume` and `Sequence` stay. So do the `Store` interface, `Memory` and `sagatest.Store`. The engine is a process named `saga`, and it spawns a process for each run it claims, labelled `saga:<name>` and linked to it | grpcproc's README and its DESIGN section are Phase 1's checklist. Its 39 tests carry over as Phase 1's first, except the 4 of queries and controls (D5) |
| D3 | saga has no wire of its own. grpcproc's `grpcproc.saga.v1` held only the Inspector's queries and controls, which D5 drops. What travels is the metadata keys `braid-saga-key` and `braid-saga-fence`, and `postgres`'s advisory lock, named for `braid.services/saga/postgres`. The engine takes protobuf's well-known types: `Empty` to claim at once, `Timestamp` to claim at a time | No proto and no buf. A wire comes with a query path (D5) |
| D4 | Dependencies: the standard library, braid.services/proc and protobuf (D10); for the tests, proc's `proctest` | What saga needs of proc is changed there, not worked around here |
| D5 | No `Query` and no `Control`: proc has no `WithQuery`, as for groups (its D5). The engine's inspect map gives each saga it runs with its version, how many runs it works on, and each of them by id with its process (D13). `Get`, `List`, `Wait` and `Resume` are the Go API. `Config.InspectData` goes | A console sees the runs at work on each node, and no run's data. A console page of runs waits for a query path in proc or inspect, which is the console's to ask for |
| D6 | Adapted to proc v0.3.0's ctx-first API: <br>• the effect's ctx carries the key and the fence through `proc.WithMetadata`, so every `Send` and `Call` made with it carries them <br>• `KeyOf(ctx)` reads them with `proc.MetadataFrom` in a participant's handler, where grpcproc's read a `Msg`'s metadata <br>• `Run.Process()` stays: the run's `*proc.Process[proto.Message]` is a `Caller` in v0.3.0 <br>• errors keep their names (`ErrNoRun`, `ErrEnded`, `ErrInboxFull`, `ErrLost`, `ErrFired`) | No proc change for these |
| D7 | The PostgreSQL store is the nested module `braid.services/saga/postgres` in the same repository, tagged `postgres/vX.Y.Z`. Its tests are the nested module `postgres/integration`, with the drivers and the embedded PostgreSQL that `postgres` does not require. The site's Worker answers for every path under a module, so the nested path resolves | saga itself depends on no database. `RELEASING.md` tags both, `postgres` pinned to the saga it was tested with |
| D8 | Verified on its own, as groups is: <br>• a test per behaviour, and `sagatest.Store` run against `Memory` and PostgreSQL <br>• a fuzz target over a `proctest` cluster with a store that fails, hangs and cuts engines off, run under `synctest`. Once the cluster settles it checks that every run ended or waits where its machine says, that no save under an older epoch landed, that each visit's effect ran at least once with one key, that no signal was lost or taken twice, and that each timer fired at most once <br>• `docs/INVARIANTS.md` with **Guards**, and the proc invariants it relies on under **Builds on** <br>• coverage at 100%, mutation testing in two passes, and bugs put back (`scripts/bugs.sh`) | No `spec/` unless Q4 says otherwise |
| D9 | The first tags are v0.1.0 and `postgres/v0.1.0`, requiring proc v0.3.0 | Never tag a version not meant to exist, as the proxy keeps it |
| D10 | saga has its own machine. What grpcproc's saga took from `github.com/floatdrop/fsm` is folded into the package, so a saga is declared with saga's API alone, and its API stays consistent with the rest of braid. That is states, typed events (`NewEvent`, `Unit`), `Initial`, `From(...).On(...).To(...)`, `Stay`, and fsm's checks of a machine: one Initial state, with a way out, every state reached from it, one transition from a state on an event. Events are told apart by name, and `Sequence`'s are its own, which `NewEvent` cannot make, as fsm told its declarations apart. fsm's hooks and drawing are not folded in: `Do` is a state's effect | `Define` takes the machine's rules, not an `*fsm.Machine`, and `CHANGES.md` says how to move |
| D11 | No guards and no transition actions (Q6): a transition is a lookup of a state and an event. An effect fires the event it chooses, and `Accept` writes a signal's payload. So `Run.Fire(ev)` takes no ctx and no argument. An event's type parameter is the payload a signal of it carries, `Unit` for none (`NewEvent[P](name)`). Taking a signal or a timer fails only by a panic in `Accept`'s function | grpcproc's `TestASignalWhoseActionFails`, `TestAFailingSignalHoldsThoseBehindIt` and `TestPanicsAndErrorsOutsideAnEffect` go, and the guard in `TestInternalTransitions`: what they checked has no cause left. The panicking apply of the third is `TestASignalWhoseApplyPanics` |
| D12 | The lease and the epoch stay on the run's record (Q2). Every change to a run stays one statement on its row in PostgreSQL. `Renew` takes the run's saga, id and epoch, so a later move of the lease to a part of its own stays inside the stores | Keyed actors take their fencing from proc or a module of their own, not from saga's `Store` |
| D13 | A run's process registers no name (Q5): it keeps the label `saga:<name>`, and its engine's inspect map has an entry `run <name>/<id>` for each run at work, with its process. The run's process has no inspect map: it does not call `Receive` while it works, and proc answers an inspect from there | The Inspector finds a live run from its node's engine |
| D14 | No model of the protocol in v0.1.0 (Q4): `FuzzEngines`, with a way to the store that fails, hangs or delivers late, and the bugs put back come first. A model follows if a bug put back escapes them, as groups' rule has it | No `spec/` and no TLC job |
| D15 | No helper for participants in v0.1.0 (Q3): it would need a store of the participant's own, and what it keeps by is the key and what was asked, which only the participant knows. The README shows the pattern, with `KeyOf` | The README's "An effect runs at least once" is the participant's guide |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

None is open: Q1 to Q6 are D10, D12, D15, D14, D13 and D11.

Not in v0.1.0, as in grpcproc: stores in etcd and in a leader's
checkpoint, steps that run side by side, and retention of finished runs.

## Phase 0: bootstrap

1. The public GitHub repository `braid-services/saga`.
2. `go.mod`: `module braid.services/saga`, `go 1.27.1`; `doc.go`, the
   package clause and its doc. `postgres/go.mod` and
   `postgres/integration/go.mod`, empty.
3. `LICENSE` (MIT), groups' `.golangci.yml`, a README that points here.
4. `CLAUDE.md`: groups' working rules, with D2's design and D8.
5. CI: gofmt, vet, lint and tests of all three modules.
6. braid.services serves `braid.services/saga` (D1).

Done when CI runs on the empty modules, and
`GOPROXY=direct go list -m braid.services/saga@main` resolves from a
module outside the repository.

## Phase 1: the port

- The machine (D10, D11): its API, then grpcproc's uses of fsm moved onto
  it.
- The package, adapted (D6): definitions, the engine, runs, signals,
  timers, versions, `Sequence`, `Memory`, `sagatest.Store`, and the inspect
  map.
- `postgres`: the store, its schema and `Migrate`; `integration` runs
  `sagatest.Store` and the recovery tests against it.
- grpcproc's 33 tests that D5 and D11 keep, on `proctest` and `synctest`.
- The code read against grpcproc's README and DESIGN, claim by claim. Each
  finding is fixed, with a test, and listed in `CHANGES.md`.
- Q2 and Q5 settled.

Done when every behaviour of the original that D2 keeps has a test,
coverage is 100% in CI, and a three-node `proctest` cluster sharing a
store:
- takes a run begun on one node to `Done` on another after the first
  stops;
- runs a run whose engine was cut off on another node, and refuses the
  cut-off engine's save;
- delivers a signal sent before the run reaches the state that takes it;
- fires a timer set by an engine that has since stopped;
- leaves a newer version's runs to the newer program.

## Phase 2: verification

D8's fuzz target in CI's corpus, and nightly. `scripts/bugs.sh` puts each
bug back in turn, and a test or the fuzzer must find it:
- `staleSave`: the store takes a save under an older epoch;
- `keptPastLease`: the effect's ctx outlives the lease once renewals fail;
- `letGoUnseen`: a run let go with a signal unseen is not due;
- `earlyDropped`: a signal that comes before its state is dropped;
- `timerTwice`: a timer taken by an internal transition enters the state
  again, and fires again;
- `keyPerAttempt`: `Run.Key` changes between attempts of one visit;
- `olderClaims`: an engine claims a run a newer version has touched;
- `failedSaved`: what a failing effect wrote to `Run.Data` is saved;
- `undoSkipsFailed`: `Sequence` does not undo the step that failed.

And one for each fix of Phase 1 and each promise the fuzzer checks:
`signalBeforeEffect`, `olderWorks`, `wakeClaimsAtOnce`,
`fullWaitsForTick`, `forgedDone`, `unreachableTaken`, `backoffOverflow`
and `inspectNoRuns`.

`docs/INVARIANTS.md` and `scripts/invariants.sh`; mutation testing weekly.
Q4 settled (D14).

Done when the fuzzer runs a night clean, every bug is caught, and
neither mutation pass leaves a survivor unexplained.

## Phase 3: documentation

- The README: runs and effects, at least once, failures, signals, timers,
  `Sequence`, engines and leases, versions, stores, PostgreSQL.
  `Sequence` comes first.
- The package doc, and `postgres`'s README.
- `docs/DESIGN.md`, from grpcproc's section, with D5 and D6.
- The site's page for the module, `src/docs/sagas.md`.
- Q3 settled.

Done when each claim of the READMEs, the package doc and `docs/DESIGN.md`
has been checked against the code.

## Phase 4: release v0.1.0

`RELEASING.md`, as groups', with the nightly fuzz and the bugs put back
among the slow checks, and the order of the two tags. `CHANGES.md` for
v0.1.0: how to move from grpcproc's `saga`. v0.1.0 and `postgres/v0.1.0`
are tagged when no question is left open, every check passes on the commit
tagged, and what cites this file stands without it, since it is deleted at
the tag.
