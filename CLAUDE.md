# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/saga`, package `saga`, runs sagas on braid.services/proc:
work that spans services and outlasts a process. A run is a state of the
saga's machine and a protobuf message, kept as one record in a `Store`.
Engines on every node that share the store claim the runs that are due.
`braid.services/saga/postgres` is the PostgreSQL store, and
`braid.services/saga/sqlite` the SQLite one, each a nested module;
`postgres/integration` and `sqlite/integration` are their tests, modules of
their own.

It is ported from floatdrop/grpcproc v0.17.0's saga package; grpcproc is
frozen: nothing is fixed there. [docs/DESIGN.md](docs/DESIGN.md) says why
each part is as it is, and [RELEASING.md](RELEASING.md) how a release is
made.

## Working rules

- **Nothing is replayed.** The code that runs after a crash is the effect of
  the state the record is in, so an effect is ordinary Go. Never make
  progress depend on running earlier code again.
- **An effect runs at least once.** Never promise exactly once. Every
  attempt of one visit to a state has the same `Run.Key`, and every send
  and call made with the effect's ctx carries the key and the fence.
- **The store is the only shared state.** Ownership is a lease in the
  store, a timer is a field of the record, and nothing is published, so no
  engine keeps state another engine needs. Only the owner writes a run's
  state, under its epoch, and a store refuses an older epoch. Signals and
  resumes are written beside the state, by anyone.
- **saga's API is saga's own.** A saga is declared with this package
  alone: the machine, its states and its events are saga's, not an outside
  module's (DESIGN.md, "The machine is saga's own").
- **Every promise is checked from outside.** What the package promises
  shows in the records a store holds and in what effects and participants
  see, so each promise has a test, and the fuzzer's checker checks it on
  every run. A store's promises are `sagatest.Store`, which every store
  passes. One that rests on proc names the proc invariant it builds on.
  There is no model: a model comes if a bug put back escapes the fuzzer
  (DESIGN.md, "Checked from outside").
- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner wire.** A minor
  release may break either; the release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.
- **Dependencies are the standard library, braid.services/proc and
  protobuf**; for the tests, proc's `proctest`. `postgres` and `sqlite` add
  `database/sql` and no driver; their `integration` modules hold the drivers
  and the embedded PostgreSQL. What saga needs of proc is changed there, in
  github.com/braid-services/proc, not worked around here.
- **Names that travel say `braid`, names seen from Go say `saga`:** the
  metadata keys `braid-saga-key` and `braid-saga-fence`; error prefixes
  `saga: `. saga has no proto (DESIGN.md, "No wire of its own").

## Commands

Each of the five modules is built and tested in its own directory: `.`,
`postgres`, `postgres/integration`, `sqlite` and `sqlite/integration`.

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
```

The gate, as CI runs it, in each module. Run it before committing:

```sh
scripts/invariants.sh && for d in . postgres postgres/integration sqlite sqlite/integration; do
  (cd $d && test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
    && go test -race -count=1 ./...) || break
done
```

CI also checks, and so does a change that touches them before it is
committed: coverage at 100%, of `saga` by the root module's tests and of
`postgres` and `sqlite` by their `integration`'s, which prints nothing when
no statement is left unrun; and that each bug of `scripts/bugs.sh`, put
back, fails a test:

```sh
go test -count=1 -coverpkg=braid.services/saga -coverprofile=cover.out ./... >/dev/null \
  && awk 'NR > 1 && $2 > 0 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' cover.out
scripts/bugs.sh
```

The nightly runs the suite many times over, `FuzzEngines` for 45 minutes,
and `scripts/bugs.sh fuzz` for each bug the fuzzer is to find; the weekly
mutation passes report each survivor not marked equivalent
(`testdata/mutation/equivalent.txt`, or `//nomutant:` on its line).

To work on saga with proc, a `go.work` (ignored by git) in this directory
with `use . ./postgres ./postgres/integration ./sqlite ./sqlite/integration
../proc` builds against the checkout beside it.

## Tooling caveats

- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`.
