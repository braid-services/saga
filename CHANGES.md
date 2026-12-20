# Changes

## v0.7.0 (unreleased)

Priorities of runs, and limits on how many are at a step at once, on all the
nodes that share a store. Of every module: `braid.services/saga/postgres` and
`braid.services/saga/sqlite` v0.7.0 require saga v0.7.0, whose `Store` and
`Record` are new.

```sh
go get braid.services/saga@v0.7.0
go get braid.services/saga/postgres@v0.7.0   # or
go get braid.services/saga/sqlite@v0.7.0
```

Programs on v0.6.0 and v0.7.0 can share a store while the new one is rolled
out, once its tables are migrated (below). Raise a saga's
[`Version`](README.md#two-versions-of-a-program) in the program that puts one
of its effects under a limit: the limit then holds beside programs on v0.6.0
too, which are given no more of that saga's runs. They are not given them
either when they are all that is left, so going back to v0.6.0 from there
takes a step more: see [postgres/README.md](postgres/README.md#going-back) or
[sqlite/README.md](sqlite/README.md#going-back). A program on v0.6.0 takes the
runs of other sagas in its own order, whatever their priorities.

Requires [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0).
Its wire is compatible with v0.6.0, but `Receive` and `ReceiveTimeout` now
report a process's exit before its queued mail: see its notes for what the
application's own processes may have to change. Engines need nothing.

### Breaking

- **The order of claims.** Of the runs that are due, an engine takes the one
  that became ready first, by its `Begin`, its timer, a signal or `Resume`,
  and no longer the one with the earliest `Wake`. A run that its engine
  stopped in the middle of, or whose effect failed, goes on before those begun
  after it, where it went behind all that were waiting. A run with a signal is
  no longer before all others. `Record.Since` is that time.
- **A `Store` of your own** changes: `Claim` takes a `ClaimSpec` and returns a
  `Claimed`, orders by `Priority` and `Since`, and gives the slots of limits;
  `Record` has `Priority`, `Since` and `Limit`, which `Create` and `Save`
  keep; `Renew` refuses a slot whose lease has ended. The
  [`Store`](saga.go) says it all, and `sagatest.Store` checks it.
  `Claim(ctx, owner, sagas, ttl, n)` is now
  `Claim(ctx, saga.ClaimSpec{Owner: owner, Sagas: sagas, Lease: ttl, N: n})`.
- **`Definition.Begin` takes options**, so a func value or an interface made
  of it has another type. Calls are as they were.
- **The tables of both stores** are at version 2. `Migrate` takes them there.
  An application that applies `Schema` with its own migrations applies, on
  tables made by v0.6.0 or before, what is under [Migrating by
  hand](#migrating-by-hand). In PostgreSQL it writes the whole table anew, and
  keeps every other statement from it meanwhile; engines try again what fails,
  and one whose leases end meanwhile runs its effects again. A program whose
  role does not own the tables needs grants on the two new ones before it runs
  v0.7.0: [postgres/README.md](postgres/README.md#the-tables) lists them.

### Added

- `Definition.Priority`, and `WithPriority` for one `Begin`: `Lowest`, `Low`,
  `Normal`, `High` or `Highest`. The order is strict: a lower run waits while
  any higher is ready.
- `Limit`, and the option `Under` of `Do`, `Step` and `Undo`: no more than
  `Limit.Slots` runs are in the effects under it at once, of all the sagas and
  engines that share the store, and slots are given at least `Limit.Spacing`
  apart. A run that waits for a slot takes no process, lease or place of
  `Concurrency`. [README](README.md#limits).
- A warning in the log when the runs an engine's program begins are a newer
  version's, since the saga came under a limit there.
- `Snapshot.Limit`, the limit a run waits for a slot of, or has one of; and
  `limit <name>` in the engine's inspect map.

### Migrating by hand

For the table `braid_sagas`, in one transaction. In PostgreSQL:

```sql
ALTER TABLE "braid_sagas"
	ADD COLUMN priority smallint NOT NULL DEFAULT 0,
	ADD COLUMN since    timestamptz,
	ADD COLUMN limited  text COLLATE "C" NOT NULL DEFAULT '',
	-- How often the run had been saved or resumed when since and limited were
	-- written: a program that knows of neither leaves them behind.
	ADD COLUMN noted    bigint NOT NULL DEFAULT 0;
ALTER TABLE "braid_sagas"
	-- The limit the run waits for a slot of, or holds one of while it has an
	-- owner; '' for none.
	ADD COLUMN under text COLLATE "C" GENERATED ALWAYS AS
		(CASE WHEN noted = revision - epoch - last_seq THEN limited ELSE '' END) STORED,
	-- The run's place: its since, or, as a program that writes none left it,
	-- when it became due.
	ADD COLUMN place timestamptz GENERATED ALWAYS AS
		(LEAST(CASE WHEN noted = revision - epoch - last_seq THEN since END, wake,
			CASE WHEN (inbox->-1->>'seq')::bigint > seen THEN updated_at END)) STORED,
	-- When a run that waits for a slot may have one.
	ADD COLUMN ready timestamptz GENERATED ALWAYS AS
		(COALESCE(GREATEST(lease_until, retry_at), '-infinity'::timestamptz)) STORED;
DROP INDEX "braid_sagas_due";
CREATE INDEX "braid_sagas_due" ON "braid_sagas" (saga, priority, place, id, due)
	WHERE status = 0 AND due IS NOT NULL;
CREATE INDEX "braid_sagas$signalled" ON "braid_sagas" (saga, priority DESC, place, id)
	WHERE status = 0 AND due = '-infinity';
CREATE INDEX "braid_sagas$slots" ON "braid_sagas" (under, saga, priority DESC, place, id, ready)
	WHERE status = 0 AND under <> '';
CREATE INDEX "braid_sagas$held" ON "braid_sagas" (under, lease_until) WHERE under <> '' AND owner <> '';
CREATE TABLE "braid_sagas$limits" (
	name  text COLLATE "C" PRIMARY KEY,
	given timestamptz
);
CREATE TABLE "braid_sagas$sagas" (
	saga    text COLLATE "C" PRIMARY KEY,
	version bigint NOT NULL,
	-- The last version that claimed, and the limits of its states: the same,
	-- at each from the least on.
	met     bigint NOT NULL,
	states  jsonb NOT NULL
);
GRANT SELECT (saga, version) ON "braid_sagas$sagas" TO PUBLIC;
CREATE OR REPLACE FUNCTION "braid_sagas$raise"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	-- Found by the table's schema, whatever the session's search_path.
	EXECUTE format('SELECT GREATEST($1, (SELECT version FROM %I.%I WHERE saga = $2))', TG_TABLE_SCHEMA, 'braid_sagas$sagas')
		INTO NEW.saga_version USING NEW.saga_version, NEW.saga;
	RETURN NEW;
END
$$;
CREATE TRIGGER "braid_sagas$raise" BEFORE INSERT ON "braid_sagas"
	FOR EACH ROW EXECUTE FUNCTION "braid_sagas$raise"();
UPDATE "braid_sagas_schema" SET version = 2;
```

In SQLite:

```sql
ALTER TABLE "braid_sagas" ADD COLUMN priority INTEGER NOT NULL DEFAULT 0;
ALTER TABLE "braid_sagas" ADD COLUMN since INTEGER;
ALTER TABLE "braid_sagas" ADD COLUMN limited TEXT NOT NULL DEFAULT '';
ALTER TABLE "braid_sagas" ADD COLUMN noted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE "braid_sagas" ADD COLUMN under TEXT GENERATED ALWAYS AS
	(CASE WHEN noted = revision - epoch - last_seq THEN limited ELSE '' END) VIRTUAL;
ALTER TABLE "braid_sagas" ADD COLUMN place INTEGER GENERATED ALWAYS AS
	(nullif(min(ifnull(CASE WHEN noted = revision - epoch - last_seq THEN since END, 9223372036854775807), ifnull(wake, 9223372036854775807),
		CASE WHEN json_extract(inbox, '$[#-1].seq') > seen THEN updated_at ELSE 9223372036854775807 END), 9223372036854775807)) VIRTUAL;
ALTER TABLE "braid_sagas" ADD COLUMN ready INTEGER GENERATED ALWAYS AS
	(max(ifnull(lease_until, 0), ifnull(retry_at, 0))) VIRTUAL;
DROP INDEX "braid_sagas_due";
CREATE INDEX "braid_sagas_due" ON "braid_sagas" (saga, priority, place, id, due)
	WHERE status = 0 AND due IS NOT NULL;
CREATE INDEX "braid_sagas$signalled" ON "braid_sagas" (saga, priority DESC, place, id)
	WHERE status = 0 AND due = 0;
CREATE INDEX "braid_sagas$slots" ON "braid_sagas" (under, saga, priority DESC, place, id, ready)
	WHERE status = 0 AND under <> '';
CREATE INDEX "braid_sagas$held" ON "braid_sagas" (under, lease_until) WHERE under <> '' AND owner <> '';
CREATE TABLE "braid_sagas$limits" (name TEXT PRIMARY KEY NOT NULL, given INTEGER) STRICT;
CREATE TABLE "braid_sagas$sagas" (
	saga    TEXT PRIMARY KEY NOT NULL,
	version INTEGER NOT NULL,
	-- The last version that claimed, and the limits of its states, as JSON:
	-- the same, at each from the least on.
	met     INTEGER NOT NULL,
	states  TEXT NOT NULL
) STRICT;
CREATE TRIGGER "braid_sagas$raise" AFTER INSERT ON "braid_sagas"
	WHEN NEW.saga_version < (SELECT version FROM "braid_sagas$sagas" WHERE saga = NEW.saga)
BEGIN
	UPDATE "braid_sagas" SET saga_version = (SELECT version FROM "braid_sagas$sagas" WHERE saga = NEW.saga) WHERE rowid = NEW.rowid;
END;
UPDATE "braid_sagas_schema" SET version = 2;
```

## sqlite/v0.6.0 (2026-12-19)

The first release of [`braid.services/saga/sqlite`](sqlite/README.md), a
store in SQLite, a module of its own: for sagas on one machine, in a file
that may be the application's own. It requires saga v0.6.0, which is
unchanged, as is `braid.services/saga/postgres` v0.6.0. Its version is
theirs, as the minor version of every module here is proc's.

```sh
go get braid.services/saga/sqlite@v0.6.0
```

### Added

- `sqlite.NewStore` takes a `*sql.DB` the application opens, with a driver
  of its choice: the tests run on modernc.org/sqlite and mattn/go-sqlite3.
  `Migrate` makes the tables, or `Schema` is their SQL. [Its
  README](sqlite/README.md#locks) says what the application sets on its
  connections, and what to keep from.

## v0.6.0 (2026-12-16)

The saga API, metadata keys, PostgreSQL schema and advisory lock are
unchanged. `braid.services/saga/postgres` v0.6.0 requires saga v0.6.0
and can resume runs saved by v0.5.0.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/saga@v0.6.0
go get braid.services/saga/postgres@v0.6.0
```

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new: a cluster moves to it all
at once. saga's API and metadata keys are v0.4.0's, and so are `postgres`'s
schema and advisory lock: braid.services/saga/postgres v0.5.0, which
requires saga v0.5.0, takes up the runs v0.4.0 kept.

```sh
go get braid.services/saga@v0.5.0
go get braid.services/saga/postgres@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0. proc v0.5.0 changed the wire: a node
  of proc v0.5 and one of an earlier release refuse each other's links. Stop
  the cluster and start it again on v0.5, or start v0.5 nodes as a cluster
  of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.

## v0.4.0 (2026-12-10)

For braid.services/proc v0.4.1, whose wire is v0.4.0's: a cluster moves
to it all at once. saga's API and metadata keys are v0.1.0's, and so are
`postgres`'s schema and advisory lock: braid.services/saga/postgres
v0.4.0, which requires saga v0.4.0, takes up the runs v0.1.0 kept. From
this release, the minor version of both modules is proc's, and there is
no v0.2 or v0.3.

```sh
go get braid.services/saga@v0.4.0
go get braid.services/saga/postgres@v0.4.0
```

### Breaking

- Requires braid.services/proc v0.4.1. proc v0.4.0 changed the wire: a
  node of proc v0.4 and one of an earlier release refuse each other's
  links. Stop the cluster and start it again on v0.4, or start v0.4
  nodes as a cluster of their own and move the work to it, as [proc's
  notes](https://github.com/braid-services/proc/blob/v0.4.0/CHANGES.md#v040-2026-12-10)
  say.

## v0.1.0 (2026-12-09)

The first release of `braid.services/saga`: sagas for braid.services/proc.
Durable workflows across services: each run is kept in a store, taken up
by another node when its node is lost, and the steps done are undone when
a later one fails. `braid.services/saga/postgres` keeps the runs in
PostgreSQL.

It is pre-1.0: a minor release may break the API, and its notes say how to
move. It requires proc v0.3.0.

```sh
go get braid.services/saga@v0.1.0
go get braid.services/saga/postgres@v0.1.0
```

### Moving from floatdrop/grpcproc v0.17.0

The package is `github.com/floatdrop/grpcproc/saga` at v0.17.0, ported, and
`github.com/floatdrop/grpcproc/saga/postgres` with it. To move:

- Import `braid.services/saga` for `github.com/floatdrop/grpcproc/saga`,
  `braid.services/saga/sagatest` for its `sagatest`, and
  `braid.services/saga/postgres` for its `postgres`. `Start` takes a
  `*proc.Node`, and `Run.Process` returns a `*proc.Process`.
- Declare the machine with saga, not `github.com/floatdrop/fsm`. `Define`
  takes the rules themselves, not a machine:

  ```go
  // grpcproc
  var reserved = fsm.Signal("reserved")
  var paid = fsm.Define[*paymentsv1.Paid]("paid")
  orders := saga.Define[*ordersv1.Order]("order", fsm.MustNew("order",
      fsm.Initial(Reserving),
      fsm.From(Reserving).On(reserved).To(Charging),
  ))

  // braid
  var reserved = saga.NewEvent[saga.Unit]("reserved")
  var paid = saga.NewEvent[*paymentsv1.Paid]("paid")
  orders := saga.Define[*ordersv1.Order]("order",
      saga.Initial(Reserving),
      saga.From(Reserving).On(reserved).To(Charging),
  )
  ```

  `Initial`, `From`, `On`, `To` and `Stay` are as fsm's. Guards,
  transition actions, hooks and groups of states are gone: an effect fires
  the event it chooses, and `Accept` writes a signal's payload. A state
  with no transition out but internal ones still ends a run.
- `Run.Fire(ctx, ev, arg)` is `Run.Fire(ev)`: with no actions, nothing
  takes the argument. `Otherwise` and `After` take an event of any payload
  type.
- `Start` refuses what `fsm.New` refused: no `Initial` state, or two, or
  one given twice; an `Initial` state with no transition out; a state no
  transition reaches; and two transitions from one state on one event.
  It also refuses one event name with two payload types, an event with no
  name, and an event that `Accept`, `After` or `Otherwise` names but no
  transition takes. `Signal` and `Notify` refuse an event whose payload
  type is not the one `Accept` took.
- Two events of one name are one event: `NewEvent` makes no declaration
  of its own, as fsm's `Define` did. `Sequence`'s events are its own, so a
  `Sequence` takes no `Accept`, `After` or `Otherwise` of an event named
  `done` or `failed`, and a step that fires one fails for good.
- `KeyOf` takes the `context.Context` of the message, from proc's
  `Msg.Context` or a handler's ctx, where grpcproc's took a message's
  metadata. The metadata keys are `braid-saga-key` and
  `braid-saga-fence`, not `grpcproc-saga-key` and `grpcproc-saga-fence`:
  move a participant that reads them by name with its sagas.
- There is no `Query` and no `Control`, as proc has no `WithQuery`, so
  there is no proto and no `Config.InspectData`. An engine's inspect map,
  which the Inspector's `GetProcess` serves, gives each saga it runs with
  its version (`saga <name>`), how many runs it works on (`working`), and
  each of them with its process (`run <name>/<id>`). `Get`, `Wait`,
  `Resume` and `Store.List` are the Go API for runs. An engine answers any
  call with an error.
- `postgres`'s advisory lock is named for `braid.services/saga/postgres`.
  A table that grpcproc's store made is read as it is, but a program on
  grpcproc's store and one on this one migrate under different locks: move
  them at once.

### Fixed

What the port fixed of grpcproc's saga.

- A `Backoff` whose `hi` is past 2^62 ns, `math.MaxInt64` say, as no cap,
  doubled its wait past what a `Duration` holds, after some 34 failures
  from a `lo` of a second: the wait went negative, and the effect was
  tried again at once on every pass. Now it stops doubling at `hi`.
  `TestBackoffDoublesUpToHi`.
- An engine told that a run it let go is due within the tick asked the
  store at once, as well as at that time, and asked again whenever a run's
  work ended. With a store whose clock ran ahead of the engine's, a run
  due by the store's clock only was claimed and let go over and over, with
  no pause, until the engine's clock caught up. Now the engine asks at the
  tick, at the soonest wake by its own clock, when nudged, and when a run's
  work ends while it is full. `TestAnEngineClaimsWhenARunIsDue`.
- `KeyOf`'s doc said ok is false for a message no effect sent, but proc
  passes a message's metadata on to what its handler sends: a
  participant's own participants see the key too. The doc says so, and
  that the key names a visit, so a participant keeps what it did by the
  key and what it was asked. `TestTheKeyGoesOnWithAParticipantsSends`.
- `Run.Key` joined the saga's name, the run's id and the state with `/`
  as they were, so two visits could share a key: run `a/b` in state `c`
  and run `a` in a state that prints as `b/c`, say, and a participant
  answered one with what it had done for the other. Now each part's `%`
  and `/` are escaped as `%25` and `%2F`; a key of parts with neither is
  as it was. `TestAKeyTellsVisitsApart`.
- A second `Fire` from one effect returned `ErrFired`, which is not
  `Permanent`, so an effect that returned it was tried again, and fired
  twice again, for ever. Now `Fire` returns it as a `Permanent` error.
  `TestFire`.
- A state that printed as text PostgreSQL does not keep, with a NUL or not
  UTF-8, failed every save of a run that entered it, while the engine kept
  its lease: the run was held, neither moved on nor `Stuck`, for ever. Now
  `Start` refuses such a state, saga name or event name, and `Begin` such
  an id, so the memory store and PostgreSQL keep the same runs.
  `TestStartRefuses`.
- `Begin` wrote a run of a definition its engine was not started with, one
  `Start` might have refused, which no engine claimed. Now `Begin`,
  `Signal`, `Notify`, `Resume`, `Get` and `Wait` refuse an engine not
  started with the definition, with `ErrNotStarted`.
  `TestAnEngineRunsOnlyItsSagas`.
- An effect that returned `Permanent(nil)`, or an error whose `Error`
  panics, a nil pointer of an error type say, crashed its run's process,
  once a lease, for ever: the run was neither moved on nor `Stuck`. Now
  `Permanent(nil)` is nil, and an `Error` that panics is a panic of the
  effect, tried again like one. `TestErrorsThatAreNot`.
