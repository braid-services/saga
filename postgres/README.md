# saga/postgres

A [`saga.Store`](../README.md#stores) in PostgreSQL: the runs of
[braid.services/saga](../README.md) kept in a table, so that a run outlasts
the program that began it. A nested module, so that saga itself depends on
no database.

```sh
go get braid.services/saga/postgres
```

```go
db, err := sql.Open("pgx", dsn) // any driver for PostgreSQL
store, err := postgres.NewStore(db, "braid_sagas")
err = store.Migrate(ctx) // or apply store.Schema() with your migrations
eng, err := saga.Start(node, saga.Config{Store: store}, orders)
```

It takes a `*sql.DB` the application opens, with the driver, credentials and
pool it chooses. Its tests run on pgx and on lib/pq, on PostgreSQL 14; it
needs 12 or later, for a generated column.

## The tables

`NewStore(db, "braid_sagas")` keeps the runs in `braid_sagas`, a row per run,
with the signals waiting on the row as a JSON array. Generated columns say
when a run is due, at once if it holds a signal its owner has not seen, and
its place among those that are, and partial indexes on them serve `Claim`: for
the runs that are due, for those with a signal to see, for those that wait for
a slot of a limit, and for those that hold one. The name is lower case
letters, digits and `_`, quoted, in the `search_path`'s schema.

Beside it, `braid_sagas$limits` keeps the name of each
[limit](../README.md#limits), and when a slot of it was last given; and
`braid_sagas$sagas`, the sagas that came under a limit, and at which version.
A trigger, `braid_sagas$raise`, gives a run that an older program begins that
version, so that the older program leaves it alone.

`Migrate` makes the table, or takes it on from where an earlier version of
this module left it: `braid_sagas_schema` keeps how many of its steps were
taken. It runs in a transaction, under an advisory lock, so programs that
start at once take turns, and on tables that are current it only reads, so a
program that may not create tables can call it. It reads the tables' version
and no more then, so a role that does not own the tables needs `SELECT`,
`INSERT` and `UPDATE` on `braid_sagas`, `braid_sagas$limits` and
`braid_sagas$sagas`, and `SELECT` on `braid_sagas_schema`. Any role may read
`braid_sagas$sagas`, the names of sagas and their versions: the trigger does,
as whoever begins a run.

`Schema` returns the same SQL, for an application that applies it with its own
migrations; a release that changes the tables says in its notes what to apply.
The trigger's function has semicolons in its body, between `$$` and `$$`: a
tool that cuts a file into statements must know of those, or be told where one
ends.

To remove a store, drop its four tables, and the trigger's function, which
outlasts them: `DROP FUNCTION "braid_sagas$raise"()`.

Engines on several nodes, and programs that share the database, share the
runs.

## Going back

A saga that has come under a limit is left to programs of that version, or a
higher one ([Two versions of a
program](../README.md#two-versions-of-a-program)). To give the saga `order`
back to programs of version 1, on saga v0.6.0 too, stop those that run it,
and apply:

```sql
DELETE FROM "braid_sagas$sagas" WHERE saga = 'order';
UPDATE "braid_sagas" SET saga_version = 1, limited = '',
	wake = CASE WHEN under <> '' THEN now() ELSE wake END -- it waits for a slot no more
WHERE saga = 'order' AND saga_version > 1 AND status <> 1; -- 1 is Done
```

A run that is in a state version 1 lacks is then `Stuck`.

## How it keeps the promises

Every change that an engine or a caller makes to a run is one statement on
its row. A statement that changes a run waits for one that holds its row, and
works on what that one wrote; `Claim` skips such a run instead, and takes it
at its next poll.

- **Claim** picks the due runs with `FOR UPDATE SKIP LOCKED`, so engines
  that claim at once never take one run twice and never wait for each
  other, and raises each one's epoch in the same statement. If others hold
  the first in line, it looks at those after them, so each engine gets runs
  while there are enough.
- **Claims with limits** are a transaction, at `READ COMMITTED`: it locks the
  row of each limit its engine has, in the order of their names, then counts
  the leases on them, so claims that share a limit take turns, and no two of
  them give its last slot. An engine whose sagas are under no limit takes no
  such lock, and claims with the one statement. The server ends a claim whose
  program is silent for five seconds, or half a lease if that is less
  (`idle_in_transaction_session_timeout`, for that transaction alone), so one
  that has vanished does not hold up the others for longer.
- **A claim waits** for its turn, or for the table, no longer than half a
  lease, and then is an error, which the engine logs, to ask again a `Poll`
  later: a run claimed later than that would be given up as it was begun.
- **Renew** of a run that has a slot takes its turn with those claims, and
  reads the time then. So a renewal that had to wait until its lease had ended
  is `ErrLost`, and no claim gives the slot away while one is being written.
- **The first claim** with a limit, or with a saga under one at its version,
  locks the table against writes for as long as it takes to raise the saga's
  runs that have not ended. Writers queue behind one that waits for that lock,
  so it waits for a second and a half, or an eighth of a lease if that is
  less, and is an error then, to ask again a `Poll` later. No run of its
  engine is claimed while a transaction that wrote to the table stays open, or
  a `VACUUM` or `CREATE INDEX CONCURRENTLY` works on it. An autovacuum gives
  way to whoever has waited for `deadlock_timeout`, 1 s by default, so with a
  `Lease` of more than eight of those.
- **Save** is fenced by the epoch, and takes the signals it consumed out of
  the inbox as the row has it then: a signal that came while the owner
  worked is kept, and returned.
- **Signal** numbers a signal and counts the inbox on the row, so signals
  sent at once get distinct numbers and `MaxInbox` holds. A run with no
  room is neither locked nor written, so senders that retry on a full inbox
  do not keep its owner from claiming it. The refusal says why:
  `ErrNoRun`, `ErrEnded` or `ErrInboxFull`, for a run that ended or filled
  while the signal waited for its row too.
- **Create** of a run that is there returns it, though another `Create`
  made it a moment before.

IDs and saga names are ordered by their bytes, as Go orders strings and
`saga.Memory` does, whatever the database's collation. A payload or data
with no bytes reads back as nil through any driver.

An effect's `Error`, and an `Otherwise`'s `Cause`, are kept with NUL bytes
dropped and invalid UTF-8 replaced, since PostgreSQL text takes neither and
a save refused for them would be refused every time. Saga names, IDs, event
names and states are kept as they are, so they must be UTF-8 with no NUL:
a run whose state prints otherwise cannot be saved.

Leases and due times are read on the database's clock, which every engine
shares; the times an engine sets, a run's wake among them, are its own. A
timer of an engine whose clock is set apart from the database's fires that
much early or late. A lease is safe all the same: an engine counts its own
lease from before it asked for it, by its own clock. If the database's clock
is set back by more than a limit's `Spacing`, the next slot may come sooner
than that after the last.

Versions are kept as `bigint`: a `Definition.Version` past
`math.MaxInt64` is refused by `Create`, `Claim`, `Save` and `Signal`.

## Tests

```sh
cd integration && go test -race ./...
```

The tests are a module of their own, `integration/`, so that this one
requires no driver: an application that imports it gets no pgx, lib/pq or
embedded-postgres in its module graph. They build the saga/postgres and
the saga next to them, which their `go.mod` replaces; under a `go.work`,
add `./postgres/integration` to it. They start a PostgreSQL 14 with
[embedded-postgres](https://github.com/fergusstrange/embedded-postgres),
which downloads it on the first run. They run
[`sagatest.Store`](../sagatest/store.go) through two drivers, signals and
claims, creates and saves at once, migrations, and a saga whose program is
stopped in the middle of a step and which a new program, on a new node,
finishes.
