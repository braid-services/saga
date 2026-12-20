# saga/sqlite

A [`saga.Store`](../README.md#stores) in SQLite: the runs of
[braid.services/saga](../README.md) kept in a table of a file, so that a run
outlasts the program that began it with nothing else to set up. It is for
sagas on one machine; nodes on several share a store in
[PostgreSQL](../postgres/README.md). A nested module, so that saga itself
depends on no database.

```sh
go get braid.services/saga/sqlite
```

```go
db, err := sql.Open("sqlite", "file:app.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
store, err := sqlite.NewStore(db, "braid_sagas")
err = store.Migrate(ctx) // or apply store.Schema() with your migrations
eng, err := saga.Start(node, saga.Config{Store: store}, orders)
```

It takes a `*sql.DB` the application opens, on a file the application may
keep its own tables in, and never opens one itself. The driver is the
application's choice: the tests run on modernc.org/sqlite, which the DSN
above is for, and on mattn/go-sqlite3. It needs SQLite 3.38 or later, for
`STRICT` tables, `RETURNING` and `->>`, and a database in UTF-8, SQLite's
default.

## The tables

`NewStore(db, "braid_sagas")` keeps the runs in `braid_sagas`, a row per run,
with the signals waiting on the row as a JSON array. Generated columns say
when a run is due, at once if it holds a signal its owner has not seen, and
its place among those that are, and partial indexes on them serve `Claim`: for
the runs that are due, for those with a signal to see, for those that wait for
a slot of a limit, and for those that hold one. The name is lower case
letters, digits and `_`.

Beside it, `braid_sagas$limits` keeps the name of each
[limit](../README.md#limits), and when a slot of it was last given; and
`braid_sagas$sagas`, the sagas that came under a limit, and at which version.
A trigger, `braid_sagas$raise`, gives a run that an older program begins that
version, so that the older program leaves it alone.

`Migrate` makes the table, or takes it on from where an earlier version of
this module left it: `braid_sagas_schema` keeps how many of its steps were
taken. It runs in one transaction, so programs that start at once take
turns, and it leaves tables that are current, or a later version's, as they
are. `Schema` returns the same SQL, for an application that applies it with
its own migrations; a release that changes the tables says in its notes what
to apply. The trigger has a semicolon in its body, before `END`: a tool that
cuts a file into statements must know of it.

## Going back

A saga that has come under a limit is left to programs of that version, or a
higher one ([Two versions of a
program](../README.md#two-versions-of-a-program)). To give the saga `order`
back to programs of version 1, on saga v0.6.0 too, stop those that run it,
and apply:

```sql
DELETE FROM "braid_sagas$sagas" WHERE saga = 'order';
UPDATE "braid_sagas" SET saga_version = 1, limited = '',
	wake = CASE WHEN under <> '' THEN unixepoch() * 1000000 ELSE wake END -- it waits for a slot no more
WHERE saga = 'order' AND saga_version > 1 AND status <> 1; -- 1 is Done
```

A run that is in a state version 1 lacks is then `Stuck`.

## Locks

SQLite has one writer at a time, for the whole file. Every change to a run is
a transaction that takes the write lock as it begins (`BEGIN IMMEDIATE`), so
it reads and writes the run as no one else can change it: engines that claim
at once never take one run twice, nor give the last slot of a limit twice, a
`Save` is fenced by the epoch, and a signal that comes while the owner works
is kept.

What the store promises:

- **A lock is waited for, never an answer.** A method that finds the
  database locked (`SQLITE_BUSY`, or a shared cache's `SQLITE_LOCKED`) asks
  again every millisecond until it gets its turn or its `ctx` ends. Then it
  returns the `ctx`'s error, having written nothing. Only a `ctx` that ends
  during the commit itself, which may be long when SQLite copies its WAL
  into the database, leaves the write to be made or not, as with any
  database. It is never `ErrLost`, so an engine tries the renewal again
  while its lease holds, as it does any that fails.
- **A lease is counted from the call.** An engine counts its lease from
  before it asks, so the store does too, and not from when it got the lock.
  `Claim` waits for half a lease at most, and then is an error, which the
  engine logs, to ask again a `Poll` later: a run claimed later than that
  would be given up as it was begun.
- **`busy_timeout` is not used.** The wait it sets does not end with a `ctx`
  in mattn/go-sqlite3, nor in older modernc.org/sqlite, so the store sets it
  to 0 on the connection it borrows, waits by itself, and puts it back
  before the connection returns to the pool. It works the same whatever the
  application set.
- **One connection for its writes.** The writes of one `Store` take turns
  among themselves before they ask for a connection, so 64 runs at work do
  not take 64 connections to wait on one lock.

What is the application's to set on its connections:

- **`journal_mode(WAL)`**, so that those who read and the one who writes do
  not wait for each other. Without it the store is as right, but a write
  waits, at its commit, for every read under way.
- **`busy_timeout`** for the application's own statements, which meet the
  store's writes. A transaction of the application's that reads before it
  writes should also begin `IMMEDIATE` (modernc.org/sqlite's
  `_txlock=immediate`): begun as a read, it fails with `SQLITE_BUSY` at
  once, whatever the timeout, if the store wrote meanwhile.
- **No `cache=shared`**, which SQLite advises against and a WAL makes
  needless. The store works with one, but modernc.org/sqlite before v1.61.0
  then waits for a lock inside the driver, with no regard to a `ctx`.
- **`synchronous`**, at `FULL`, if a run begun or a signal sent must outlast
  a power cut. At `NORMAL` with a WAL the last commits before one may be
  lost, though none is lost with the program alone. modernc.org/sqlite keeps
  SQLite's default, `FULL`; mattn/go-sqlite3 sets `NORMAL`, unless the DSN
  has `_synchronous=FULL`. On macOS `FULL` reaches the disk itself only with
  `fullfsync(1)`.

Two things to keep from:

- **Calling the engine inside a transaction that has written.** `Begin`,
  `Signal`, `Notify` and `Resume` wait for the write lock, which that
  transaction holds until it ends: neither ends before the call's `ctx` does,
  and the engine's own writes wait behind the call. Without a WAL that is so
  of an open read too, of a `*sql.Rows` not yet closed say. With
  `SetMaxOpenConns(1)` it is so of any transaction and any open `*sql.Rows`,
  and of `Get`.
- **Writing without a pause, or for long.** SQLite has no queue for the
  lock. An engine whose renewals do not get it for half a lease or so (a
  lease is 30s by default) gives its runs up, and their effects run again.

## Several programs on one file

Programs on one machine that open the same file share the runs, as engines
that share a store do. The file must be on a local disk: SQLite's WAL is
shared memory, and its locks are not to be trusted on a network file system.
One program must not open the file with two SQLite libraries, both drivers
above say: closing one's connection drops the other's locks.

## Clocks

Leases and due times are read on the clock of the program that asks, Go's
`time.Now`, and kept as microseconds since 1970. SQLite has no clock of its
own: its `now` is the same clock, to the millisecond. The programs of one
machine share that clock, so they agree on when a lease ends.

It is the wall clock, and an engine counts its own lease by the monotonic
one. The two part when the clock is set, and when the machine sleeps, since
Go's monotonic clock stops meanwhile. After a sleep longer than the lease,
the leases in the file have ended while the engine still counts on them: it
may claim a run it is at work on again, so for up to a quarter of a lease
the run's effect may run twice at once. Both have the same `Run.Key`, the
second a higher fence, and the first cannot save. A program that must not
do a thing twice checks the key, as everywhere in saga. If the effect is
under a limit, another run may have its slot for as long.

A clock set back by more than a limit's `Spacing` makes the last slot given
one of the future: it is no bar, and the next may come sooner than the
`Spacing` after it.

## What is kept

- Times to the microsecond; a `Record`'s zero time, which is never, as NULL.
- Versions, epochs and counts as SQLite's 64-bit signed `INTEGER`: a
  `Definition.Version` past `math.MaxInt64` is refused by `Create`, `Claim`,
  `Save` and `Signal`.
- An effect's `Error`, an `Otherwise`'s `Cause`, IDs and states whatever their
  bytes. The names of events, and of the sagas, limits and states `Claim` is
  asked for, pass through JSON and must be UTF-8, as `Start` has them be.
- A payload or data with no bytes as nil.

IDs and saga names are ordered by their bytes, as Go orders strings.

## Tests

```sh
cd integration && go test -race ./...
```

The tests are a module of their own, `integration/`, so that this one
requires no driver. They build the saga/sqlite and the saga next to them,
which their `go.mod` replaces; under a `go.work`, add `./sqlite/integration`
to it. They run [`sagatest.Store`](../sagatest/store.go) through both
drivers, with a WAL and without, and in memory; every method with a lock in
its way; every statement of every method failing, finding a lock, or having
its `ctx` end; several programs on one file; engines beside an application
that writes to the same file; and a saga whose program is stopped in the
middle of a step, and which a new program finishes.
mattn/go-sqlite3 needs cgo.
