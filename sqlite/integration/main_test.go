package integration

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	_ "modernc.org/sqlite"

	"braid.services/saga"
	"braid.services/saga/sqlite"
)

// driver is a way to open a database: each test has files of its own, since
// two SQLite libraries in one process may not open the same one.
type driver struct {
	name string // as it registers with database/sql
	// params are the DSN's: one that says nothing of busy_timeout gets the
	// driver's own, none for modernc.org/sqlite, five seconds for mattn's.
	params string
}

// modernc is what the tests run on that are not about the driver.
var modernc = driver{"sqlite", "?_pragma=journal_mode(WAL)"}

// drivers are modernc.org/sqlite and mattn/go-sqlite3, with a write-ahead log
// and without, and told to wait for a lock longer than any test does.
var drivers = []driver{
	modernc,
	{"sqlite", "?_pragma=journal_mode(DELETE)"},
	{"sqlite", "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(60000)"},
	{"sqlite3", "?_journal_mode=WAL"},
	{"sqlite3", "?_journal_mode=DELETE&_busy_timeout=60000"},
}

func (d driver) String() string { return d.name + d.params }

// dsn names the file at path, a URI.
func (d driver) dsn(path string) string {
	return "file:" + (&url.URL{Path: path}).EscapedPath() + d.params
}

// open opens the file at path, as a program of its own would.
func (d driver) open(t testing.TB, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open(d.name, d.dsn(path))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// each runs test on each driver, with the path of a file that is not there.
func each(t *testing.T, test func(t *testing.T, d driver, path string)) {
	for _, d := range drivers {
		t.Run(d.String(), func(t *testing.T) { test(t, d, file(t)) })
	}
}

func file(t testing.TB) string { return filepath.Join(t.TempDir(), "saga.db") }

// on returns the store in db's table sagas, made if it is not there.
func on(t testing.TB, db *sql.DB) *sqlite.Store {
	t.Helper()
	s, err := sqlite.NewStore(db, "sagas")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s
}

// The test binary is also the program TestPrograms runs several of.
func TestMain(m *testing.M) {
	if path := os.Getenv("SAGA_SQLITE_PROGRAM"); path != "" {
		if err := program(context.Background(), path); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

// must fails t unless err is nil.
func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// begin creates run id of saga "a", due now.
func begin(t testing.TB, s saga.Store, id string) {
	t.Helper()
	if _, created, err := s.Create(t.Context(), saga.Record{Saga: "a", ID: id, Wake: due}); err != nil || !created {
		t.Fatal(created, err)
	}
}
