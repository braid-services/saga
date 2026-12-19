package integration

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"sync/atomic"
	"testing"
)

// faulty is a connector to another driver's database that calls its hooks
// around each statement.
type faulty struct {
	driver sqldriver.Driver
	dsn    string
	hooks  atomic.Pointer[hooks]
}

type hooks struct {
	// before a statement is run: an error is the statement's, which is not.
	before func(query string) error
	// after it was: if ctx has ended by then, the statement is reported as
	// cut short, though it was made, as modernc.org/sqlite may.
	after func(query string)
}

// openFaulty opens the file at path as d does, through a faulty.
func openFaulty(t *testing.T, d driver, path string) (*sql.DB, *faulty) {
	t.Helper()
	f := &faulty{driver: d.open(t, path).Driver(), dsn: d.dsn(path)}
	f.hooks.Store(&hooks{})
	db := sql.OpenDB(f)
	t.Cleanup(func() { _ = db.Close() })
	return db, f
}

func (f *faulty) Driver() sqldriver.Driver { return f.driver }

func (f *faulty) Connect(context.Context) (sqldriver.Conn, error) {
	c, err := f.driver.Open(f.dsn)
	return &faultyConn{c, f}, err
}

type faultyConn struct {
	sqldriver.Conn
	f *faulty
}

// around runs a statement between the hooks.
func (c *faultyConn) around(ctx context.Context, query string, statement func() error) error {
	h := c.f.hooks.Load()
	if h.before != nil {
		if err := h.before(query); err != nil {
			return err
		}
	}
	err := statement()
	if err == nil && h.after != nil {
		h.after(query)
		err = ctx.Err()
	}
	return err
}

func (c *faultyConn) ExecContext(ctx context.Context, query string, args []sqldriver.NamedValue) (res sqldriver.Result, err error) {
	err = c.around(ctx, query, func() (err error) {
		res, err = c.Conn.(sqldriver.ExecerContext).ExecContext(ctx, query, args)
		return err
	})
	return res, err
}

func (c *faultyConn) QueryContext(ctx context.Context, query string, args []sqldriver.NamedValue) (rows sqldriver.Rows, err error) {
	err = c.around(ctx, query, func() (err error) {
		rows, err = c.Conn.(sqldriver.QueryerContext).QueryContext(ctx, query, args)
		return err
	})
	if err != nil && rows != nil {
		_ = rows.Close()
	}
	return rows, err
}
