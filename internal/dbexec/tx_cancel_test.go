package dbexec

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// txDriver is a database that keeps each connection's role and transaction. Like the MySQL driver, its connections can
// be reset and validated, which changes what database/sql does when a transaction is cancelled.
type txDriver struct {
	conns      []*txConn
	onBegin    func(context.Context) error
	onRollback func() error
}

func (d *txDriver) Connect(context.Context) (driver.Conn, error) {
	conn := &txConn{driver: d}
	d.conns = append(d.conns, conn)
	return conn, nil
}
func (d *txDriver) Driver() driver.Driver            { return d }
func (d *txDriver) Open(string) (driver.Conn, error) { return d.Connect(context.Background()) }

type txConn struct {
	driver     *txDriver
	role       bool
	open       bool // a transaction
	closed     bool
	statements []string
}

func (c *txConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not implemented") }
func (c *txConn) Close() error                        { c.closed = true; return nil }
func (c *txConn) ResetSession(context.Context) error  { return nil }
func (c *txConn) IsValid() bool                       { return true }
func (c *txConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *txConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if c.driver.onBegin != nil {
		if err := c.driver.onBegin(ctx); err != nil {
			return nil, err
		}
	}
	c.open = true
	return c, nil
}

func (c *txConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	switch query {
	case "SET ROLE `app_reader`":
		c.role = true
	case "SET ROLE DEFAULT":
		c.role = false
	}
	c.statements = append(c.statements, query)
	return driver.RowsAffected(0), nil
}

func (c *txConn) Commit() error {
	c.open = false
	c.statements = append(c.statements, "COMMIT")
	return nil
}

func (c *txConn) Rollback() error {
	if c.driver.onRollback != nil {
		if err := c.driver.onRollback(); err != nil {
			return err
		}
	}
	c.open = false
	c.statements = append(c.statements, "ROLLBACK")
	return nil
}

// forEachExecutor runs a test with roles and without, on a pool of one connection.
func forEachExecutor(t *testing.T, test func(t *testing.T, d *txDriver, db *sql.DB, executor QueryExecutor, roles bool)) {
	for name, roles := range map[string]bool{"standard": false, "roles": true} {
		t.Run(name, func(t *testing.T) {
			d := &txDriver{}
			db := sql.OpenDB(d)
			defer func() { _ = db.Close() }()
			db.SetMaxOpenConns(1)
			var executor QueryExecutor = NewStandardExecutor(db)
			if roles {
				executor = testRoleExecutor(db)
			}
			test(t, d, db, executor, roles)
		})
	}
}

// When a request is cancelled, Rollback must still wait for the database, or the response could be sent first.
func TestCancelledTxWaitsForRollback(t *testing.T) {
	forEachExecutor(t, func(t *testing.T, d *txDriver, db *sql.DB, executor QueryExecutor, roles bool) {
		started, release := make(chan struct{}), make(chan struct{})
		d.onRollback = func() error { close(started); <-release; return nil }
		ctx, cancel := context.WithCancel(context.Background())
		tx, err := executor.BeginTx(ctx)
		require.NoError(t, err)
		cancel()
		select {
		case <-started:
			t.Error("rolled back in the background")
		case <-time.After(20 * time.Millisecond):
		}

		done := make(chan error, 1)
		go func() { done <- tx.Rollback() }()
		<-started
		select {
		case <-done:
			close(release)
			t.Fatal("didn't wait")
		case <-time.After(20 * time.Millisecond):
		}
		close(release)
		require.NoError(t, <-done)

		_, err = db.ExecContext(context.Background(), "NEXT")
		require.NoError(t, err)
		require.Len(t, d.conns, 1, "the connection is used again")
		conn := d.conns[0]
		assert.False(t, conn.role)
		assert.False(t, conn.open)
		want := []string{"ROLLBACK", "NEXT"}
		if roles {
			want = []string{"SET ROLE `app_reader`", "USE `shop`", "ROLLBACK", "SET ROLE DEFAULT", "NEXT"}
		}
		assert.Equal(t, want, conn.statements)
	})
}

// A cancelled request can still commit. The handler decides, and gets the commit's own outcome.
func TestCancelledTxCommits(t *testing.T) {
	forEachExecutor(t, func(t *testing.T, d *txDriver, _ *sql.DB, executor QueryExecutor, _ bool) {
		ctx, cancel := context.WithCancel(context.Background())
		tx, err := executor.BeginTx(ctx)
		require.NoError(t, err)
		cancel()
		require.NoError(t, tx.Commit())
		assert.Contains(t, d.conns[0].statements, "COMMIT")
		assert.False(t, d.conns[0].role)
	})
}

// If a rollback fails on a connection that still works, nobody else may use it, even if the role was reset.
func TestCancelledTxFailedRollback(t *testing.T) {
	d := &txDriver{onRollback: func() error { return errors.New("refused") }}
	db := sql.OpenDB(d)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithCancel(context.Background())
	tx, err := testRoleExecutor(db).BeginTx(ctx)
	require.NoError(t, err)
	cancel()
	assert.EqualError(t, tx.Rollback(), "refused")

	_, err = db.ExecContext(context.Background(), "NEXT")
	require.NoError(t, err)
	require.Len(t, d.conns, 2)
	assert.True(t, d.conns[0].closed)
	assert.Equal(t, []string{"NEXT"}, d.conns[1].statements)
}

// If a request is cancelled while its transaction starts, the connection is only used again once the transaction is gone.
// BeginTx can return before that.
func TestCancelledWhileStartingTx(t *testing.T) {
	for name, onBegin := range map[string]func(ctx context.Context, cancel func()) error{
		"before it starts": func(ctx context.Context, cancel func()) error { cancel(); <-ctx.Done(); return ctx.Err() },
		"after it starts":  func(_ context.Context, cancel func()) error { cancel(); return nil },
	} {
		t.Run(name, func(t *testing.T) {
			forEachExecutor(t, func(t *testing.T, d *txDriver, db *sql.DB, executor QueryExecutor, roles bool) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				d.onBegin = func(txCtx context.Context) error { return onBegin(txCtx, cancel) }
				_, err := executor.BeginTx(ctx)
				require.ErrorIs(t, err, context.Canceled)

				// There is only one connection, so this waits until the first has been released.
				_, err = db.ExecContext(context.Background(), "NEXT")
				require.NoError(t, err)
				last := d.conns[len(d.conns)-1]
				assert.Contains(t, last.statements, "NEXT")
				assert.False(t, last.role)
				assert.False(t, last.open)
				if roles {
					assert.Len(t, d.conns, 2, "a transaction could be open, so the connection isn't used again")
				}
			})
		})
	}
}
