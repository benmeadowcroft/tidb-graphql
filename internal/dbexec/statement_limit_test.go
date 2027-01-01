package dbexec

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runs counts what reaches the database. Everything fails, because that must not change what is counted.
type runs struct{ statements, ends atomic.Int32 }

var errRuns = errors.New("failed")

func (r *runs) QueryContext(context.Context, string, ...any) (Rows, error) {
	r.statements.Add(1)
	return nil, errRuns
}

func (r *runs) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	r.statements.Add(1)
	return nil, errRuns
}
func (r *runs) Commit() error   { r.ends.Add(1); return nil }
func (r *runs) Rollback() error { r.ends.Add(1); return nil }

func TestStatementLimit(t *testing.T) {
	db := &runs{}
	ctx, cancel := WithStatementLimit(t.Context(), 3)
	defer cancel()
	tx := CountTx(ctx, db)

	_, err := CountQueries(ctx, db).QueryContext(ctx, "")
	require.Equal(t, errRuns, err)
	_, err = tx.ExecContext(ctx, "")
	require.Equal(t, errRuns, err)
	_, err = tx.QueryContext(ctx, "")
	require.Equal(t, errRuns, err)
	require.NoError(t, ctx.Err(), "exactly at the limit")

	_, err = tx.ExecContext(ctx, "")
	require.Equal(t, StatementLimitError{3}, err)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Equal(t, StatementLimitError{3}, context.Cause(ctx))
	_, err = tx.QueryContext(ctx, "")
	require.Equal(t, StatementLimitError{3}, err)
	_, err = CountQueries(ctx, db).QueryContext(ctx, "")
	require.Equal(t, StatementLimitError{3}, err)
	assert.EqualValues(t, 3, db.statements.Load())

	require.NoError(t, tx.Rollback())
	require.NoError(t, tx.Commit())
	assert.EqualValues(t, 2, db.ends.Load(), "a transaction can always end")
}

func TestNoStatementLimit(t *testing.T) {
	db := &runs{}
	ctx, cancel := WithStatementLimit(t.Context(), 0)
	assert.Equal(t, Queryer(db), CountQueries(ctx, db))
	assert.Equal(t, TxExecutor(db), CountTx(ctx, db))
	cancel()
	assert.Equal(t, context.Canceled, context.Cause(ctx))
}

func TestStatementLimitKeepsTheFirstCause(t *testing.T) {
	parent, stop := context.WithCancelCause(t.Context())
	ctx, cancel := WithStatementLimit(parent, 1)
	defer cancel()
	stop(errRuns)
	for range 2 {
		_, _ = CountQueries(ctx, &runs{}).QueryContext(ctx, "")
	}
	assert.Equal(t, errRuns, context.Cause(ctx))
}

func TestStatementLimitIsForOneRequest(t *testing.T) {
	db := &runs{}
	var wait sync.WaitGroup
	for range 20 {
		wait.Go(func() {
			ctx, cancel := WithStatementLimit(t.Context(), 5)
			defer cancel()
			var statements sync.WaitGroup
			for range 50 {
				statements.Go(func() { _, _ = CountQueries(ctx, db).QueryContext(ctx, "") })
			}
			statements.Wait()
		})
	}
	wait.Wait()
	assert.EqualValues(t, 20*5, db.statements.Load())
}
