package dbexec

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
)

// DefaultMaxStatements is how many statements a request can run if nothing else is configured.
const DefaultMaxStatements = 1_000

// StatementLimitError is why a request's context ended, if it needed more statements than it can run.
type StatementLimitError struct{ Limit int }

func (e StatementLimitError) Error() string {
	return fmt.Sprintf("the request needs more SQL statements than the limit of %d (server.graphql_max_sql_statements)", e.Limit)
}

type statementCounterKey struct{}

type statementCounter struct {
	limit int64
	ran   atomic.Int64
	stop  context.CancelCauseFunc
}

// WithStatementLimit limits how many statements a request can run. When it asks for one more, that one doesn't run, and
// ctx ends with a StatementLimitError as its cause. A limit of 0 is no limit.
//
// Only the executors that CountQueries and CountTx return count, so each statement must go through one of them, once.
func WithStatementLimit(ctx context.Context, limit int) (context.Context, context.CancelFunc) {
	if limit <= 0 {
		return context.WithCancel(ctx)
	}
	ctx, stop := context.WithCancelCause(ctx)
	counter := &statementCounter{limit: int64(limit), stop: stop}
	return context.WithValue(ctx, statementCounterKey{}, counter), func() { stop(nil) }
}

// take counts a statement, and returns an error if it can't run.
func (c *statementCounter) take() error {
	if c.ran.Add(1) <= c.limit {
		return nil
	}
	err := StatementLimitError{int(c.limit)}
	c.stop(err)
	return err
}

// Queryer runs queries.
type Queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (Rows, error)
}

type countedQueryer struct {
	Queryer
	counter *statementCounter
}

// CountQueries returns queryer, counting its statements if the request has a limit.
func CountQueries(ctx context.Context, queryer Queryer) Queryer {
	if counter, ok := ctx.Value(statementCounterKey{}).(*statementCounter); ok {
		return countedQueryer{queryer, counter}
	}
	return queryer
}

func (q countedQueryer) QueryContext(ctx context.Context, query string, args ...any) (Rows, error) {
	if err := q.counter.take(); err != nil {
		return nil, err
	}
	return q.Queryer.QueryContext(ctx, query, args...)
}

type countedTx struct {
	TxExecutor
	counter *statementCounter
}

// CountTx returns tx, counting its statements if the request has a limit. Commit and Rollback don't count.
func CountTx(ctx context.Context, tx TxExecutor) TxExecutor {
	if counter, ok := ctx.Value(statementCounterKey{}).(*statementCounter); ok {
		return countedTx{tx, counter}
	}
	return tx
}

func (t countedTx) QueryContext(ctx context.Context, query string, args ...any) (Rows, error) {
	if err := t.counter.take(); err != nil {
		return nil, err
	}
	return t.TxExecutor.QueryContext(ctx, query, args...)
}

func (t countedTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if err := t.counter.take(); err != nil {
		return nil, err
	}
	return t.TxExecutor.ExecContext(ctx, query, args...)
}
