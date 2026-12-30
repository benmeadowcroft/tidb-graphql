// Package dbexec provides database query execution abstractions.
// It supports both direct execution and role-based execution using TiDB's SET ROLE.
package dbexec

import (
	"context"
	"database/sql"
	"errors"
)

// Rows abstracts sql.Rows to allow wrapped cleanup behavior.
type Rows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close() error
}

// TxExecutor abstracts SQL execution within a transaction.
type TxExecutor interface {
	QueryContext(ctx context.Context, query string, args ...any) (Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	Commit() error
	Rollback() error
}

// QueryExecutor abstracts SQL execution so callers can swap in role-aware behavior.
type QueryExecutor interface {
	QueryContext(ctx context.Context, query string, args ...any) (Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	// BeginTx starts a transaction. The caller must end it with one call to Commit or Rollback, even if ctx is
	// cancelled.
	BeginTx(ctx context.Context) (TxExecutor, error)
}

// StandardExecutor executes queries directly against a database handle.
type StandardExecutor struct {
	db *sql.DB
}

// NewStandardExecutor creates an executor that runs queries directly against the database.
func NewStandardExecutor(db *sql.DB) *StandardExecutor {
	return &StandardExecutor{db: db}
}

func (e *StandardExecutor) QueryContext(ctx context.Context, query string, args ...any) (Rows, error) {
	if e.db == nil {
		return nil, sql.ErrConnDone
	}
	return e.db.QueryContext(ctx, query, args...)
}

func (e *StandardExecutor) queryContextWithSnapshot(ctx context.Context, query string, args ...any) (Rows, error) {
	snapshot, ok := SnapshotReadFromContext(ctx)
	if !ok {
		return e.QueryContext(ctx, query, args...)
	}

	reserved, err := acquireConnWithSession(ctx, e.db, snapshotSessionOp(snapshot))
	if err != nil {
		return nil, err
	}

	rows, err := reserved.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, errors.Join(err, reserved.cleanup(ctx))
	}
	return &connAwareRows{
		Rows: rows,
		cleanup: func() error {
			return reserved.cleanup(ctx)
		},
	}, nil
}

func (e *StandardExecutor) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if e.db == nil {
		return nil, sql.ErrConnDone
	}
	return e.db.ExecContext(ctx, query, args...)
}

func (e *StandardExecutor) BeginTx(ctx context.Context) (TxExecutor, error) {
	if e.db == nil {
		return nil, sql.ErrConnDone
	}
	tx, err := beginTx(ctx, e.db.BeginTx)
	if err != nil {
		return nil, err
	}
	return &standardTx{tx: tx}, nil
}

// beginTx starts a transaction that isn't rolled back when ctx is cancelled. database/sql would do that in the
// background, where the caller can't wait for it or see whether it worked. Statements still stop when their own context
// is cancelled, and so does starting the transaction.
func beginTx(ctx context.Context, begin func(context.Context, *sql.TxOptions) (*sql.Tx, error)) (*sql.Tx, error) {
	txCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, cancel)
	tx, err := begin(txCtx, nil)
	if !stop() && err == nil {
		// Cancelled while starting, so database/sql is rolling it back. That could still be going on after this returns,
		// but nothing has run in the transaction.
		return nil, ctx.Err()
	}
	if err != nil {
		cancel()
		return nil, err
	}
	return tx, nil
}

type standardTx struct {
	tx *sql.Tx
}

func (t *standardTx) QueryContext(ctx context.Context, query string, args ...any) (Rows, error) {
	if t.tx == nil {
		return nil, sql.ErrConnDone
	}
	return t.tx.QueryContext(ctx, query, args...)
}

func (t *standardTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if t.tx == nil {
		return nil, sql.ErrConnDone
	}
	return t.tx.ExecContext(ctx, query, args...)
}

func (t *standardTx) Commit() error {
	if t.tx == nil {
		return sql.ErrConnDone
	}
	return t.tx.Commit()
}

func (t *standardTx) Rollback() error {
	if t.tx == nil {
		return sql.ErrConnDone
	}
	return t.tx.Rollback()
}
