package dbexec

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"

	"github.com/go-sql-driver/mysql"
)

// CleanupError means that a transaction ended, but its session couldn't be reset for the next user of the connection.
// The connection has been discarded.
//
// It doesn't unwrap, because an error from the reset says nothing about whether the transaction was saved.
type CleanupError struct {
	Tx    error // from ending the transaction, or nil if that worked
	Reset error
}

func (e *CleanupError) Error() string {
	return errors.Join(e.Tx, e.Reset).Error()
}

// SplitCleanupError separates an error from Commit or Rollback into the transaction's own and the session reset's.
func SplitCleanupError(err error) (tx, reset error) {
	var cleanup *CleanupError
	if errors.As(err, &cleanup) {
		return cleanup.Tx, cleanup.Reset
	}
	return err, nil
}

// NothingSaved reports whether an error from Commit proves that the transaction wasn't saved. If it is false, nobody
// knows. Use SplitCleanupError first.
//
//   - A MySQLError is the database's reply. TiDB closes the connection, and doesn't reply, when it can't tell.
//   - Drivers may return ErrBadConn only if the database can't have done the work.
//   - ErrTxDone and context errors are only returned if the commit was never sent.
func NothingSaved(err error) bool {
	var reply *mysql.MySQLError
	return errors.As(err, &reply) ||
		errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, sql.ErrTxDone) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}
