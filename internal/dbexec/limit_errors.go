package dbexec

import (
	"errors"

	"github.com/go-sql-driver/mysql"
)

// LimitError is a statement that TiDB stopped because of one of its own limits. Clients may see the code and message,
// but not the number.
type LimitError struct {
	Number  uint16
	Code    string
	Message string
	Err     error // for the log
}

// AsLimitError finds the LimitError for an error from the database. TiDB sometimes reports a limit as its general error
// 1105. That isn't recognised, because it can mean anything.
func AsLimitError(err error) (LimitError, bool) {
	var reply *mysql.MySQLError
	if !errors.As(err, &reply) {
		return LimitError{}, false
	}

	switch reply.Number {
	case 3024, // max_execution_time
		8175, // memory for one query
		8253, // stopped by a runaway query rule
		8254: // refused, because it is like one that was stopped
		return LimitError{reply.Number, "DATABASE_LIMIT_EXCEEDED", "the database stopped this because it reached a limit", err}, true
	case 1205, // innodb_lock_wait_timeout
		8176, // memory for the whole server
		8252: // resource group quota
		return LimitError{reply.Number, "DATABASE_BUSY", "the database is too busy, so try again later", err}, true
	}
	return LimitError{}, false
}

// statementError is an error from a statement, after which its session couldn't be reset either. It only unwraps to the
// statement's error, so that the reset's isn't taken for why the statement failed.
type statementError struct{ statement, cleanup error }

func (e *statementError) Error() string { return errors.Join(e.statement, e.cleanup).Error() }
func (e *statementError) Unwrap() error { return e.statement }

func withCleanupError(statement, cleanup error) error {
	if statement == nil {
		return cleanup
	}
	if cleanup == nil {
		return statement
	}
	return &statementError{statement, cleanup}
}
