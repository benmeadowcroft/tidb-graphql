package dbexec

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNothingSaved(t *testing.T) {
	refused := &mysql.MySQLError{Number: 9007, Message: "Write conflict"}
	for _, err := range []error{refused, driver.ErrBadConn, sql.ErrTxDone, context.Canceled, context.DeadlineExceeded} {
		assert.True(t, NothingSaved(err), err)
		assert.True(t, NothingSaved(fmt.Errorf("commit: %w", err)), err)
	}
	for _, err := range []error{mysql.ErrInvalidConn, errors.New("oops"), &CleanupError{Tx: mysql.ErrInvalidConn, Reset: refused}} {
		assert.False(t, NothingSaved(err), err)
	}
}

// How the transaction ended and whether the session was reset are separate. If either is in doubt, nobody else may use
// the connection.
func TestRoleTxErrors(t *testing.T) {
	txErr, resetErr := errors.New("connection lost"), &mysql.MySQLError{Number: 1105, Message: "reset refused"}
	refused := &mysql.MySQLError{Number: 9007, Message: "Write conflict"}
	for _, tt := range []struct {
		name            string
		commit          bool
		txErr, resetErr error
		discarded       bool
	}{
		{name: "commit works", commit: true},
		{name: "commit refused", commit: true, txErr: refused},
		{name: "commit works, reset fails", commit: true, resetErr: resetErr, discarded: true},
		{name: "both fail on commit", commit: true, txErr: txErr, resetErr: resetErr, discarded: true},
		{name: "rollback works"},
		{name: "rollback fails", txErr: txErr, discarded: true},
		{name: "rollback works, reset fails", resetErr: resetErr, discarded: true},
		{name: "both fail on rollback", txErr: txErr, resetErr: resetErr, discarded: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()
			mock.ExpectExec("SET ROLE `app_reader`").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectExec("USE `shop`").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectBegin()
			if tt.commit {
				mock.ExpectCommit().WillReturnError(tt.txErr)
			} else {
				mock.ExpectRollback().WillReturnError(tt.txErr)
			}
			mock.ExpectExec("SET ROLE DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0)).WillReturnError(tt.resetErr)

			tx, err := testRoleExecutor(db).BeginTx(context.Background())
			require.NoError(t, err)
			end := tx.Rollback
			if tt.commit {
				end = tx.Commit
			}
			gotTx, gotReset := SplitCleanupError(end())
			assert.Equal(t, tt.txErr, gotTx)
			if tt.resetErr == nil {
				assert.NoError(t, gotReset)
			} else {
				assert.ErrorIs(t, gotReset, tt.resetErr)
			}
			open := 1
			if tt.discarded {
				open = 0
			}
			assert.Equal(t, open, db.Stats().OpenConnections)
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func testRoleExecutor(db *sql.DB) *RoleExecutor {
	return NewRoleExecutor(RoleExecutorConfig{
		DB: db, DatabaseName: "shop", AllowedRoles: []string{"app_reader"},
		RoleFromCtx: func(context.Context) (string, bool) { return "app_reader", true },
	})
}
