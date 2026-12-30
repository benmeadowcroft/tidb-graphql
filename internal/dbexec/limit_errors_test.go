package dbexec

import (
	"errors"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
)

// An error from resetting the session doesn't say why a statement failed.
func TestLimitErrorIsTheStatements(t *testing.T) {
	limit, other := &mysql.MySQLError{Number: 3024}, &mysql.MySQLError{Number: 1064}
	lost := errors.New("connection lost")
	for _, tt := range []struct {
		statement, reset error
		want             bool
	}{
		{limit, nil, true},
		{limit, lost, true},
		{limit, other, true},
		{fmt.Errorf("wrapped: %w", limit), other, true},
		{lost, limit, false},
		{other, limit, false},
		{nil, nil, false},
	} {
		err := withCleanupError(tt.statement, tt.reset)
		found, ok := AsLimitError(err)
		assert.Equal(t, tt.want, ok, "%v", err)
		if ok {
			assert.Equal(t, err, found.Err)
		}
		assert.Equal(t, errors.Join(tt.statement, tt.reset) == nil, err == nil)
		if tt.statement != nil && tt.reset != nil {
			assert.EqualError(t, err, tt.statement.Error()+"\n"+tt.reset.Error())
		}
	}
}
