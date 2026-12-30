package config

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLimitStatement(t *testing.T) {
	for timeout, want := range map[time.Duration][2]string{
		10 * time.Second:        {"11000", "11"},
		1500 * time.Microsecond: {"1002", "2"}, // rounded up
		MaxGraphQLTimeout:       {"3601000", "3600"},
	} {
		execution, lockWait := want[0], want[1]
		assert.Equal(t, "SET max_execution_time = LEAST("+execution+
			", IF(@@SESSION.max_execution_time > 0, @@SESSION.max_execution_time, "+execution+
			"), IF(@@GLOBAL.max_execution_time > 0, @@GLOBAL.max_execution_time, "+execution+
			")), innodb_lock_wait_timeout = LEAST("+lockWait+", @@SESSION.innodb_lock_wait_timeout, @@GLOBAL.innodb_lock_wait_timeout)",
			limitStatement(timeout))
	}
}

func TestDriverLimits(t *testing.T) {
	for _, tt := range []struct {
		dsn         string
		read, write time.Duration
	}{
		{"", 15 * time.Second, 15 * time.Second},
		{"&readTimeout=4s&writeTimeout=6s", 4 * time.Second, 6 * time.Second},
		{"&readTimeout=1m&writeTimeout=-1s", 15 * time.Second, 15 * time.Second},
		{"&readTimeout=0s&writeTimeout=0s", 15 * time.Second, 15 * time.Second},
	} {
		// Nothing else changes, whatever is in the DSN.
		for _, dsn := range []string{
			"user:p@ss/w:rd?x@tcp([::1]:4000)/my%2Fdb?parseTime=true&loc=UTC&tls=skip-verify&time_zone=%27%2B00%3A00%27&max_execution_time=5",
			":onlypassword@unix(/tmp/mysql.sock)/?interpolateParams=true&maxAllowedPacket=0&timeout=3s",
		} {
			given, err := mysql.ParseDSN(dsn + tt.dsn)
			require.NoError(t, err)
			before := given.Clone()
			got := withDriverLimits(given, 10*time.Second)
			assert.Equal(t, before, given, "the caller's isn't changed")
			assert.Equal(t, []time.Duration{tt.read, tt.write}, []time.Duration{got.ReadTimeout, got.WriteTimeout})
			got.ReadTimeout, got.WriteTimeout = given.ReadTimeout, given.WriteTimeout
			assert.Equal(t, given, got)
		}
	}
}

func TestNoRequestLimits(t *testing.T) {
	cfg := mysql.NewConfig()
	want, err := mysql.NewConnector(cfg)
	require.NoError(t, err)
	got, err := NewRequestConnector(cfg, 0)
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

type fakeConnection struct {
	driver.Conn
	connectErr error
	run        func(ctx context.Context, query string) error
	closed     bool
}

func (f *fakeConnection) Connect(context.Context) (driver.Conn, error) { return f, f.connectErr }
func (f *fakeConnection) Driver() driver.Driver                        { return nil }
func (f *fakeConnection) Close() error                                 { f.closed = true; return nil }
func (f *fakeConnection) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	return nil, f.run(ctx, query)
}

func TestRequestConnector(t *testing.T) {
	refused := &mysql.MySQLError{Number: 1227, Message: "denied"}
	for name, tt := range map[string]struct{ fails, want error }{
		"works":       {},
		"refused":     {refused, refused},
		"cancelled":   {context.Canceled, context.Canceled},
		"no reply":    {mysql.ErrInvalidConn, mysql.ErrInvalidConn},
		"not sent":    {driver.ErrBadConn, nil},
		"not sent, 2": {fmt.Errorf("wrapped: %w", driver.ErrBadConn), nil},
	} {
		t.Run(name, func(t *testing.T) {
			type key struct{}
			fake := &fakeConnection{run: func(ctx context.Context, query string) error {
				assert.Equal(t, "SET limits", query)
				assert.Equal(t, "request", ctx.Value(key{}), "it can be cancelled with the request")
				return tt.fails
			}}
			conn, err := (&requestConnector{fake, "SET limits"}).Connect(context.WithValue(context.Background(), key{}, "request"))
			assert.Equal(t, tt.fails != nil, fake.closed)
			if tt.fails == nil {
				require.NoError(t, err)
				assert.Same(t, fake, conn)
				return
			}
			assert.Nil(t, conn)
			require.ErrorContains(t, err, "failed to set the limits of a database connection: ")
			assert.NotErrorIs(t, err, driver.ErrBadConn)
			if tt.want != nil {
				assert.ErrorIs(t, err, tt.want)
			}
		})
	}
}

// The driver sets up a connection too, and that can fail in the same way.
func TestRequestConnectorCannotConnect(t *testing.T) {
	for _, fails := range []error{driver.ErrBadConn, context.Canceled} {
		conn, err := (&requestConnector{&fakeConnection{connectErr: fails}, "SET limits"}).Connect(context.Background())
		assert.Nil(t, conn)
		require.ErrorContains(t, err, "failed to open a database connection: ")
		assert.NotErrorIs(t, err, driver.ErrBadConn)
		assert.Equal(t, fails == context.Canceled, errors.Is(err, context.Canceled))
	}
}

func TestGraphQLTimeoutValidation(t *testing.T) {
	for timeout, fails := range map[time.Duration]bool{0: false, 10 * time.Second: false, time.Hour: false, -1: true, time.Hour + 1: true} {
		var result ValidationResult
		(&ServerConfig{Port: 1, GraphQLTimeout: timeout, ResponseTimeout: time.Second}).validate(&result)
		failed := slices.ContainsFunc(result.Errors, func(e ValidationError) bool { return e.Field == "server.graphql_timeout" })
		assert.Equal(t, fails, failed, "errors for %s", timeout)
		assert.False(t, slices.ContainsFunc(result.Warnings, func(w ValidationWarning) bool { return w.Field == "server.graphql_timeout" }))
	}
}
