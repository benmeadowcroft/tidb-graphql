package config

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	// MaxGraphQLTimeout keeps the limits below inside what TiDB accepts.
	MaxGraphQLTimeout = time.Hour

	// The database's limits are longer than the request's, so that the request's is normally reached first.
	statementMargin = time.Second
	// The driver's are for a connection that has stopped answering, so they come after the database's.
	driverMargin = 5 * time.Second

	maxLockWaitSeconds = 3600
)

// NewRequestConnector opens connections for requests that can take timeout. Their limits can't be raised by what is in
// cfg, or set in TiDB, but a stricter one there is kept. A timeout of 0 adds no limits.
func NewRequestConnector(cfg *mysql.Config, timeout time.Duration) (driver.Connector, error) {
	if timeout <= 0 {
		return mysql.NewConnector(cfg)
	}
	connector, err := mysql.NewConnector(withDriverLimits(cfg, timeout))
	if err != nil {
		return nil, err
	}
	return &requestConnector{connector, limitStatement(timeout)}, nil
}

func withDriverLimits(cfg *mysql.Config, timeout time.Duration) *mysql.Config {
	cfg = cfg.Clone()
	cfg.ReadTimeout = stricter(cfg.ReadTimeout, timeout+driverMargin)
	cfg.WriteTimeout = stricter(cfg.WriteTimeout, timeout+driverMargin)
	return cfg
}

// limitStatement sets each session limit to the lowest of ours, the session's and the one for the whole of TiDB. The
// session's is from the DSN, if it has one. An execution time of 0 is no limit.
func limitStatement(timeout time.Duration) string {
	statement := timeout + statementMargin
	return fmt.Sprintf("SET max_execution_time = LEAST(%[1]d, "+
		"IF(@@SESSION.max_execution_time > 0, @@SESSION.max_execution_time, %[1]d), "+
		"IF(@@GLOBAL.max_execution_time > 0, @@GLOBAL.max_execution_time, %[1]d)), "+
		"innodb_lock_wait_timeout = LEAST(%[2]d, @@SESSION.innodb_lock_wait_timeout, @@GLOBAL.innodb_lock_wait_timeout)",
		roundUp(statement, time.Millisecond), min(roundUp(statement, time.Second), maxLockWaitSeconds))
}

// requestConnector sets the limits by itself, after the driver has applied the DSN. The driver puts everything in the DSN
// into one statement, so a limit in there could be undone by another value.
type requestConnector struct {
	driver.Connector
	statement string
}

func (c *requestConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open a database connection: %w", notBadConn(err))
	}
	if _, err := conn.(driver.ExecerContext).ExecContext(ctx, c.statement, nil); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("failed to set the limits of a database connection: %w", notBadConn(err))
	}
	return conn, nil
}

// notBadConn replaces driver.ErrBadConn. A connector must not return it, because database/sql would try again without
// saying so.
func notBadConn(err error) error {
	if errors.Is(err, driver.ErrBadConn) {
		return errors.New("the connection was lost")
	}
	return err
}

// stricter returns the shorter of two timeouts. The driver ignores one that isn't positive.
func stricter(theirs, ours time.Duration) time.Duration {
	if theirs > 0 && theirs < ours {
		return theirs
	}
	return ours
}

func roundUp(d, unit time.Duration) int64 {
	return int64((d + unit - 1) / unit)
}
