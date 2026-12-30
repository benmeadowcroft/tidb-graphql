//go:build integration
// +build integration

package integration

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"net"
	"strings"
	"sync"
	"time"
)

// slowConnector makes some statements slow, by changing their SQL on the way to TiDB, and records how each one ended.
type slowConnector struct {
	driver.Connector
	replace map[string]string // the text to find in a statement, and what to put there

	mu      sync.Mutex
	records []slowRecord
}

type slowRecord struct {
	text           string // from replace
	started, ended time.Time
	err            error
}

func (c *slowConnector) taken() []slowRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	taken := c.records
	c.records = nil
	return taken
}

func (c *slowConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &slowConn{conn.(mysqlConn), c}, nil
}

// mysqlConn is what database/sql uses of the driver's connection.
type mysqlConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
	driver.NamedValueChecker
}

type slowConn struct {
	mysqlConn
	connector *slowConnector
}

// QueryContext gets every query, because the tests use interpolateParams.
func (c *slowConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	for text, slow := range c.connector.replace {
		if strings.Contains(query, text) {
			record := slowRecord{text: text, started: time.Now()}
			rows, err := c.mysqlConn.QueryContext(ctx, strings.Replace(query, text, slow, 1), args)
			record.ended, record.err = time.Now(), err
			c.connector.mu.Lock()
			defer c.connector.mu.Unlock()
			c.connector.records = append(c.connector.records, record)
			return rows, err
		}
	}
	return c.mysqlConn.QueryContext(ctx, query, args)
}

type faultKind int

const (
	notSent   faultKind = iota // the write fails, and TiDB gets nothing
	partSent                   // the write fails partway
	lost                       // TiDB gets nothing, but the write seems to work
	replyLost                  // TiDB gets it, but nothing comes back
)

// fault breaks the connection that sends a statement for the nth time. Later ones work, unless nth is 0, which breaks
// every connection that sends it.
type fault struct {
	kind      faultKind
	statement string
	nth       int

	mu    sync.Mutex
	dials int
	seen  int
	fired bool
}

func (f *fault) dialled() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dials
}

func (f *fault) dial(ctx context.Context, network, address string) (net.Conn, error) {
	f.mu.Lock()
	f.dials++
	f.mu.Unlock()
	conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
	return &faultyConn{Conn: conn, fault: f}, err
}

func (f *fault) hasFired() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fired
}

func (f *fault) hits(packet []byte) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if (f.fired && f.nth > 0) || !bytes.Contains(packet, []byte(f.statement)) {
		return false
	}
	f.seen++
	f.fired = f.nth == 0 || f.seen == f.nth
	return f.fired
}

// faultyConn is used by one goroutine at a time, except for Close.
type faultyConn struct {
	net.Conn
	fault  *fault
	silent bool // nothing more arrives, in either direction
}

func (c *faultyConn) Write(packet []byte) (int, error) {
	if c.silent {
		return len(packet), nil
	}
	if !c.fault.hits(packet) {
		return c.Conn.Write(packet)
	}
	switch c.fault.kind {
	case notSent:
		return 0, errors.New("nothing sent")
	case partSent:
		n, err := c.Conn.Write(packet[:len(packet)/2])
		return n, errors.Join(errors.New("sent in part"), err)
	case lost:
		c.silent = true
		return len(packet), nil
	default:
		c.silent = true
		return c.Conn.Write(packet)
	}
}

func (c *faultyConn) Read(buffer []byte) (int, error) {
	for {
		n, err := c.Conn.Read(buffer)
		if !c.silent || err != nil { // such as the read timeout
			return n, err
		}
	}
}
