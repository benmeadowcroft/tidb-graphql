package gqlhandler

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/logging"

	"github.com/go-sql-driver/mysql"
	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	timeoutAnswer = `{"data":null,"errors":[{"message":"the request took longer than the limit of 10s","locations":[],"extensions":{"code":"REQUEST_TIMEOUT"}}]}`
	limitMessage  = "the database stopped this because it reached a limit"
	busyMessage   = "the database is too busy, so try again later"
	timeoutLog    = "request reached graphql_timeout"
)

// serveLogged sends a request, and returns what was logged.
func serveLogged(h http.Handler, w http.ResponseWriter, r *http.Request) string {
	var logs bytes.Buffer
	logger := &logging.Logger{Logger: slog.New(slog.NewTextHandler(&logs, nil))}
	h.ServeHTTP(w, r.WithContext(logging.WithLogger(r.Context(), logger)))
	return logs.String()
}

// slowDB is a fakeDB that takes 11 seconds to do one thing, or until its context ends. Commits don't have one.
type slowDB struct {
	*fakeDB
	slowRead func(query string) bool // outside a transaction
	begin    bool
	write    bool
	stopped  chan error // gets why each pause ended, if set
}

func (s *slowDB) pause(ctx context.Context) (err error) {
	if s.stopped != nil {
		defer func() { s.stopped <- err }()
	}
	select {
	case <-time.After(11 * time.Second):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *slowDB) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	rows, err := s.fakeDB.QueryContext(ctx, query, args...)
	if s.slowRead != nil && s.slowRead(query) {
		if err := s.pause(ctx); err != nil {
			return nil, err
		}
	}
	return rows, err
}

func (s *slowDB) BeginTx(ctx context.Context) (dbexec.TxExecutor, error) {
	if s.begin {
		if err := s.pause(ctx); err != nil {
			return nil, err
		}
	}
	tx, err := s.fakeDB.BeginTx(ctx)
	return slowTx{tx, s}, err
}

type slowTx struct {
	dbexec.TxExecutor
	db *slowDB
}

func (s slowTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if s.db.write {
		if err := s.db.pause(ctx); err != nil {
			return nil, err
		}
	}
	return s.TxExecutor.ExecContext(ctx, query, args...)
}

func reads(text string) func(string) bool {
	return func(query string) bool { return strings.Contains(query, text) }
}

func TestRequestTimeout(t *testing.T) {
	const (
		create = "mutation{createCompany(input:{size:1}){__typename}}"
		worked = `{"data":{"createCompany":{"__typename":"CreateCompanySuccess"}}}`
	)
	slowCommit := func(err error) *slowDB {
		return &slowDB{fakeDB: &fakeDB{commitErr: err, onCommit: func() { time.Sleep(11 * time.Second) }}}
	}
	resetFailed := func(tx error) error { return &dbexec.CleanupError{Tx: tx, Reset: errors.New("reset failed")} }
	for _, tt := range []struct {
		name, query string
		db          *slowDB
		off         bool
		body        string
		want        counts
	}{
		{name: "quick query", query: "{companies{nodes{size}}}", db: &slowDB{fakeDB: &fakeDB{}}, body: `{"data":{"companies":{"nodes":[{"size":1}]}}}`},
		{name: "query", query: "{companies{nodes{size}}}", db: &slowDB{fakeDB: &fakeDB{}, slowRead: reads("companies")}, body: timeoutAnswer},
		{name: "no limit", query: "{companies{nodes{size}}}", off: true, db: &slowDB{fakeDB: &fakeDB{}, slowRead: reads("companies")}, body: `{"data":{"companies":{"nodes":[{"size":1}]}}}`},
		{name: "nested list", query: "{companies{nodes{users{nodes{databaseId}}}}}", db: &slowDB{fakeDB: &fakeDB{}, slowRead: reads("`users`")}, body: timeoutAnswer},
		{name: "totalCount", query: "{companies{nodes{size} totalCount}}", db: &slowDB{fakeDB: &fakeDB{}, slowRead: reads("COUNT(")}, body: timeoutAnswer},
		{name: "aggregate", query: "{companies{nodes{size} aggregate{sum{size}}}}", db: &slowDB{fakeDB: &fakeDB{}, slowRead: reads("SUM(")}, body: timeoutAnswer},
		{name: "one of two", query: "{a:companies{nodes{size}} b:users{nodes{databaseId}}}", db: &slowDB{fakeDB: &fakeDB{}, slowRead: reads("`users`")}, body: timeoutAnswer},

		{name: "quick mutation", query: create, db: &slowDB{fakeDB: &fakeDB{}}, body: worked, want: committed},
		{name: "starting a transaction", query: create, db: &slowDB{fakeDB: &fakeDB{}, begin: true}, body: timeoutAnswer},
		{name: "write", query: create, db: &slowDB{fakeDB: &fakeDB{}, write: true}, body: timeoutAnswer, want: rolledBack},
		{name: "write, and the reset fails", query: create, db: &slowDB{fakeDB: &fakeDB{rollbackErr: resetFailed(nil)}, write: true}, body: timeoutAnswer, want: rolledBack},
		{name: "commit works", query: create, db: slowCommit(nil), body: worked, want: committed},
		{name: "commit works, but the reset fails", query: create, db: slowCommit(resetFailed(nil)), body: worked, want: committed},
		{name: "commit is refused", query: create, db: slowCommit(errConflict), body: timeoutAnswer, want: committed},
		{name: "commit is refused, and the reset fails", query: create, db: slowCommit(resetFailed(errConflict)), body: timeoutAnswer, want: committed},
		{name: "commit isn't sent", query: create, db: slowCommit(driver.ErrBadConn), body: timeoutAnswer, want: committed},
		{name: "commit is lost", query: create, db: slowCommit(mysql.ErrInvalidConn), body: unknownOutcome, want: committed},
		{name: "commit is lost, and the reset fails", query: create, db: slowCommit(resetFailed(mysql.ErrInvalidConn)), body: unknownOutcome, want: committed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := testConfig(companySchema(t, tt.db), tt.db)
				if !tt.off {
					config.Timeout = 10 * time.Second
				}
				w, start := httptest.NewRecorder(), time.Now()
				logs := serveLogged(New(config), orderedWriter{w, t, tt.db.fakeDB}, asJSON(tt.query).build())
				assert.Equal(t, 200, w.Code)
				assert.JSONEq(t, tt.body, w.Body.String())
				assert.Equal(t, tt.want, finished(tt.db.take()))
				if tt.body == timeoutAnswer {
					assert.Equal(t, 1, strings.Count(logs, timeoutLog), logs)
					if !strings.HasPrefix(tt.name, "commit") {
						assert.Equal(t, 10*time.Second, time.Since(start))
					}
				} else {
					assert.NotContains(t, logs, timeoutLog)
				}
			})
		})
	}
}

// What is running stops when the request does, whether that is because of the limit or because the client has gone.
func TestSlowReadsStop(t *testing.T) {
	for name, tt := range map[string]struct{ query, slow string }{
		"list":        {"{companies{nodes{size}}}", "companies"},
		"nested list": {"{companies{nodes{users{nodes{databaseId}}}}}", "`users`"},
		"totalCount":  {"{companies{nodes{size} totalCount}}", "COUNT("},
		"aggregate":   {"{companies{nodes{size} aggregate{sum{size}}}}", "SUM("},
	} {
		for _, disconnect := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s disconnect=%t", name, disconnect), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					db := &slowDB{fakeDB: &fakeDB{}, slowRead: reads(tt.slow), stopped: make(chan error, 1)}
					config := testConfig(companySchema(t, db), db)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					after, want := 10*time.Second, context.DeadlineExceeded
					if disconnect {
						after, want = time.Second, context.Canceled
						time.AfterFunc(after, cancel)
					} else {
						config.Timeout = after
					}
					start := time.Now()
					New(config).ServeHTTP(httptest.NewRecorder(), asJSON(tt.query).build().WithContext(ctx))
					assert.Equal(t, want, <-db.stopped)
					assert.Equal(t, after, time.Since(start))
				})
			})
		}
	}
}

// A slow upload has its own limit, so it doesn't use up the time to run the request.
func TestTimeoutStartsAfterTheBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &slowDB{fakeDB: &fakeDB{}}
		config := testConfig(companySchema(t, db), db)
		config.Timeout = 10 * time.Second
		r := asJSON("{companies{nodes{size}}}").build()
		r.Body = &slowBody{ReadCloser: r.Body}
		w := httptest.NewRecorder()
		New(config).ServeHTTP(w, r)
		assert.JSONEq(t, `{"data":{"companies":{"nodes":[{"size":1}]}}}`, w.Body.String())
	})
}

type slowBody struct {
	io.ReadCloser
	read bool
}

func (s *slowBody) Read(p []byte) (int, error) {
	if !s.read {
		s.read = true
		time.Sleep(11 * time.Second)
	}
	return s.ReadCloser.Read(p)
}

// A request that has used its time while it was checked runs nothing.
func TestTimeoutBeforeRunning(t *testing.T) {
	ctx, cancel := context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), timeoutError{time.Second})
	defer cancel()
	for _, query := range []string{"{companies{nodes{size}}}", "mutation{createCompany(input:{size:1}){__typename}}"} {
		db := &fakeDB{}
		w := httptest.NewRecorder()
		New(testConfig(companySchema(t, db), db)).ServeHTTP(w, asJSON(query).build().WithContext(ctx))
		assert.Equal(t, "REQUEST_TIMEOUT", errorCode(t, w))
		assert.Equal(t, counts{}, db.take())
	}
}

// A query that finished just before its time ran out is answered, unless it has errors.
func TestQueryFinishedInTime(t *testing.T) {
	ctx, cancel := context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), timeoutError{time.Second})
	defer cancel()
	w := &responseWriter{}
	result := &graphql.Result{Data: map[string]any{"a": 1}}
	assert.Same(t, result, w.result(ctx, result).body)

	result.Errors = gqlerrors.FormatErrors(errors.New("oops"))
	body, err := w.result(ctx, result).encode()
	require.NoError(t, err)
	assert.Contains(t, string(body), "REQUEST_TIMEOUT")
	assert.NotContains(t, string(body), "oops")
}

// Only the request's own limit is a timeout. Any other reason to stop is reported as before.
func TestOtherCancellationIsNotATimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &slowDB{fakeDB: &fakeDB{}, slowRead: reads("companies")}
		config := testConfig(companySchema(t, db), db)
		config.Timeout = 10 * time.Second
		for want, with := range map[string]func(context.Context) (context.Context, context.CancelFunc){
			"context deadline exceeded": func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, time.Second)
			},
			"context canceled": func(ctx context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(ctx)
				time.AfterFunc(time.Second, cancel)
				return ctx, cancel
			},
		} {
			r := asJSON("{companies{nodes{size}}}").build()
			ctx, cancel := with(r.Context())
			w := httptest.NewRecorder()
			logs := serveLogged(New(config), w, r.WithContext(ctx))
			cancel()
			assert.JSONEq(t, `{"data":null,"errors":[{"message":"`+want+`","locations":[]}]}`, w.Body.String())
			assert.NotContains(t, logs, timeoutLog)
		}
	})
}

// limitedDB fails reads whose SQL contains some text, in or out of a transaction. If partway is set, that is after the
// first row.
type limitedDB struct {
	*fakeDB
	text    string
	err     error
	partway bool
}

func (l *limitedDB) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	rows, err := l.fakeDB.QueryContext(ctx, query, args...)
	return l.limit(query, rows, err)
}

func (l *limitedDB) limit(query string, rows dbexec.Rows, err error) (dbexec.Rows, error) {
	switch {
	case err != nil || l.text == "" || !strings.Contains(query, l.text):
		return rows, err
	case l.partway:
		return failsPartway{rows, l.err}, nil
	default:
		return nil, l.err
	}
}

func (l *limitedDB) BeginTx(ctx context.Context) (dbexec.TxExecutor, error) {
	tx, err := l.fakeDB.BeginTx(ctx)
	return limitedTx{tx, l}, err
}

type limitedTx struct {
	dbexec.TxExecutor
	db *limitedDB
}

func (l limitedTx) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	rows, err := l.TxExecutor.QueryContext(ctx, query, args...)
	return l.db.limit(query, rows, err)
}

type failsPartway struct {
	dbexec.Rows
	err error
}

func (f failsPartway) Err() error { return f.err }

func TestDatabaseLimits(t *testing.T) {
	for number, want := range map[uint16][2]string{
		3024: {"DATABASE_LIMIT_EXCEEDED", limitMessage}, 8175: {"DATABASE_LIMIT_EXCEEDED", limitMessage},
		8253: {"DATABASE_LIMIT_EXCEEDED", limitMessage}, 8254: {"DATABASE_LIMIT_EXCEEDED", limitMessage},
		1205: {"DATABASE_BUSY", busyMessage}, 8176: {"DATABASE_BUSY", busyMessage}, 8252: {"DATABASE_BUSY", busyMessage},
	} {
		code, message := want[0], want[1]
		dbErr := fmt.Errorf("wrapped: %w", &mysql.MySQLError{Number: number, Message: "secret detail"})
		for _, tt := range []struct {
			name, query, text string
			path              string
			mutation          bool
		}{
			{name: "list", query: "{companies{nodes{size}}}", text: "FROM `companies`", path: `"companies"`},
			{name: "nested list", query: "{companies{nodes{size users{nodes{databaseId}}}}}", text: "`users`", path: `"companies","nodes",0,"users"`},
			{name: "totalCount", query: "{companies{totalCount}}", text: "COUNT(", path: `"companies","totalCount"`},
			{name: "aggregate", query: "{companies{aggregate{sum{size}}}}", text: "SUM(", path: `"companies","aggregate"`},
			{name: "row of a mutation", query: "mutation{createUser(input:{companyId:1}){...on CreateUserSuccess{user{company{size}}}}}", text: "FROM `companies`", path: `"createUser","user","company"`, mutation: true},
		} {
			for _, partway := range []bool{false, true} {
				for _, timeout := range []time.Duration{0, time.Minute} {
					t.Run(fmt.Sprintf("%d %s partway=%t timeout=%s", number, tt.name, partway, timeout), func(t *testing.T) {
						db := &limitedDB{fakeDB: &fakeDB{}, text: tt.text, err: dbErr, partway: partway}
						config := testConfig(companySchema(t, db), db)
						config.Timeout = timeout
						w := httptest.NewRecorder()
						logs := serveLogged(New(config), w, asJSON(tt.query).build())
						assert.Equal(t, 200, w.Code)
						assert.Equal(t, code, errorCode(t, w))
						var response struct {
							Data   any
							Errors []struct {
								Message   string
								Locations []any
								Path      []any
							}
						}
						decode(t, w, &response)
						assert.Equal(t, message, response.Errors[0].Message)
						assert.Len(t, response.Errors[0].Locations, 1)
						assert.Equal(t, "["+strings.ReplaceAll(tt.path, ",", " ")+"]", strings.ReplaceAll(fmt.Sprintf("%q", response.Errors[0].Path), "%!q(float64=0)", "0"))
						assert.NotContains(t, w.Body.String(), "secret")
						assert.Equal(t, 1, strings.Count(logs, fmt.Sprintf("tidb_error=%d", number)), logs)
						if tt.mutation {
							assert.Nil(t, response.Data)
							assert.Equal(t, rolledBack, finished(db.take()))
						}
					})
				}
			}
		}

		for _, timeout := range []time.Duration{0, time.Minute} {
			t.Run(fmt.Sprintf("%d mutation timeout=%s", number, timeout), func(t *testing.T) {
				const (
					result = "{__typename ...on MutationError{message}}"
					query  = "mutation{a:createCompany(input:{size:1})" + result + " b:createCompany(input:{size:2})" + result + " c:createCompany(input:{size:3})" + result + "}"
				)
				typed := func(message string) string { return `{"__typename":"InternalError","message":"` + message + `"}` }
				db := &fakeDB{onWrite: func(n int) error {
					if n == 1 {
						return nil
					}
					return dbErr
				}}
				w := httptest.NewRecorder()
				config := testConfig(companySchema(t, db), db)
				config.Timeout = timeout
				logs := serveLogged(New(config), w, asJSON(query).build())
				// This is what the second run says, so the message is kept for it.
				assert.JSONEq(t, `{"data":{"a":`+typed(undoneByAnother)+`,"b":`+typed(message)+`,"c":`+typed(message)+`}}`, w.Body.String())
				assert.Equal(t, rolledBack, finished(db.take()))
				assert.Equal(t, 1, strings.Count(logs, "tidb_error"), logs)
			})
		}
	}
}

// One batch that fails is one problem in the database, however many fields needed it. Other data is still returned.
func TestDatabaseLimitInABatch(t *testing.T) {
	for number, code := range map[uint16]string{
		3024: "DATABASE_LIMIT_EXCEEDED", 8175: "DATABASE_LIMIT_EXCEEDED", 8253: "DATABASE_LIMIT_EXCEEDED", 8254: "DATABASE_LIMIT_EXCEEDED",
		1205: "DATABASE_BUSY", 8176: "DATABASE_BUSY", 8252: "DATABASE_BUSY",
	} {
		for _, timeout := range []time.Duration{0, time.Minute} {
			t.Run(fmt.Sprintf("%d timeout=%s", number, timeout), func(t *testing.T) {
				db := &limitedDB{fakeDB: &fakeDB{}, text: "FROM `companies`", err: &mysql.MySQLError{Number: number}}
				config := testConfig(companySchema(t, db), db)
				config.Timeout = timeout
				w := httptest.NewRecorder()
				logs := serveLogged(New(config), w, asJSON("{users{nodes{databaseId a:company{size} b:company{size}}}}").build())
				var response struct {
					Data   any
					Errors []struct{ Extensions struct{ Code string } }
				}
				decode(t, w, &response)
				require.Len(t, response.Errors, 2)
				for _, err := range response.Errors {
					assert.Equal(t, code, err.Extensions.Code)
				}
				assert.Equal(t, "map[users:map[nodes:[map[a:<nil> b:<nil> databaseId:1]]]]", fmt.Sprint(response.Data))
				assert.Equal(t, 1, strings.Count(logs, fmt.Sprintf("tidb_error=%d", number)), logs)
				assert.Equal(t, 2, db.take().Reads, "one for the users and one for both companies")
			})
		}
	}
}

// The same error for another reason must not be explained as a limit.
func TestOtherDatabaseErrors(t *testing.T) {
	for _, err := range []error{&mysql.MySQLError{Number: 1105, Message: "context canceled"}, &mysql.MySQLError{Number: 1317, Message: "interrupted"}, errors.New("3024")} {
		db := &limitedDB{fakeDB: &fakeDB{}, text: "FROM `companies`", err: err}
		w := httptest.NewRecorder()
		logs := serveLogged(New(testConfig(companySchema(t, db), db)), w, asJSON("{companies{nodes{size}}}").build())
		assert.Contains(t, w.Body.String(), err.Error())
		assert.Empty(t, errorCode(t, w))
		assert.NotContains(t, logs, "tidb_error")

		db = &limitedDB{fakeDB: &fakeDB{onWrite: failWrite(1, err)}}
		w = send(New(testConfig(companySchema(t, db), db)), asJSON("mutation{createCompany(input:{size:1}){...on MutationError{message}}}"))
		assert.JSONEq(t, `{"data":{"createCompany":{"message":"internal server error"}}}`, w.Body.String())
	}
}

// An error that already has extensions keeps them.
func TestLimitKeepsExtensions(t *testing.T) {
	db := &fakeDB{}
	schema := companySchema(t, db)
	schema.QueryType().Fields()["companies"].Resolve = func(graphql.ResolveParams) (any, error) {
		return nil, extended{&mysql.MySQLError{Number: 3024}}
	}
	w := send(New(testConfig(schema, db)), asJSON("{companies{nodes{size}}}"))
	assert.Contains(t, w.Body.String(), `"hint": "kept"`)
	assert.Equal(t, "DATABASE_LIMIT_EXCEEDED", errorCode(t, w))
}

type extended struct{ error }

func (extended) Extensions() map[string]any { return map[string]any{"hint": "kept"} }
func (e extended) Unwrap() error            { return e.error }
