package gqlhandler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/middleware"

	"github.com/go-sql-driver/mysql"
	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deadlineRecorder records when the write deadline changes, and when the answer is sent.
type deadlineRecorder struct {
	*httptest.ResponseRecorder
	events []string
}

func (d *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	if deadline.IsZero() {
		d.events = append(d.events, "lifted")
	} else {
		d.events = append(d.events, time.Until(deadline).String())
	}
	return nil
}

func (d *deadlineRecorder) WriteHeader(status int) {
	d.events = append(d.events, fmt.Sprint(status))
	d.ResponseRecorder.WriteHeader(status)
}

func TestWriteDeadline(t *testing.T) {
	const query, create = "{companies{nodes{size}}}", "mutation{createCompany(input:{size:1}){__typename}}"
	slow := func(err error) *slowDB {
		return &slowDB{fakeDB: &fakeDB{commitErr: err, onCommit: func() { time.Sleep(time.Minute) }}}
	}
	quick := &slowDB{fakeDB: &fakeDB{}}
	afterLift := func(status string) []string { return []string{"lifted", "15s", status} }
	for _, tt := range []struct {
		name    string
		request request
		db      *slowDB
		change  func(*Config)
		panics  bool
		want    []string
	}{
		{name: "query", request: asJSON(query), want: afterLift("200")},
		{name: "query that is too slow", request: asJSON(query), db: &slowDB{fakeDB: &fakeDB{}, slowRead: reads("companies")}, want: afterLift("200")},
		{name: "mutation", request: asJSON(create), want: afterLift("200")},
		{name: "slow commit", request: asJSON(create), db: slow(nil), want: afterLift("200")},
		{name: "slow commit with an unknown outcome", request: asJSON(create), db: slow(mysql.ErrInvalidConn), want: afterLift("200")},
		{name: "no transaction", request: asJSON(create), db: &slowDB{fakeDB: &fakeDB{beginErr: errors.New("oops")}}, want: afterLift("500")},
		{name: "bad body", request: request{contentType: "application/json", body: "{"}, want: afterLift("400")},
		{name: "body too large", request: asJSON(query), change: func(c *Config) { c.MaxBodyBytes = 5 }, want: afterLift("413")},
		{name: "syntax error", request: asJSON("{"), want: afterLift("400")},
		{name: "unknown field", request: asJSON("{nothing}"), want: afterLift("422")},
		{name: "too deep", request: asJSON(query), change: func(c *Config) { c.CostLimits.MaxDepth = 1 }, want: afterLift("422")},
		{name: "mutation in a GET", request: request{method: http.MethodGet, url: url.Values{"query": {create}}}, want: afterLift("405")},
		{name: "panic", request: asJSON(create), db: &slowDB{fakeDB: &fakeDB{onCommit: func() { panic("oops") }}}, panics: true, want: []string{"lifted", "15s"}},

		{name: "no time limit to send", request: asJSON(query), change: func(c *Config) { c.ResponseTimeout = 0 }, want: []string{"lifted", "200"}},
		{name: "negative time limit to send", request: asJSON(query), change: func(c *Config) { c.ResponseTimeout = -1 }, want: []string{"lifted", "200"}},
		{name: "no time limit to run", request: asJSON(query), change: func(c *Config) { c.Timeout = 0 }, want: []string{"200"}},
		{name: "page", request: request{method: http.MethodGet, accept: "text/html"}},
		{name: "refused page", request: request{method: http.MethodGet, accept: "text/html", url: url.Values{"query": {strings.Repeat("a", 1000)}}}, change: func(c *Config) { c.Limits.MaxQueryBytes = 5 }, want: []string{"422"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db := tt.db
				if db == nil {
					db = quick
				}
				config := testConfig(companySchema(t, db), db)
				config.Timeout, config.ResponseTimeout = 10*time.Second, 15*time.Second
				if tt.change != nil {
					tt.change(&config)
				}
				w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
				serve := func() { New(config).ServeHTTP(w, tt.request.build()) }
				if tt.panics {
					assert.Panics(t, serve)
				} else {
					serve()
				}
				if len(w.events) > 0 && w.events[len(w.events)-1] != tt.want[len(tt.want)-1] {
					t.Log(w.Body.String())
				}
				assert.Equal(t, tt.want, w.events)
			})
		})
	}
}

// The answer is still sent if the deadline can't be changed, and the log says so once.
func TestWriteDeadlineNotSupported(t *testing.T) {
	db := &fakeDB{}
	config := testConfig(companySchema(t, db), db)
	config.Timeout, config.ResponseTimeout = time.Minute, time.Minute
	h, logs := New(config), ""
	for range 2 {
		w := httptest.NewRecorder()
		logs += serveLogged(h, w, asJSON("{companies{nodes{size}}}").build())
		assert.Contains(t, w.Body.String(), `"size": 1`)
	}
	assert.Equal(t, 1, strings.Count(logs, "can't change the write deadline"), logs)
}

// delayedDB takes some time for each read outside a transaction, and doesn't stop early.
type delayedDB struct {
	*fakeDB
	delay time.Duration
}

func (d *delayedDB) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	time.Sleep(d.delay)
	return d.fakeDB.QueryContext(ctx, query, args...)
}

const sendWithin = 300 * time.Millisecond

type testServer struct {
	*httptest.Server
	connections atomic.Int32
	finished    chan struct{} // gets one for each request
}

func (s *testServer) post(t *testing.T, body io.Reader) (*http.Response, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second) // so that a failure can't hang the test
	t.Cleanup(cancel)
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL, body)
	require.NoError(t, err)
	r.Header.Set("Content-Type", "application/json")
	return s.Client().Do(r)
}

func (s *testServer) answer(t *testing.T, query string) (string, error) {
	t.Helper()
	response, err := s.post(t, strings.NewReader(jsonBody(query)))
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	return string(body), err
}

// onEachProtocol runs a test with real servers.
func onEachProtocol(t *testing.T, h http.Handler, sendTimeout time.Duration, test func(t *testing.T, s *testServer, protocol int)) {
	t.Helper()
	for name, start := range map[string]func(*httptest.Server){
		"HTTP/1.1": (*httptest.Server).Start,
		"TLS":      (*httptest.Server).StartTLS,
		"HTTP/2":   func(s *httptest.Server) { s.EnableHTTP2 = true; s.StartTLS() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := &testServer{finished: make(chan struct{}, 10)}
			h := middleware.LoggingMiddleware(&logging.Logger{Logger: slog.New(slog.DiscardHandler)})(h)
			s.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer func() { s.finished <- struct{}{} }()
				h.ServeHTTP(w, r)
			}))
			s.Config.WriteTimeout = sendTimeout
			s.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					s.connections.Add(1)
				}
			}
			start(s.Server)
			t.Cleanup(s.Close)
			t.Cleanup(s.CloseClientConnections)
			protocol := 1
			if name == "HTTP/2" {
				protocol = 2
			}
			test(t, s, protocol)
		})
	}
}

func TestAnswersAfterTheWriteDeadline(t *testing.T) {
	const query, create = "{companies{nodes{size}}}", "mutation{createCompany(input:{size:1}){__typename}}"
	slowCommit := func(err error) *fakeDB {
		return &fakeDB{commitErr: err, onCommit: func() { time.Sleep(2 * sendWithin) }}
	}
	for _, tt := range []struct {
		name, query string
		db          dbexec.QueryExecutor
		timeout     time.Duration
		want        string // nothing if there is no answer
	}{
		{"query", query, &delayedDB{&fakeDB{}, 2 * sendWithin}, time.Minute, `"size": 1`},
		{"too slow", query, &slowDB{fakeDB: &fakeDB{}, slowRead: reads("companies")}, 2 * sendWithin, "REQUEST_TIMEOUT"},
		{"commit", create, slowCommit(nil), time.Minute, "CreateCompanySuccess"},
		{"unknown commit", create, slowCommit(mysql.ErrInvalidConn), time.Minute, "COMMIT_OUTCOME_UNKNOWN"},
		{"no limit on requests", query, &delayedDB{&fakeDB{}, 2 * sendWithin}, 0, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			config := testConfig(companySchema(t, tt.db), tt.db)
			config.Timeout, config.ResponseTimeout = tt.timeout, sendWithin
			onEachProtocol(t, New(config), sendWithin, func(t *testing.T, s *testServer, _ int) {
				body, err := s.answer(t, tt.query)
				if tt.want == "" {
					assert.Error(t, err)
					return
				}
				require.NoError(t, err)
				assert.Contains(t, body, tt.want)

				body, err = s.answer(t, tt.query)
				require.NoError(t, err)
				assert.Contains(t, body, tt.want)
				assert.EqualValues(t, 1, s.connections.Load(), "the connection was used again")
			})
		})
	}
}

func bigSchema(t *testing.T) *graphql.Schema {
	t.Helper()
	big := strings.Repeat("x", 32<<20) // more than any buffer
	field := func(value string) *graphql.Field {
		return &graphql.Field{Type: graphql.String, Resolve: func(graphql.ResolveParams) (any, error) { return value, nil }}
	}
	schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: graphql.NewObject(graphql.ObjectConfig{
		Name: "Query", Fields: graphql.Fields{"big": field(big), "small": field("small")},
	})})
	require.NoError(t, err)
	return &schema
}

// A client that doesn't read its answer is dropped, but only after it has had the whole time.
func TestClientThatDoesNotRead(t *testing.T) {
	// Long enough for a busy computer to encrypt the start of a big answer, and for the client to get it.
	const sendWithin = 5 * time.Second
	schema := bigSchema(t)
	for _, limited := range []bool{true, false} {
		t.Run(fmt.Sprintf("limited=%t", limited), func(t *testing.T) {
			t.Parallel()
			config := testConfig(schema, nil)
			config.Timeout = time.Minute
			if limited {
				config.ResponseTimeout = sendWithin
			}
			onEachProtocol(t, New(config), config.ResponseTimeout, func(t *testing.T, s *testServer, protocol int) {
				small := func(when string) {
					body, err := s.answer(t, "{small}")
					require.NoError(t, err, when)
					assert.Contains(t, body, "small", when)
					select {
					case <-s.finished:
					case <-time.After(20 * time.Second):
						t.Fatal("the server is still sending " + when)
					}
				}
				response, err := s.post(t, strings.NewReader(jsonBody("{big}")))
				require.NoError(t, err)
				defer func() { _ = response.Body.Close() }()
				if protocol == 2 {
					small("while the other stream is stuck")
				}

				if !limited {
					select {
					case <-s.finished:
						t.Error("the server gave up")
					case <-time.After(time.Second):
					}
					body, err := io.ReadAll(response.Body)
					require.NoError(t, err)
					assert.Greater(t, len(body), 32<<20)
					return
				}
				select {
				case <-s.finished:
				case <-time.After(20 * time.Second): // TLS adds 5 seconds to say goodbye
					t.Fatal("the server is still sending")
				}
				if protocol == 2 {
					small("after the other stream was dropped")
					assert.EqualValues(t, 1, s.connections.Load(), "only the stream was dropped")
				}
				_, err = io.ReadAll(response.Body)
				assert.Error(t, err)
			})
		})
	}
}

// slowUpload is a request's body that takes a while to arrive.
type slowUpload struct {
	io.Reader
	delay time.Duration
}

func (s *slowUpload) Read(p []byte) (int, error) {
	time.Sleep(s.delay)
	s.delay = 0
	return s.Reader.Read(p)
}

// Signing in and reading the body still have the server's own deadline. Over HTTP/2 that ends the stream, as it always did.
func TestSlowBeforeRunning(t *testing.T) {
	db := &fakeDB{}
	config := testConfig(companySchema(t, db), db)
	config.Timeout, config.ResponseTimeout = time.Minute, sendWithin
	h := New(config)
	slowSignIn := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * sendWithin)
		h.ServeHTTP(w, r)
	})
	for _, tt := range []struct {
		name    string
		handler http.Handler
		upload  time.Duration
	}{{"upload", h, 2 * sendWithin}, {"sign-in", slowSignIn, 0}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			onEachProtocol(t, tt.handler, sendWithin, func(t *testing.T, s *testServer, protocol int) {
				response, err := s.post(t, &slowUpload{strings.NewReader(jsonBody("{companies{nodes{size}}}")), tt.upload})
				if err == nil {
					defer func() { _ = response.Body.Close() }()
				}
				if protocol == 2 {
					assert.Error(t, err)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, http.StatusOK, response.StatusCode)
			})
		})
	}
}
