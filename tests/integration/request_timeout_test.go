//go:build integration
// +build integration

package integration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"tidb-graphql/internal/config"
	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlhandler"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/serverapp"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/XSAM/otelsql"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	requestTimeoutPort  = 18140
	requestLimitsPort   = 18141
	requestRefreshPort  = 18142
	requestStartupPort  = 18143
	testRequestTimeout  = time.Second
	statementsStopAfter = testRequestTimeout + time.Second + 2*time.Second // the session's limit, and TiDB's checks

	timeoutBody = `{"data":null,"errors":[{"message":"the request took longer than the limit of 1s","locations":[],"extensions":{"code":"REQUEST_TIMEOUT"}}]}`
)

// quickRead is quick after slowItems, because it doesn't need an amount.
const quickRead = "{items(first:1){nodes{databaseId}}}"

// slowReads are queries that need an amount.
var slowReads = map[string]string{
	"list":      "{items(first:1){nodes{databaseId amount}}}",
	"aggregate": "{items(first:1){nodes{databaseId} aggregate{sum{amount}}}}",
}

// slowStatements are queries in which one statement is slow, if a slowConnector replaces some of its text. The other
// statement in the last two is quick, so only the lazy field is slow.
var slowStatements = map[string]struct{ query, text, slow string }{
	"list":       {"{items(first:1){nodes{databaseId amount}}}", "`amount` FROM", "`amount` + SLEEP(20) FROM"},
	"totalCount": {"{items(first:1){nodes{databaseId amount} totalCount}}", "SELECT COUNT(*) FROM", "SELECT COUNT(*) + SLEEP(20) FROM"},
	"aggregate":  {"{items(first:1){nodes{databaseId amount} aggregate{sum{amount}}}}", "SUM(`amount`)", "SUM(`amount`) + SLEEP(20)"},
}

func runSQL(t *testing.T, db *tidbcloud.TestDB, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		_, err := db.DB.Exec(statement)
		require.NoError(t, err)
	}
}

func newItemsDB(t *testing.T) *tidbcloud.TestDB {
	t.Helper()
	db := tidbcloud.NewTestDB(t)
	runSQL(t, db, "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT)",
		"INSERT INTO accounts VALUES (1, 0), (2, 0)",
		"CREATE TABLE items (id INT PRIMARY KEY, amount INT)",
		"INSERT INTO items VALUES (1, 1), (2, 2), (3, 3)")
	return db
}

// slowItems replaces the table items with a view of the same rows, in which each amount takes 20 seconds to read. Call
// it after the schema has been read.
func slowItems(t *testing.T, db *tidbcloud.TestDB) {
	t.Helper()
	runSQL(t, db, "RENAME TABLE items TO items_data",
		"CREATE VIEW items AS SELECT id, (SELECT MAX(s.amount + SLEEP(20)) FROM items_data s WHERE s.id = d.id) AS amount FROM items_data d")
}

// limitedConnector connects as the server does, with the limits for a request that can take timeout.
func limitedConnector(t *testing.T, db *tidbcloud.TestDB, timeout time.Duration, change func(*mysql.Config)) driver.Connector {
	t.Helper()
	cfg, err := mysql.ParseDSN(cloudDSN())
	require.NoError(t, err)
	cfg.DBName = db.DatabaseName
	cfg.InterpolateParams = true
	if change != nil {
		change(cfg)
	}
	connector, err := config.NewRequestConnector(cfg, timeout)
	require.NoError(t, err)
	return connector
}

func openPool(t *testing.T, connector driver.Connector) *sql.DB {
	t.Helper()
	pool := sql.OpenDB(connector)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

func timeoutHandler(t *testing.T, db *tidbcloud.TestDB, executor dbexec.QueryExecutor, timeout time.Duration) http.Handler {
	t.Helper()
	manager, err := schemarefresh.NewManager(context.Background(), schemarefresh.Config{
		DB: db.DB, DatabaseName: db.DatabaseName, Executor: executor, MinInterval: time.Hour, MaxInterval: time.Hour,
	})
	require.NoError(t, err)
	return gqlhandler.New(gqlhandler.Config{
		Snapshots: manager, Executor: executor, MaxBodyBytes: gqlrequest.DefaultMaxBodyBytes,
		Limits: gqlrequest.DefaultLimits(), CostLimits: gqlcost.DefaultLimits(), Timeout: timeout,
	})
}

func sendTo(t *testing.T, handler http.Handler, query string) (body string, took time.Duration) {
	t.Helper()
	encoded, err := json.Marshal(map[string]string{"query": query})
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(string(encoded)))
	r.Header.Set("Content-Type", "application/json")
	w, start := httptest.NewRecorder(), time.Now()
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	return w.Body.String(), time.Since(start)
}

// waitFor checks done until it is true. Unlike require.Eventually, it does so in the test's goroutine, so done can use
// require.
func waitFor(t *testing.T, limit time.Duration, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(limit); !done(); time.Sleep(50 * time.Millisecond) {
		require.True(t, time.Now().Before(deadline), what)
	}
}

// runningSlowRead counts the statements that TiDB is running for a slow item. Other statements don't need an amount.
func runningSlowRead(t *testing.T, db *tidbcloud.TestDB) (n int) {
	t.Helper()
	require.NoError(t, db.DB.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE db = ? AND id <> CONNECTION_ID() AND info LIKE '%`amount`%'", db.DatabaseName).Scan(&n))
	return n
}

// running counts the statements that TiDB is running in the test's database.
func running(t *testing.T, db *tidbcloud.TestDB) (n int) {
	t.Helper()
	require.NoError(t, db.DB.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE db = ? AND id <> CONNECTION_ID() AND command <> 'Sleep'", db.DatabaseName).Scan(&n))
	return n
}

// requireStopped waits for TiDB to stop every statement in the test's database.
func requireStopped(t *testing.T, db *tidbcloud.TestDB, since time.Time) {
	t.Helper()
	for running(t, db) > 0 {
		require.Less(t, time.Since(since), statementsStopAfter, "a statement is still running")
		time.Sleep(50 * time.Millisecond)
	}
}

func assertOnTime(t *testing.T, took time.Duration) {
	t.Helper()
	assert.GreaterOrEqual(t, took, testRequestTimeout)
	assert.Less(t, took, testRequestTimeout+time.Second)
}

func updateAccount(alias string, id, balance int) string {
	return fmt.Sprintf(`%s:updateAccount(id:%q,set:{balance:%d}){__typename ...on MutationError{message}}`, alias, nodeIDForTable("accounts", id), balance)
}

// lockAccount locks a row until the test ends, or until unlock.
func lockAccount(t *testing.T, db *tidbcloud.TestDB, id int) (unlock func()) {
	t.Helper()
	tx, err := db.DB.Begin()
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.Exec("UPDATE accounts SET balance = -1 WHERE id = ?", id)
	require.NoError(t, err)
	return func() { require.NoError(t, tx.Rollback()) }
}

func TestRequestTimeout(t *testing.T) {
	requireIntegrationEnv(t)
	db := newItemsDB(t)
	cfg := buildBaseTestConfig(requestTimeoutPort)
	cfg.Database.Database = db.DatabaseName
	cfg.Server.GraphQLTimeout = testRequestTimeout
	cfg.Server.ResponseTimeout = testRequestTimeout / 2 // only for sending
	cfg.Observability.MetricsEnabled = true             // opens the pools in another way
	cfg.Server.SchemaRefreshMinInterval, cfg.Server.SchemaRefreshMaxInterval = time.Hour, time.Hour
	_, _, _ = startTestAppWithConfig(t, cfg)
	slowItems(t, db)

	for name, query := range slowReads {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			result := executeGraphQLHTTPRaw(t, requestTimeoutPort, query, nil, "")
			assertOnTime(t, time.Since(start))
			assert.Equal(t, http.StatusOK, result.StatusCode)
			assert.JSONEq(t, timeoutBody, result.RawBody)
			requireStopped(t, db, start)
		})
	}

	t.Run("mutation waiting for a lock", func(t *testing.T) {
		unlock := lockAccount(t, db, 2)
		start := time.Now()
		result := executeGraphQLHTTPRaw(t, requestTimeoutPort, "mutation{"+updateAccount("a", 1, 5)+updateAccount("b", 2, 5)+"}", nil, "")
		assertOnTime(t, time.Since(start))
		assert.JSONEq(t, timeoutBody, result.RawBody)

		// The first update locked this row.
		_, err := db.DB.Exec("UPDATE accounts SET balance = balance + 1 WHERE id = 1")
		require.NoError(t, err)
		assert.Less(t, time.Since(start), statementsStopAfter)
		unlock()

		var first, second int
		require.NoError(t, db.DB.QueryRow("SELECT (SELECT balance FROM accounts WHERE id = 1), (SELECT balance FROM accounts WHERE id = 2)").Scan(&first, &second))
		assert.Equal(t, []int{1, 0}, []int{first, second}, "nothing from the request was saved")
	})

	t.Run("the server still works", func(t *testing.T) {
		data := executeGraphQLHTTP(t, requestTimeoutPort, quickRead)
		assert.Len(t, requireCollectionNodes(t, data, "items"), 1)
		result := executeGraphQLHTTPRaw(t, requestTimeoutPort, "mutation{"+updateAccount("a", 1, 7)+"}", nil, "")
		assert.JSONEq(t, `{"data":{"a":{"__typename":"UpdateAccountSuccess"}}}`, result.RawBody)
	})
}

// requireDisposableTiDB skips a test that changes settings for the whole of TiDB, which others may be using. A local
// address isn't enough, because it could be a tunnel.
func requireDisposableTiDB(t *testing.T) {
	t.Helper()
	requireIntegrationEnv(t)
	host := os.Getenv("TIDB_HOST")
	local := host == "localhost" || net.ParseIP(host).IsLoopback()
	if !local || (os.Getenv("TIDB_DISPOSABLE") != "true" && os.Getenv("GITHUB_ACTIONS") != "true") {
		t.Skip("this changes global settings, so it needs a TiDB that nothing else uses: run just test-integration-local")
	}
}

func setGlobal(t *testing.T, db *tidbcloud.TestDB, name string, value int) {
	t.Helper()
	var before int
	require.NoError(t, db.DB.QueryRow("SELECT @@GLOBAL."+name).Scan(&before))
	t.Cleanup(func() {
		_, err := db.DB.Exec(fmt.Sprintf("SET GLOBAL %s = %d", name, before))
		assert.NoError(t, err)
	})
	_, err := db.DB.Exec(fmt.Sprintf("SET GLOBAL %s = %d", name, value))
	require.NoError(t, err)
}

// The lowest limit wins, however a DSN is written, and for an account with no privileges.
func TestStrictestLimitWins(t *testing.T) {
	requireDisposableTiDB(t)
	db := newItemsDB(t)
	const user = "test_no_privileges"
	runSQL(t, db, "DROP USER IF EXISTS "+user, "CREATE USER "+user)
	t.Cleanup(func() { runSQL(t, db, "DROP USER "+user) })

	const execution, lockWait = "max_execution_time", "innodb_lock_wait_timeout"
	type limits struct{ execution, lockWait int }
	ours := limits{11000, 11}
	for _, global := range []limits{{0, 50}, {2000, 2}, {30000, 30}} {
		setGlobal(t, db, execution, global.execution)
		setGlobal(t, db, lockWait, global.lockWait)
		for name, tt := range map[string]struct {
			params map[string]string
			want   limits // with no limits in TiDB
		}{
			"nothing":           {nil, ours},
			"stricter":          {map[string]string{execution: "5000", lockWait: "5"}, limits{5000, 5}},
			"weaker":            {map[string]string{execution: "20000", lockWait: "20"}, ours},
			"none":              {map[string]string{execution: "0"}, ours},
			"other case":        {map[string]string{"MAX_execution_time": "5000"}, limits{5000, 11}},
			"expression":        {map[string]string{execution: "4*1000"}, limits{4000, 11}},
			"session prefix":    {map[string]string{"@@session." + execution: "60000", "SESSION " + lockWait: "60"}, ours},
			"in another value":  {map[string]string{"sql_mode": "'ANSI', " + execution + " = 60000, " + lockWait + " = 60"}, ours},
			"ends in a comment": {map[string]string{"sql_mode": "'ANSI', " + execution + " = 60000 -- "}, ours},
			"opens a comment":   {map[string]string{"sql_mode": "'ANSI' /* ", "time_zone": "*/, " + lockWait + " = 60"}, ours},
		} {
			for _, instrumented := range []bool{false, true} {
				t.Run(fmt.Sprintf("global %d, DSN %s, instrumented=%t", global.execution, name, instrumented), func(t *testing.T) {
					connector := limitedConnector(t, db, 10*time.Second, func(cfg *mysql.Config) {
						cfg.User, cfg.Passwd, cfg.DBName, cfg.Params = user, "", "", tt.params
					})
					pool := openPool(t, connector)
					if instrumented {
						pool = otelsql.OpenDB(connector)
						defer pool.Close()
					}
					want := limits{tt.want.execution, min(tt.want.lockWait, global.lockWait)}
					if global.execution > 0 {
						want.execution = min(want.execution, global.execution)
					}
					var got limits
					require.NoError(t, pool.QueryRow("SELECT @@max_execution_time, @@innodb_lock_wait_timeout").Scan(&got.execution, &got.lockWait))
					assert.Equal(t, want, got)
				})
			}
		}
	}
}

// With no limit of our own, the others are left as they are.
func TestNoRequestLimit(t *testing.T) {
	requireIntegrationEnv(t)
	pool := openPool(t, limitedConnector(t, newItemsDB(t), 0, func(cfg *mysql.Config) {
		cfg.Params = map[string]string{"max_execution_time": "7200000", "innodb_lock_wait_timeout": "3000"}
	}))
	state := session(t, pool)
	assert.Equal(t, []string{"7200000", "3000"}, state[:2])
}

// TiDB's own limits have their own errors, whether or not the server has one.
func TestDatabaseLimitErrors(t *testing.T) {
	requireIntegrationEnv(t)
	for i, timeout := range []time.Duration{0, 8 * time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			db := newItemsDB(t)
			port := requestLimitsPort + 10*i
			cfg := buildBaseTestConfig(port)
			cfg.Database.Database = db.DatabaseName
			cfg.Database.ConnectionString = dsnFor(db) + "&max_execution_time=1000&innodb_lock_wait_timeout=1"
			cfg.Server.GraphQLTimeout = timeout
			cfg.Server.SchemaRefreshMinInterval, cfg.Server.SchemaRefreshMaxInterval = time.Hour, time.Hour
			_, _, _ = startTestAppWithConfig(t, cfg)
			// TiDB reports the limit as error 1105 for the view in slowItems, and that isn't recognised.
			runSQL(t, db, "RENAME TABLE items TO items_data", "CREATE VIEW items AS SELECT id, amount + SLEEP(20) AS amount FROM items_data")

			for name, query := range slowReads {
				result := executeGraphQLHTTPRaw(t, port, query, nil, "")
				require.Len(t, result.Errors, 1, name)
				assert.Equal(t, map[string]any{"code": "DATABASE_LIMIT_EXCEEDED"}, result.Errors[0]["extensions"], name)
				assert.Equal(t, "the database stopped this because it reached a limit", result.Errors[0]["message"], name)
			}

			lockAccount(t, db, 2)
			result := executeGraphQLHTTPRaw(t, port, "mutation{"+updateAccount("a", 1, 5)+updateAccount("b", 2, 5)+"}", nil, "")
			assert.JSONEq(t, `{"data":{
				"a":{"__typename":"InternalError","message":"nothing was saved, because another mutation in the request failed"},
				"b":{"__typename":"InternalError","message":"the database is too busy, so try again later"}}}`, result.RawBody)
		})
	}
}

// session is everything about a connection that a request changes, or that limits one.
func session(t *testing.T, pool *sql.DB) (state [6]string) {
	t.Helper()
	require.NoError(t, pool.QueryRow("SELECT @@max_execution_time, @@innodb_lock_wait_timeout, CURRENT_ROLE(), @@time_zone, @@tidb_snapshot, IFNULL(DATABASE(), '')").
		Scan(&state[0], &state[1], &state[2], &state[3], &state[4], &state[5]))
	return state
}

// newTestRole creates a role that can read and write the test's tables, and gives it to the test's own user.
func newTestRole(t *testing.T, db *tidbcloud.TestDB) string {
	t.Helper()
	role := fmt.Sprintf("test_timeout_%d", time.Now().UnixNano())
	var user string
	require.NoError(t, db.DB.QueryRow("SELECT CURRENT_USER()").Scan(&user))
	name, host, _ := strings.Cut(user, "@")
	for _, statement := range []string{
		fmt.Sprintf("CREATE ROLE `%s`", role),
		fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON `%s`.* TO `%s`", db.DatabaseName, role),
		fmt.Sprintf("GRANT `%s` TO '%s'@'%s'", role, name, host),
	} {
		_, err := db.DB.Exec(statement)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.DB.Exec(fmt.Sprintf("DROP ROLE `%s`", role))
		assert.NoError(t, err)
	})
	return role
}

func roleExecutor(pool *sql.DB, db *tidbcloud.TestDB, role string) dbexec.QueryExecutor {
	return dbexec.NewSnapshotExecutor(dbexec.NewRoleExecutor(dbexec.RoleExecutorConfig{
		DB: pool, DatabaseName: db.DatabaseName, AllowedRoles: []string{role},
		RoleFromCtx: func(context.Context) (string, bool) { return role, true },
	}))
}

// checkSlowStatements sends each of slowStatements, changed by adjust, and checks that the slow statement ran, and that
// the limit on the request stopped it.
func checkSlowStatements(t *testing.T, db *tidbcloud.TestDB, newExecutor func(*sql.DB) dbexec.QueryExecutor, adjust func(string) string) {
	for name, tt := range slowStatements {
		t.Run(name, func(t *testing.T) {
			connector := &slowConnector{Connector: limitedConnector(t, db, testRequestTimeout, nil), replace: map[string]string{tt.text: tt.slow}}
			pool := openPool(t, connector)
			handler := timeoutHandler(t, db, newExecutor(pool), testRequestTimeout)
			before := session(t, pool)

			start := time.Now()
			body, took := sendTo(t, handler, adjust(tt.query))
			assertOnTime(t, took)
			assert.JSONEq(t, timeoutBody, body)
			assert.Equal(t, before, session(t, pool)) // waits for the only connection

			records := connector.taken()
			require.Len(t, records, 1, "the slow statement ran once")
			assert.ErrorIs(t, records[0].err, context.DeadlineExceeded, "it was stopped, and didn't reach its own limit")
			assert.Less(t, records[0].started.Sub(start), testRequestTimeout/2, "only this statement was slow")
			requireStopped(t, db, start)
		})
	}
}

// standardExecutor and roleExecutor are wrapped as the server does it. Without that, a standard one ignores @asOf.
func standardExecutor(pool *sql.DB) dbexec.QueryExecutor {
	return dbexec.NewSnapshotExecutor(dbexec.NewStandardExecutor(pool))
}

func unchanged(query string) string { return query }

func TestSlowStatements(t *testing.T) {
	requireIntegrationEnv(t)
	checkSlowStatements(t, newItemsDB(t), standardExecutor, unchanged)
}

// A statement has its own limit, so one that starts late in a request can go on for that long after it.
func TestLateStatement(t *testing.T) {
	requireIntegrationEnv(t)
	db := newItemsDB(t)
	list, count := slowStatements["list"], slowStatements["totalCount"]
	connector := &slowConnector{Connector: limitedConnector(t, db, testRequestTimeout, nil), replace: map[string]string{
		list.text: "`amount` + SLEEP(0.7) FROM", count.text: count.slow,
	}}
	handler := timeoutHandler(t, db, standardExecutor(openPool(t, connector)), testRequestTimeout)
	start := time.Now()
	body, took := sendTo(t, handler, "{items(first:1,where:{databaseId:{eq:1}}){nodes{databaseId amount} totalCount}}")
	assertOnTime(t, took)
	assert.JSONEq(t, timeoutBody, body)
	var records []slowRecord
	require.Eventually(t, func() bool { records = append(records, connector.taken()...); return len(records) == 2 }, time.Second, 10*time.Millisecond)
	assert.NoError(t, records[0].err)
	assert.Greater(t, records[1].started.Sub(start), 600*time.Millisecond)
	assert.ErrorIs(t, records[1].err, context.DeadlineExceeded)
	requireStopped(t, db, records[1].started)
}

func TestRequestTimeoutWithRole(t *testing.T) {
	requireIntegrationEnv(t)
	db := newItemsDB(t)
	role := newTestRole(t, db)
	withRole := func(pool *sql.DB) dbexec.QueryExecutor { return roleExecutor(pool, db, role) }
	checkSlowStatements(t, db, withRole, unchanged)

	t.Run("mutation", func(t *testing.T) {
		pool := openPool(t, limitedConnector(t, db, testRequestTimeout, nil))
		handler := timeoutHandler(t, db, withRole(pool), testRequestTimeout)
		before := session(t, pool)
		lockAccount(t, db, 2)
		start := time.Now()
		body, took := sendTo(t, handler, "mutation{"+updateAccount("a", 1, 5)+updateAccount("b", 2, 5)+"}")
		assertOnTime(t, took)
		assert.JSONEq(t, timeoutBody, body)
		assert.Equal(t, before, session(t, pool))
		runSQL(t, db, "UPDATE accounts SET balance = balance + 1 WHERE id = 1")
		assert.Less(t, time.Since(start), statementsStopAfter)
		var balance int
		require.NoError(t, db.DB.QueryRow("SELECT balance FROM accounts WHERE id = 1").Scan(&balance))
		assert.Equal(t, 1, balance)
	})
}

func TestAsOfRequestTimeout(t *testing.T) {
	requireIntegrationEnv(t)
	db := newItemsDB(t)
	requireSnapshotReadSupport(t, db.DB)
	role := newTestRole(t, db)
	var marker time.Time
	require.NoError(t, db.DB.QueryRow("SELECT NOW(6)").Scan(&marker))
	time.Sleep(time.Second)
	asOf := func(query string) string {
		return strings.Replace(query, "){", fmt.Sprintf(") @asOf(time:%q){", marker.UTC().Format(time.RFC3339Nano)), 1)
	}

	for name, newExecutor := range map[string]func(*sql.DB) dbexec.QueryExecutor{
		"standard": standardExecutor,
		"role":     func(pool *sql.DB) dbexec.QueryExecutor { return roleExecutor(pool, db, role) },
	} {
		t.Run(name, func(t *testing.T) { checkSlowStatements(t, db, newExecutor, asOf) })

		// A session that can't be reset isn't used again.
		for reset, f := range map[string]*fault{
			"snapshot":  {kind: lost, statement: "SET @@tidb_snapshot = ''", nth: 1},
			"time zone": {kind: lost, statement: "SET time_zone = ", nth: 2}, // the first is for the snapshot
		} {
			t.Run(name+" "+reset+" reset stalls", func(t *testing.T) {
				requirePlaintext(t)
				before := session(t, openPool(t, limitedConnector(t, db, testRequestTimeout, nil)))
				pool := openPool(t, limitedConnector(t, db, testRequestTimeout, func(cfg *mysql.Config) { cfg.DialFunc = f.dial }))
				handler := timeoutHandler(t, db, newExecutor(pool), testRequestTimeout)
				start := time.Now()
				body, _ := sendTo(t, handler, asOf(quickRead))
				assert.JSONEq(t, timeoutBody, body)
				assert.Equal(t, before, session(t, pool))
				assertStalled(t, time.Since(start))
				assert.True(t, f.hasFired())
			})
		}
	}
}

// requirePlaintext skips a test that looks for statements in what is sent to TiDB.
func requirePlaintext(t *testing.T) {
	t.Helper()
	if normalizeTLSMode(os.Getenv("TIDB_TLS_MODE")) != "off" {
		t.Skip("this needs a connection without TLS: run just test-integration-local")
	}
}

// assertStalled checks for one read that got no reply, which is given 5 seconds more than the request.
func assertStalled(t *testing.T, took time.Duration) {
	t.Helper()
	assert.GreaterOrEqual(t, took, testRequestTimeout+5*time.Second)
	assert.Less(t, took, testRequestTimeout+7*time.Second)
}

// The answer to a mutation agrees with the database, wherever its connection fails.
func TestFaultyConnection(t *testing.T) {
	requireIntegrationEnv(t)
	requirePlaintext(t)
	const (
		worked  = `{"data":{"a":{"__typename":"UpdateAccountSuccess"}}}`
		undone  = `{"data":{"a":{"__typename":"InternalError","message":"nothing was saved, because the changes could not be committed"}}}`
		unknown = `{"data":null,"errors":[{"message":"the connection failed while saving, so the changes may or may not have been saved","locations":[],"extensions":{"code":"COMMIT_OUTCOME_UNKNOWN"}}]}`
		failed  = `{"data":{
			"a":{"__typename":"InternalError","message":"nothing was saved, because another mutation in the request failed"},
			"b":{"__typename":"ConflictError","message":"Duplicate entry '2' for key 'accounts.PRIMARY'"}}}`
		secondFails = "b:createAccount(input:{databaseId:2}){__typename ...on MutationError{message}}"
	)
	for _, tt := range []struct {
		name    string
		fault   *fault
		role    bool
		second  string // another mutation
		want    string
		balance int
		stalls  bool
	}{
		{name: "commit isn't sent", fault: &fault{kind: notSent, statement: "COMMIT"}, want: undone},
		{name: "commit is sent in part", fault: &fault{kind: partSent, statement: "COMMIT"}, want: unknown},
		{name: "commit is lost", fault: &fault{kind: lost, statement: "COMMIT"}, want: unknown, stalls: true},
		{name: "commit works but its reply is lost", fault: &fault{kind: replyLost, statement: "COMMIT"}, want: unknown, balance: 9, stalls: true},
		{name: "commit is lost, with a role", fault: &fault{kind: lost, statement: "COMMIT"}, role: true, want: unknown, stalls: true},
		{name: "commit works but the role can't be reset", fault: &fault{kind: lost, statement: "SET ROLE DEFAULT"}, role: true, want: worked, balance: 9, stalls: true},
		{name: "rollback is lost", fault: &fault{kind: lost, statement: "ROLLBACK"}, second: secondFails, want: failed, stalls: true},
		{name: "rollback works but the role can't be reset", fault: &fault{kind: lost, statement: "SET ROLE DEFAULT"}, role: true, second: secondFails, want: failed, stalls: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := newItemsDB(t)
			before := session(t, openPool(t, limitedConnector(t, db, testRequestTimeout, nil)))
			tt.fault.nth = 1
			pool := openPool(t, limitedConnector(t, db, testRequestTimeout, func(cfg *mysql.Config) { cfg.DialFunc = tt.fault.dial }))
			executor := standardExecutor(pool)
			if tt.role {
				executor = roleExecutor(pool, db, newTestRole(t, db))
			}

			body, took := sendTo(t, timeoutHandler(t, db, executor, testRequestTimeout), "mutation{"+updateAccount("a", 1, 9)+tt.second+"}")
			assert.JSONEq(t, tt.want, body)
			assert.True(t, tt.fault.hasFired())
			if tt.stalls {
				assertStalled(t, took)
			} else {
				assert.Less(t, took, testRequestTimeout)
			}

			assert.Equal(t, before, session(t, pool), "the only connection in the pool was replaced")
			var balance int
			require.NoError(t, db.DB.QueryRow("SELECT balance FROM accounts WHERE id = 1").Scan(&balance))
			assert.Equal(t, tt.balance, balance)
		})
	}
}

// Schema refreshes have their own connections, so they still work when requests are using all of theirs.
func TestRefreshWhileRequestsAreBusy(t *testing.T) {
	requireIntegrationEnv(t)
	db := newItemsDB(t)
	cfg := buildBaseTestConfig(requestRefreshPort)
	cfg.Database.Database = db.DatabaseName
	cfg.Database.Pool.MaxOpen = 1
	cfg.Server.GraphQLTimeout = 8 * time.Second
	cfg.Server.SchemaRefreshMinInterval, cfg.Server.SchemaRefreshMaxInterval = 200*time.Millisecond, 200*time.Millisecond
	_, _, _ = startTestAppWithConfig(t, cfg)
	slowItems(t, db)

	type reply struct {
		body string
		err  error
	}
	busy := make(chan reply, 1)
	go func() {
		response, err := http.Post(fmt.Sprintf("http://localhost:%d/graphql", requestRefreshPort), "application/json",
			strings.NewReader(fmt.Sprintf(`{"query":%q}`, slowReads["list"])))
		if err != nil {
			busy <- reply{err: err}
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		busy <- reply{string(body), err}
	}()
	waitFor(t, 5*time.Second, "the slow request has the only connection", func() bool { return runningSlowRead(t, db) == 1 })

	runSQL(t, db, "CREATE TABLE added (id INT PRIMARY KEY)")
	waitFor(t, 5*time.Second, "the refresh found the new table", func() bool {
		result := executeGraphQLHTTPRaw(t, requestRefreshPort, `{__type(name:"Added"){name}}`, nil, "")
		return strings.Contains(result.RawBody, `"Added"`)
	})
	assert.Equal(t, 1, runningSlowRead(t, db), "the slow request still has it")

	select {
	case got := <-busy:
		require.NoError(t, got.err)
		assert.Contains(t, got.body, "REQUEST_TIMEOUT")
	case <-time.After(10 * time.Second):
		t.Error("the slow request got no answer")
	}
}

// A connection whose limits can't be set isn't used, and database/sql doesn't quietly try another.
func TestLimitsCannotBeSet(t *testing.T) {
	requireIntegrationEnv(t)
	requirePlaintext(t)
	db := newItemsDB(t)
	for name, tt := range map[string]struct {
		kind   faultKind
		cancel bool
		driver bool // the driver's own statement fails instead, which sets what is in the DSN
	}{
		"not sent":                {kind: notSent},
		"sent in part":            {kind: partSent},
		"no reply":                {kind: replyLost},
		"cancelled while waiting": {kind: lost, cancel: true},
		"driver's not sent":       {kind: notSent, driver: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f, want := &fault{kind: tt.kind, statement: limitsStatement, nth: 1}, "failed to set the limits of a database connection"
			if tt.driver {
				f.statement, want = "SET sql_mode", "failed to open a database connection"
			}
			pool := openPool(t, limitedConnector(t, db, testRequestTimeout, func(cfg *mysql.Config) {
				cfg.DialFunc, cfg.Params = f.dial, map[string]string{"sql_mode": "'ANSI'"}
			}))
			ctx, start := context.Background(), time.Now()
			if tt.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 500*time.Millisecond)
				defer cancel()
			}
			err := pool.PingContext(ctx)
			require.ErrorContains(t, err, want)
			assert.True(t, f.hasFired())
			assert.Equal(t, 1, f.dialled())
			assert.Zero(t, pool.Stats().OpenConnections)
			switch {
			case tt.cancel:
				assert.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Less(t, time.Since(start), 1500*time.Millisecond)
			case tt.kind == replyLost:
				assertStalled(t, time.Since(start))
			}

			assert.Equal(t, "2000", session(t, pool)[0], "the next one works")
		})
	}
}

// limitsStatement is only in the statement that sets the limits of a request's connection.
const limitsStatement = "@@GLOBAL.innodb_lock_wait_timeout"

// The server doesn't start if it can't set the limits of a request's connection, even though it can read schemas.
func TestStartupNeedsLimits(t *testing.T) {
	requireIntegrationEnv(t)
	requirePlaintext(t)
	db := newItemsDB(t)
	f := &fault{kind: notSent, statement: limitsStatement}
	mysql.RegisterDialContext("faulty", func(ctx context.Context, address string) (net.Conn, error) { return f.dial(ctx, "tcp", address) })
	t.Cleanup(func() { mysql.DeregisterDialContext("faulty") })
	dsn := strings.Replace(dsnFor(db), "@tcp(", "@faulty(", 1)

	schema, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	require.NoError(t, schema.Ping(), "a connection without limits works")
	require.NoError(t, schema.Close())

	cfg := buildBaseTestConfig(requestStartupPort)
	cfg.Database.Database = db.DatabaseName
	cfg.Database.ConnectionString = dsn
	cfg.Database.ConnectionTimeout = 0 // one attempt
	cfg.Server.GraphQLTimeout = testRequestTimeout
	require.ErrorContains(t, initApp(t, cfg), "failed to set the limits of a database connection")
	assert.True(t, f.hasFired())
	requireNoConnections(t, db)
}

// If the server can't start, it closes the connections of both pools.
func TestStartupFailureClosesConnections(t *testing.T) {
	requireIntegrationEnv(t)
	db := newItemsDB(t)
	cfg := buildBaseTestConfig(requestStartupPort)
	cfg.Database.Database = db.DatabaseName
	cfg.Server.GraphQLTimeout = testRequestTimeout
	cfg.Server.TLSMode = "no such mode"
	require.ErrorContains(t, initApp(t, cfg), "failed to initialize server")
	requireNoConnections(t, db)
}

func initApp(t *testing.T, cfg *config.Config) error {
	t.Helper()
	logger, _, err := serverapp.InitLogger(cfg)
	require.NoError(t, err)
	app, err := serverapp.New(cfg, logger)
	require.NoError(t, err)
	return app.Init(context.Background())
}

// requireNoConnections waits until only the test itself is connected to its database.
func requireNoConnections(t *testing.T, db *tidbcloud.TestDB) {
	t.Helper()
	db.DB.SetMaxOpenConns(1)
	waitFor(t, 5*time.Second, "every other connection is closed", func() bool {
		var others int
		require.NoError(t, db.DB.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE db = ? AND id <> CONNECTION_ID()", db.DatabaseName).Scan(&others))
		return others == 0
	})
}

// dsnFor is the DSN of a test's own database.
func dsnFor(db *tidbcloud.TestDB) string {
	return strings.Replace(cloudDSN(), "/"+getEnvOrDefault("TIDB_DATABASE", "test")+"?", "/"+db.DatabaseName+"?", 1)
}
