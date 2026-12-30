package gqlhandler

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemanaming"
	"tidb-graphql/internal/tablekey"

	"github.com/go-sql-driver/mysql"
	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	unknownOutcome = `{"data":null,"errors":[{"message":"the connection failed while saving, so the changes may or may not have been saved","locations":[],"extensions":{"code":"COMMIT_OUTCOME_UNKNOWN"}}]}`
)

var (
	errDuplicate = &mysql.MySQLError{Number: 1062, Message: "Duplicate entry"}
	errConflict  = &mysql.MySQLError{Number: 9007, Message: "Write conflict"}
	rolledBack   = counts{Begins: 1, Rollbacks: 1}
	committed    = counts{Begins: 1, Commits: 1}
)

// failWrite makes one of the writes in a transaction fail.
func failWrite(which int, err error) func(int) error {
	return func(n int) error {
		if n == which {
			return err
		}
		return nil
	}
}

// failRead makes every read whose SQL contains some text fail.
func failRead(text string) func(string) error {
	return func(query string) error {
		if strings.Contains(query, text) {
			return errors.New("read failed")
		}
		return nil
	}
}

// orderedWriter fails the test if anything is sent while a transaction is open.
type orderedWriter struct {
	http.ResponseWriter
	t  *testing.T
	db *fakeDB
}

func (w orderedWriter) check() {
	w.db.mu.Lock()
	defer w.db.mu.Unlock()
	assert.Equal(w.t, w.db.counts.Begins, w.db.counts.Commits+w.db.counts.Rollbacks, "sent before the transaction was finished")
}

func (w orderedWriter) WriteHeader(status int) { w.check(); w.ResponseWriter.WriteHeader(status) }
func (w orderedWriter) Write(b []byte) (int, error) {
	w.check()
	return w.ResponseWriter.Write(b)
}

// finished is only the counts that say how a transaction ended.
func finished(c counts) counts {
	return counts{Begins: c.Begins, Commits: c.Commits, Rollbacks: c.Rollbacks, LooseWrites: c.LooseWrites}
}

func TestMutationOutcomes(t *testing.T) {
	const (
		result = "{__typename ...on CreateCompanySuccess{company{size}} ...on MutationError{message}}"
		one    = "mutation{createCompany(input:{size:1})" + result + "}"
		two    = "mutation{a:createCompany(input:{size:1})" + result + " b:createCompany(input:{size:2})" + result + "}"
		saved  = `{"__typename":"CreateCompanySuccess","company":{"size":1}}`
		user   = "mutation{createUser(input:{companyId:1}){__typename ...on CreateUserSuccess{user{databaseId company{size}}}}}"
		list   = "mutation{createCompany(input:{size:1}){__typename ...on CreateCompanySuccess{company{size users{%s}}}}}"
	)
	typed := func(name, message string) string { return fmt.Sprintf(`{"__typename":%q,"message":%q}`, name, message) }
	conflict := typed("ConflictError", "Duplicate entry")
	undone := typed("InternalError", undoneByAnother)
	notCommitted := typed("InternalError", undoneByCommit)
	failed := func(message, path string, column int) string {
		return fmt.Sprintf(`{"data":null,"errors":[{"message":%q,"locations":[{"line":1,"column":%d}],"path":[%s]}]}`, message, column, path)
	}

	tests := []struct {
		name, query string
		db          *fakeDB
		body        string
		want        counts
	}{
		{"works", one, &fakeDB{}, `{"data":{"createCompany":` + saved + `}}`, committed},
		{"two work", two, &fakeDB{}, `{"data":{"a":` + saved + `,"b":` + saved + `}}`, committed},

		// Typed errors
		{"fails", one, &fakeDB{onWrite: failWrite(1, errDuplicate)}, `{"data":{"createCompany":` + conflict + `}}`, rolledBack},
		{"second of two fails", two, &fakeDB{onWrite: failWrite(2, errDuplicate)}, `{"data":{"a":` + undone + `,"b":` + conflict + `}}`, rolledBack},
		{"first of two fails", two, &fakeDB{onWrite: failWrite(1, errDuplicate)}, `{"data":{"a":` + conflict + `,"b":` + undone + `}}`, rolledBack},
		{"both fail", two, &fakeDB{onWrite: func(int) error { return errDuplicate }}, `{"data":{"a":` + conflict + `,"b":` + conflict + `}}`, rolledBack},
		{
			"fragments, variables and directives",
			"mutation($n:Int=1,$no:Boolean=false){__typename ...m c:createCompany(input:{size:$n})@include(if:$no)" + result + "} fragment m on Mutation{a:createCompany(input:{size:$n})" + result + " b:createCompany(input:{size:$n})" + result + "}",
			&fakeDB{onWrite: failWrite(2, errDuplicate)},
			`{"data":{"__typename":"Mutation","a":` + undone + `,"b":` + conflict + `}}`, rolledBack,
		},
		{
			"only the success type is selected", "mutation{a:createCompany(input:{size:1}){...on CreateCompanySuccess{company{size}}} b:createCompany(input:{size:1}){...on CreateCompanySuccess{company{size}}}}",
			&fakeDB{onWrite: failWrite(2, errDuplicate)}, `{"data":{"a":{},"b":{}}}`, rolledBack,
		},

		// Errors in the result
		{"related row can't be read", user, &fakeDB{onRead: failRead("FROM `companies`")}, failed("read failed", `"createUser","user","company"`, 93), rolledBack},
		{"related list can't be read", fmt.Sprintf(list, "nodes{databaseId}"), &fakeDB{onRead: failRead("FROM `users`")}, failed("read failed", `"createCompany","company","users"`, 91), rolledBack},
		{"related count can't be read", fmt.Sprintf(list, "totalCount"), &fakeDB{onRead: failRead("COUNT(")}, failed("read failed", `"createCompany","company","users","totalCount"`, 97), rolledBack},
		{
			"related row is denied", user,
			&fakeDB{onRead: func(query string) error {
				if strings.Contains(query, "FROM `companies`") {
					return &mysql.MySQLError{Number: 1142, Message: "SELECT command denied"}
				}
				return nil
			}},
			failed("access denied", `"createUser","user","company"`, 93), rolledBack,
		},
		{"panics before writing", one, &fakeDB{onWrite: func(int) error { panic(errors.New("oops")) }}, failed("oops", `"createCompany"`, 10), rolledBack},
		{
			"panics after writing", "mutation{createCompany(input:{size:1,usersCreate:[{}]}){__typename}}",
			&fakeDB{onWrite: func(n int) error {
				if n == 2 {
					panic(errors.New("oops"))
				}
				return nil
			}},
			failed("oops", `"createCompany"`, 10), rolledBack,
		},
		{
			"typed error and an error in the result",
			"mutation{a:createCompany(input:{size:1}){__typename} createUser(input:{companyId:1}){__typename ...on CreateUserSuccess{user{company{size}}}}}",
			&fakeDB{onWrite: failWrite(1, errDuplicate), onRead: failRead("FROM `companies`")},
			failed("read failed", `"createUser","user","company"`, 126), rolledBack,
		},

		// No mutation runs
		{"only __typename", "mutation{__typename}", &fakeDB{commitErr: errConflict}, `{"data":{"__typename":"Mutation"}}`, rolledBack},
		{"all skipped", "mutation{createCompany(input:{size:1})@skip(if:true){__typename}}", &fakeDB{commitErr: errConflict}, `{"data":{}}`, rolledBack},

		// Commit
		{"commit refused", two, &fakeDB{commitErr: errConflict}, `{"data":{"a":` + notCommitted + `,"b":` + notCommitted + `}}`, committed},
		{"commit refused, wrapped", one, &fakeDB{commitErr: fmt.Errorf("commit: %w", errConflict)}, `{"data":{"createCompany":` + notCommitted + `}}`, committed},
		{"commit not sent", one, &fakeDB{commitErr: driver.ErrBadConn}, `{"data":{"createCompany":` + notCommitted + `}}`, committed},
		{"already finished", one, &fakeDB{commitErr: sql.ErrTxDone}, `{"data":{"createCompany":` + notCommitted + `}}`, committed},
		{"connection lost", one, &fakeDB{commitErr: mysql.ErrInvalidConn}, unknownOutcome, committed},
		{"connection lost, wrapped", one, &fakeDB{commitErr: fmt.Errorf("commit: %w", mysql.ErrInvalidConn)}, unknownOutcome, committed},
		{"commit timed out", one, &fakeDB{commitErr: &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}}, unknownOutcome, committed},
		{"commit error isn't recognised", one, &fakeDB{commitErr: errors.New("oops")}, unknownOutcome, committed},

		// Rollback
		{"rollback fails", one, &fakeDB{onWrite: failWrite(1, errDuplicate), rollbackErr: mysql.ErrInvalidConn}, `{"data":{"createCompany":` + conflict + `}}`, rolledBack},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for accept, mediaType := range map[string]string{"": "application/json", "application/graphql-response+json": "application/graphql-response+json"} {
				tt.db.writes = 0
				r := asJSON(tt.query)
				r.accept = accept
				w := httptest.NewRecorder()
				New(testConfig(companySchema(t, tt.db), tt.db)).ServeHTTP(orderedWriter{w, t, tt.db}, r.build())
				assert.Equal(t, 200, w.Code)
				assert.Equal(t, mediaType+"; charset=utf-8", w.Header().Get("Content-Type"))
				assert.JSONEq(t, tt.body, w.Body.String())
				assert.Equal(t, tt.want, finished(tt.db.take()))
			}
		})
	}
}

// Deleting a row that doesn't exist isn't a failure, so it doesn't undo anything else.
func TestNotFoundIsNotAFailure(t *testing.T) {
	const query = "mutation{a:createCompany(input:{size:1}){__typename} b:deleteCompany(id:%q){__typename ...on MutationError{message}}}"
	db := &noneDeleted{&fakeDB{}}
	schema := companySchema(t, db)
	id := struct {
		Data struct {
			Company struct{ Company struct{ ID string } }
		}
	}{}
	decode(t, send(New(testConfig(schema, db)), asJSON("mutation{company:createCompany(input:{size:1}){...on CreateCompanySuccess{company{id}}}}")), &id)
	db.take()

	w := send(New(testConfig(schema, db)), asJSON(fmt.Sprintf(query, id.Data.Company.Company.ID)))
	assert.JSONEq(t, `{"data":{"a":{"__typename":"CreateCompanySuccess"},"b":{"__typename":"NotFoundError","message":"row not found"}}}`, w.Body.String())
	assert.Equal(t, committed, finished(db.take()))

	db.onWrite, db.writes = failWrite(1, errDuplicate), 0
	w = send(New(testConfig(schema, db)), asJSON(fmt.Sprintf(query, id.Data.Company.Company.ID)))
	assert.JSONEq(t, `{"data":{"a":{"__typename":"ConflictError"},"b":{"__typename":"InternalError","message":"`+undoneByAnother+`"}}}`, w.Body.String())
	assert.Equal(t, rolledBack, finished(db.take()))
}

// noneDeleted is a fakeDB in which no row matches a DELETE.
type noneDeleted struct{ *fakeDB }

func (n *noneDeleted) BeginTx(ctx context.Context) (dbexec.TxExecutor, error) {
	tx, err := n.fakeDB.BeginTx(ctx)
	return noneDeletedTx{tx}, err
}

type noneDeletedTx struct{ dbexec.TxExecutor }

func (n noneDeletedTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	result, err := n.TxExecutor.ExecContext(ctx, query, args...)
	if err == nil && strings.HasPrefix(query, "DELETE") {
		return driver.RowsAffected(0), nil
	}
	return result, err
}

// The answer to a mutation that was undone comes from running the operation again, which must not touch the database.
func TestUndoneMutationsUseNoStatements(t *testing.T) {
	const result = "{__typename ...on CreateCompanySuccess{company{size users{nodes{databaseId}}}}}"
	for _, query := range []string{
		"mutation{a:createCompany(input:{size:1})" + result + "}",
		"mutation{a:createCompany(input:{size:1})" + result + " b:createCompany(input:{size:1})" + result + "}",
	} {
		var fromAnswer bool // set once the transaction has ended
		db := &fakeDB{commitErr: errConflict}
		db.onCommit = func() { fromAnswer = true }
		check := func() error {
			assert.False(t, fromAnswer, "a statement after the transaction ended")
			return nil
		}
		db.onWrite = func(int) error { return check() }
		db.onRead = func(string) error { return check() }
		schema := companySchema(t, db)
		send(New(testConfig(schema, db)), asJSON(query))
		refused := db.take()

		db.commitErr, db.onCommit, fromAnswer = nil, nil, false
		send(New(testConfig(schema, db)), asJSON(query))
		assert.Equal(t, db.take(), refused, "the same statements as when it works")
		assert.Positive(t, refused.Writes)
		assert.Positive(t, refused.Reads)
	}
}

// afterCreate calls a function each time that createCompany has finished and recorded its outcome.
func afterCreate(schema *graphql.Schema, then func()) *graphql.Schema {
	field := schema.MutationType().Fields()["createCompany"]
	resolve := field.Resolve
	field.Resolve = func(p graphql.ResolveParams) (any, error) {
		defer then()
		return resolve(p)
	}
	return schema
}

// A cancelled request saves nothing if the commit hasn't started. After that, only the commit's own outcome counts.
func TestCancelledBeforeOrDuringCommit(t *testing.T) {
	const (
		query     = "mutation{createCompany(input:{size:1}){__typename}}"
		cancelled = `{"data":null,"errors":[{"message":"context canceled","locations":[]}]}`
	)
	for _, tt := range []struct {
		name string
		db   func(cancel func()) *fakeDB
		body string
		want counts
	}{
		{"during its last read", func(cancel func()) *fakeDB { return &fakeDB{onRead: func(string) error { cancel(); return nil }} }, cancelled, rolledBack},
		{"with a typed error", func(cancel func()) *fakeDB {
			return &fakeDB{onWrite: func(int) error { cancel(); return errDuplicate }}
		}, cancelled, rolledBack},
		{"during a commit that works", func(cancel func()) *fakeDB { return &fakeDB{onCommit: cancel} }, `{"data":{"createCompany":{"__typename":"CreateCompanySuccess"}}}`, committed},
		{"during a commit that is refused", func(cancel func()) *fakeDB { return &fakeDB{onCommit: cancel, commitErr: context.Canceled} }, cancelled, committed},
		{"during a commit that is lost", func(cancel func()) *fakeDB { return &fakeDB{onCommit: cancel, commitErr: mysql.ErrInvalidConn} }, unknownOutcome, committed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			db := tt.db(cancel)
			w := httptest.NewRecorder()
			New(testConfig(companySchema(t, db), db)).ServeHTTP(orderedWriter{w, t, db}, asJSON(query).build().WithContext(ctx))
			assert.Equal(t, 200, w.Code)
			assert.JSONEq(t, tt.body, w.Body.String())
			assert.Equal(t, tt.want, finished(db.take()))
		})
	}
}

// The second run isn't checked against the limits again, and doesn't need to be: it is the same operation.
func TestUndoneMutationAtTheLimit(t *testing.T) {
	const query = "mutation{createCompany(input:{size:1}){__typename ...on CreateCompanySuccess{company{size}}}}"
	db := &fakeDB{commitErr: errConflict}
	config := testConfig(companySchema(t, db), db)
	config.Snapshots = companySnapshot(t, db)
	for complexity := 1; ; complexity++ {
		require.Less(t, complexity, 10)
		config.CostLimits = gqlcost.Limits{MaxComplexity: complexity}
		if w := send(New(config), asJSON(query)); w.Code == 200 {
			assert.JSONEq(t, `{"data":{"createCompany":{"__typename":"InternalError"}}}`, w.Body.String())
			return
		}
	}
}

func TestCancelledAfterMutation(t *testing.T) {
	for name, onWrite := range map[string]func(int) error{"worked": nil, "failed": failWrite(1, errDuplicate)} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			db, w := &fakeDB{onWrite: onWrite}, httptest.NewRecorder()
			schema := afterCreate(companySchema(t, db), cancel)
			New(testConfig(schema, db)).ServeHTTP(orderedWriter{w, t, db}, asJSON("mutation{createCompany(input:{size:1}){__typename}}").build().WithContext(ctx))
			assert.JSONEq(t, `{"data":null,"errors":[{"message":"context canceled","locations":[]}]}`, w.Body.String())
			assert.Equal(t, rolledBack, finished(db.take()))
		})
	}
}

// A mutation that fails after its request was cancelled can't change the answer. The race detector checks the rest.
func TestLateFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	responded, recorded := make(chan struct{}), make(chan struct{})
	db := &fakeDB{onWrite: func(int) error {
		cancel()
		<-responded
		return errDuplicate
	}}
	w := httptest.NewRecorder()
	schema := afterCreate(companySchema(t, db), func() { close(recorded) })
	New(testConfig(schema, db)).ServeHTTP(w, asJSON("mutation{createCompany(input:{size:1}){__typename}}").build().WithContext(ctx))
	close(responded)
	<-recorded
	assert.JSONEq(t, `{"data":null,"errors":[{"message":"context canceled","locations":[]}]}`, w.Body.String())
	assert.Equal(t, rolledBack, finished(db.take()))
}

// The path of a mutation in a namespace has another level, so two can have the same alias.
func TestUndoneMutationsInNamespaces(t *testing.T) {
	namespaces := map[string]string{"shop_db": "shop", "auth_db": "auth"}
	dbSchema := &introspection.Schema{}
	for database := range namespaces {
		dbSchema.Tables = append(dbSchema.Tables, introspection.Table{
			Name: "companies", Key: tablekey.TableKey{Database: database, Table: "companies"},
			Columns: []introspection.Column{{Name: "id", DataType: "int", IsPrimaryKey: true, IsAutoIncrement: true}, {Name: "size", DataType: "int", IsNullable: true}},
			Indexes: []introspection.Index{{Name: "PRIMARY", Unique: true, Columns: []string{"id"}}},
		})
	}
	schemanaming.ApplyWithNamespaces(dbSchema, naming.Default(), namespaces, nil)
	db := &fakeDB{onWrite: failWrite(2, errDuplicate)}
	schema, err := resolver.NewResolverWithConfig(db, dbSchema, 100, resolver.ResolverConfig{
		Filters:      schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}},
		NamespaceMap: namespaces, NamespacedRoot: true, Naming: naming.DefaultConfig(),
	}).BuildGraphQLSchema()
	require.NoError(t, err)

	w := send(New(testConfig(&schema, db)), asJSON("mutation{shop{a:createShop_Company(input:{size:1}){__typename}} auth{a:createAuth_Company(input:{size:1}){__typename}}}"))
	assert.JSONEq(t, `{"data":{"shop":{"a":{"__typename":"InternalError"}},"auth":{"a":{"__typename":"ConflictError"}}}}`, w.Body.String())
	assert.Equal(t, rolledBack, finished(db.take()))
}

// A commit that doesn't work is an error in the metrics, even if the answer has no errors.
func TestFailedCommitMetrics(t *testing.T) {
	const query = "mutation{createCompany(input:{size:1}){__typename}}"
	db := &fakeDB{}
	config := testConfig(companySchema(t, db), db)
	metrics, reader := recordMetrics(t)
	config.Metrics = metrics
	h := New(config)

	want := map[string]int64{}
	for _, tt := range []struct {
		name string
		db   *fakeDB
		key  string
	}{
		{"works", &fakeDB{}, "mutation"},
		{"typed error", &fakeDB{onWrite: failWrite(1, errDuplicate)}, "mutation"},
		{"commit refused", &fakeDB{commitErr: errConflict}, "mutation with errors"},
		{"commit unknown", &fakeDB{commitErr: mysql.ErrInvalidConn}, "mutation with errors"},
	} {
		db.onWrite, db.commitErr, db.writes = tt.db.onWrite, tt.db.commitErr, 0
		send(h, asJSON(query))
		want[tt.key]++
		assert.Equal(t, want, countRequests(t, reader), tt.name)
	}
}

// The database's own errors are only logged.
func TestCommitErrorsAreLogged(t *testing.T) {
	const query = "mutation{createCompany(input:{size:1}){__typename}}"
	for name, tt := range map[string]struct {
		db   *fakeDB
		want []string
		body string
	}{
		"refused": {&fakeDB{commitErr: errConflict}, []string{"Write conflict", `"outcome_known":true`}, "InternalError"},
		"unknown": {&fakeDB{commitErr: mysql.ErrInvalidConn}, []string{"invalid connection", `"outcome_known":false`}, "COMMIT_OUTCOME_UNKNOWN"},
		// The reset's error must not be taken for the commit's.
		"unknown, and reset refused": {
			&fakeDB{commitErr: &dbexec.CleanupError{Tx: mysql.ErrInvalidConn, Reset: errConflict}},
			[]string{"Write conflict", "invalid connection", `"outcome_known":false`}, "COMMIT_OUTCOME_UNKNOWN",
		},
		"only reset refused": {&fakeDB{commitErr: &dbexec.CleanupError{Reset: errConflict}}, []string{"failed to reset the session", "Write conflict"}, "CreateCompanySuccess"},
		"rollback fails":     {&fakeDB{onWrite: failWrite(1, errDuplicate), rollbackErr: mysql.ErrInvalidConn}, []string{"failed to roll back", "invalid connection"}, "ConflictError"},
		"only reset refused after a rollback": {
			&fakeDB{onWrite: failWrite(1, errDuplicate), rollbackErr: &dbexec.CleanupError{Reset: errConflict}},
			[]string{"failed to reset the session", "Write conflict"}, "ConflictError",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			r := asJSON(query).build()
			r = r.WithContext(logging.WithLogger(r.Context(), &logging.Logger{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}))
			w := httptest.NewRecorder()
			New(testConfig(companySchema(t, tt.db), tt.db)).ServeHTTP(w, r)
			for _, want := range tt.want {
				assert.Contains(t, logs.String(), want)
				assert.NotContains(t, w.Body.String(), want)
			}
			assert.Contains(t, w.Body.String(), tt.body)
		})
	}
}
