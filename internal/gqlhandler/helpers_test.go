package gqlhandler

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemanaming"
	"tidb-graphql/internal/schemarefresh"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/require"
)

// fakeDB answers every query with one row of ones, and counts what it is asked to do.
type fakeDB struct {
	mu       sync.Mutex
	counts   counts
	beginErr error

	// These act on transactions only.
	commitErr, rollbackErr error
	onCommit               func()
	onWrite                func(n int) error // n counts from 1
	onRead                 func(query string) error
	writes                 int
}

type counts struct {
	Begins    int `json:"begins,omitempty"`
	Commits   int `json:"commits,omitempty"`
	Rollbacks int `json:"rollbacks,omitempty"`
	Reads     int `json:"reads,omitempty"`  // including any that fail
	Writes    int `json:"writes,omitempty"` // in a transaction, including any that fail
	// LooseWrites are outside a transaction, which must never happen.
	LooseWrites int `json:"looseWrites,omitempty"`
}

func (f *fakeDB) add(counter *int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	*counter++
}

func (f *fakeDB) take() counts {
	f.mu.Lock()
	defer f.mu.Unlock()
	taken := f.counts
	f.counts = counts{}
	return taken
}

func (f *fakeDB) QueryContext(_ context.Context, query string, _ ...any) (dbexec.Rows, error) {
	f.add(&f.counts.Reads)
	return &oneRow{batch: strings.Contains(query, "-1 AS __pos"), totals: strings.Contains(query, "GROUP BY")}, nil
}

func (f *fakeDB) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	f.add(&f.counts.LooseWrites)
	return oneInserted{}, nil
}

func (f *fakeDB) BeginTx(context.Context) (dbexec.TxExecutor, error) {
	f.add(&f.counts.Begins)
	return fakeTx{f}, f.beginErr
}

// fakeTx is a transaction on a fakeDB.
type fakeTx struct{ *fakeDB }

func (f fakeTx) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	f.add(&f.writes)
	f.add(&f.counts.Writes)
	if f.onWrite != nil {
		if err := f.onWrite(f.writes); err != nil {
			return nil, err
		}
	}
	return oneInserted{}, nil
}

func (f fakeTx) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	rows, err := f.fakeDB.QueryContext(ctx, query, args...)
	if f.onRead != nil {
		if err := f.onRead(query); err != nil {
			return nil, err
		}
	}
	return rows, err
}

func (f fakeTx) Commit() error {
	defer f.add(&f.counts.Commits) // last, so that it's only counted once it has finished
	if f.onCommit != nil {
		f.onCommit()
	}
	return f.commitErr
}

func (f fakeTx) Rollback() error {
	f.add(&f.counts.Rollbacks)
	return f.rollbackErr
}

type oneInserted struct{}

func (oneInserted) LastInsertId() (int64, error) { return 1, nil }
func (oneInserted) RowsAffected() (int64, error) { return 1, nil }

// oneRow is a row of ones. In a batch, the position of its parent is 0: the last column of a page, and the first of totals.
type oneRow struct{ read, batch, totals bool }

func (r *oneRow) Next() bool {
	first := !r.read
	r.read = true
	return first
}

func (r *oneRow) Scan(dest ...any) error {
	for i, d := range dest {
		switch d := d.(type) {
		case *any:
			*d = int64(1)
			if r.batch && (r.totals && i == 0 || !r.totals && i == len(dest)-1) {
				*d = int64(0)
			}
		case *int64:
			*d = 1
		case *int:
			*d = 1
		case *sql.NullInt64:
			*d = sql.NullInt64{Int64: 1, Valid: true}
		case *sql.NullFloat64:
			*d = sql.NullFloat64{Float64: 1, Valid: true}
		default:
			return fmt.Errorf("can't scan into %T", d)
		}
	}
	return nil
}
func (r *oneRow) Err() error   { return nil }
func (r *oneRow) Close() error { return nil }

// companySchema is generated from two tables, companies and users.
func companySchema(t testing.TB, db dbexec.QueryExecutor) *graphql.Schema {
	t.Helper()
	return companySnapshot(t, db).schema
}

// companySnapshot is companySchema with the costs of its fields.
func companySnapshot(t testing.TB, db dbexec.QueryExecutor) *fixedSnapshot {
	t.Helper()
	primary := introspection.Index{Name: "PRIMARY", Unique: true, Columns: []string{"id"}}
	id := introspection.Column{Name: "id", DataType: "int", ColumnType: "int", IsPrimaryKey: true, IsAutoIncrement: true}
	dbSchema := &introspection.Schema{Tables: []introspection.Table{
		{Name: "companies", Columns: []introspection.Column{id, {Name: "size", DataType: "int", IsNullable: true}}, Indexes: []introspection.Index{primary}},
		{
			Name:        "users",
			Columns:     []introspection.Column{id, {Name: "company_id", DataType: "int", ColumnType: "int"}},
			Indexes:     []introspection.Index{primary, {Name: "company", Columns: []string{"company_id"}}},
			ForeignKeys: []introspection.ForeignKey{{ColumnName: "company_id", ReferencedTable: "companies", ReferencedColumn: "id", ConstraintName: "company"}},
		},
	}}
	namer := naming.New(naming.DefaultConfig(), nil)
	require.NoError(t, introspection.RebuildRelationshipsWithNamer(context.Background(), dbSchema, namer))
	schemanaming.Apply(dbSchema, namer)
	filters := schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}}
	r := resolver.NewResolver(db, dbSchema, 100, filters, naming.DefaultConfig())
	schema, err := r.BuildGraphQLSchema()
	require.NoError(t, err)
	return &fixedSnapshot{schema: &schema, costs: r.Costs(&schema)}
}

// fixedSnapshot always serves one schema.
type fixedSnapshot struct {
	schema *graphql.Schema
	costs  *gqlcost.Schema
}

func (f *fixedSnapshot) SelectSnapshot(context.Context) (schemarefresh.Selection, error) {
	return schemarefresh.Selection{Snapshot: &schemarefresh.Snapshot{Schema: f.schema, Costs: f.costs}, Role: "viewer", Fingerprint: "fp"}, nil
}

func testConfig(schema *graphql.Schema, db dbexec.QueryExecutor) Config {
	snapshot := &fixedSnapshot{schema: schema}
	if schema != nil {
		snapshot.costs = gqlcost.NewSchema(schema, nil)
	}
	return Config{
		Snapshots:    snapshot,
		Executor:     db,
		MaxBodyBytes: gqlrequest.DefaultMaxBodyBytes,
		Limits:       gqlrequest.DefaultLimits(),
	}
}

// request is one HTTP request to the endpoint.
type request struct {
	method      string // POST if empty
	url         url.Values
	contentType string
	accept      string
	body        string
}

func (r request) build() *http.Request {
	method, target := r.method, "/graphql"
	if method == "" {
		method = http.MethodPost
	}
	if len(r.url) > 0 {
		target += "?" + r.url.Encode()
	}
	req := httptest.NewRequest(method, target, strings.NewReader(r.body))
	if r.contentType != "" {
		req.Header.Set("Content-Type", r.contentType)
	}
	if r.accept != "" {
		req.Header.Set("Accept", r.accept)
	}
	return req
}

func send(h http.Handler, r request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r.build())
	return w
}

// jsonBody writes a JSON request. rest is any other members, such as `"variables":{}`.
func jsonBody(query string, rest ...string) string {
	encoded, err := json.Marshal(query)
	if err != nil {
		panic(err)
	}
	return "{" + strings.Join(append([]string{`"query":` + string(encoded)}, rest...), ",") + "}"
}

func asJSON(query string, rest ...string) request {
	return request{contentType: "application/json", body: jsonBody(query, rest...)}
}

func errorCode(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var response struct {
		Errors []struct {
			Extensions struct{ Code string }
		}
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response), w.Body.String())
	require.Len(t, response.Errors, 1)
	return response.Errors[0].Extensions.Code
}

func decode(t *testing.T, w *httptest.ResponseRecorder, into any) {
	t.Helper()
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), into), w.Body.String())
}
