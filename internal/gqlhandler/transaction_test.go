package gqlhandler

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/resolver"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mutationSchema has one mutation, run, that calls the given function. Like a generated one, it records a result unless
// there is an error.
func mutationSchema(t *testing.T, run graphql.FieldResolveFn) *graphql.Schema {
	t.Helper()
	return mutationSchemaOf(t, graphql.String, run)
}

func mutationSchemaOf(t *testing.T, of graphql.Output, run graphql.FieldResolveFn) *graphql.Schema {
	t.Helper()
	fields := graphql.Fields{"run": {Type: of, Resolve: func(p graphql.ResolveParams) (any, error) {
		result, err := run(p)
		if mutation := resolver.MutationContextFromContext(p.Context); mutation != nil && err == nil {
			mutation.RecordResult()
		}
		return result, err
	}}}
	schema, err := graphql.NewSchema(graphql.SchemaConfig{
		Query:    graphql.NewObject(graphql.ObjectConfig{Name: "Query", Fields: fields}),
		Mutation: graphql.NewObject(graphql.ObjectConfig{Name: "Mutation", Fields: fields}),
	})
	require.NoError(t, err)
	return &schema
}

func TestTransactionOutcomes(t *testing.T) {
	succeed := func(graphql.ResolveParams) (any, error) { return "done", nil }
	tests := []struct {
		name   string
		db     *fakeDB
		query  string
		run    graphql.FieldResolveFn
		status int
		body   string
		want   counts
	}{
		{"success", &fakeDB{}, "mutation{run}", succeed, 200, `{"data":{"run":"done"}}`, counts{Begins: 1, Commits: 1}},
		{"query", &fakeDB{}, "{run}", succeed, 200, `{"data":{"run":"done"}}`, counts{}},
		{
			"resolver returns an error", &fakeDB{}, "mutation{run}",
			func(graphql.ResolveParams) (any, error) { return nil, errors.New("oops") },
			200, `{"data":null,"errors":[{"message":"oops","locations":[{"line":1,"column":10}],"path":["run"]}]}`,
			counts{Begins: 1, Rollbacks: 1},
		},
		{
			"resolver panics", &fakeDB{}, "mutation{run}",
			func(graphql.ResolveParams) (any, error) { panic(errors.New("oops")) },
			200, `{"data":null,"errors":[{"message":"oops","locations":[{"line":1,"column":10}],"path":["run"]}]}`,
			counts{Begins: 1, Rollbacks: 1},
		},
		{"invalid", &fakeDB{}, "mutation{nope}", succeed, 422, `{"errors":[{"message":"Cannot query field \"nope\" on type \"Mutation\".","locations":[{"line":1,"column":10}]}]}`, counts{}},
		{"unknown operation", &fakeDB{}, "mutation A{run} mutation B{run}", succeed, 422, `{"errors":[{"message":"Must provide operation name if query contains multiple operations.","locations":[]}]}`, counts{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := send(New(testConfig(mutationSchema(t, tt.run), tt.db)), asJSON(tt.query))
			assert.Equal(t, tt.status, w.Code)
			assert.JSONEq(t, tt.body, w.Body.String())
			assert.Equal(t, tt.want, tt.db.take())
		})
	}

	// graphql-go checks the values of variables when it starts to run the operation.
	t.Run("wrong value for a variable", func(t *testing.T) {
		db, called := &fakeDB{}, false
		schema := mutationSchema(t, func(graphql.ResolveParams) (any, error) { called = true; return "", nil })
		w := send(New(testConfig(schema, db)), asJSON("mutation($v:Boolean!){run @include(if:$v)}", `"variables":{}`))
		assert.Equal(t, 422, w.Code)
		assert.Contains(t, w.Body.String(), "$v")
		assert.Equal(t, counts{Begins: 1, Rollbacks: 1}, db.take())
		assert.False(t, called)
	})

	t.Run("transaction can't start", func(t *testing.T) {
		db := &fakeDB{beginErr: errors.New("oops")}
		called := false
		w := send(New(testConfig(mutationSchema(t, func(graphql.ResolveParams) (any, error) { called = true; return "", nil }), db)), asJSON("mutation{run}"))
		assert.Equal(t, 500, w.Code)
		assert.Equal(t, "failed to start transaction\n", w.Body.String())
		assert.False(t, called)
	})

	t.Run("no executor", func(t *testing.T) {
		config := testConfig(companySchema(t, &fakeDB{}), nil)
		config.Executor = nil
		w := send(New(config), asJSON("mutation{createCompany(input:{size:1}){...on InternalError{message}}}"))
		assert.Contains(t, w.Body.String(), "mutation transaction not available")
	})

	// JSON has no way to write infinity.
	infinite := func(serialize func() any) *graphql.Scalar {
		return graphql.NewScalar(graphql.ScalarConfig{Name: "Infinite", Serialize: func(any) any { return serialize() }})
	}

	t.Run("result can't be encoded", func(t *testing.T) {
		db := &fakeDB{}
		schema := mutationSchemaOf(t, infinite(func() any { return math.Inf(1) }), succeed)
		w := send(New(testConfig(schema, db)), asJSON("mutation{run}"))
		assert.Equal(t, 500, w.Code)
		assert.Equal(t, "failed to encode the response\n", w.Body.String())
		assert.Equal(t, counts{Begins: 1, Rollbacks: 1}, db.take())
	})

	t.Run("answer to a refused commit can't be encoded", func(t *testing.T) {
		db, runs := &fakeDB{commitErr: driver.ErrBadConn}, 0
		schema := mutationSchemaOf(t, infinite(func() any {
			if runs++; runs > 1 {
				return math.Inf(1)
			}
			return 1
		}), succeed)
		w := send(New(testConfig(schema, db)), asJSON("mutation{run}"))
		assert.Equal(t, 500, w.Code)
		assert.Equal(t, "failed to encode the response\n", w.Body.String())
		assert.Equal(t, counts{Begins: 1, Commits: 1}, db.take())
	})

	t.Run("second run has an error", func(t *testing.T) {
		db := &fakeDB{commitErr: driver.ErrBadConn}
		schema := mutationSchema(t, func(p graphql.ResolveParams) (any, error) {
			if resolver.MutationContextFromContext(p.Context).IsUndone() {
				return nil, errors.New("oops")
			}
			return "done", nil
		})
		w := send(New(testConfig(schema, db)), asJSON("mutation{run}"))
		assert.Equal(t, 200, w.Code)
		assert.JSONEq(t, `{"data":null,"errors":[{"message":"oops","locations":[{"line":1,"column":10}],"path":["run"]}]}`, w.Body.String())
		assert.Equal(t, counts{Begins: 1, Commits: 1}, db.take())
	})

	t.Run("panic before the commit", func(t *testing.T) {
		db := &fakeDB{}
		h := New(testConfig(mutationSchemaOf(t, infinite(func() any { return actsAsJSON(func() { panic("can't encode") }) }), succeed), db))
		assert.PanicsWithValue(t, "can't encode", func() { send(h, asJSON("mutation{run}")) })
		assert.Equal(t, counts{Begins: 1, Rollbacks: 1}, db.take())
	})

	t.Run("cancelled just before the commit", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		db, w := &fakeDB{}, httptest.NewRecorder()
		schema := mutationSchemaOf(t, infinite(func() any { return actsAsJSON(cancel) }), succeed)
		New(testConfig(schema, db)).ServeHTTP(w, asJSON("mutation{run}").build().WithContext(ctx))
		assert.JSONEq(t, `{"data":null,"errors":[{"message":"context canceled","locations":[]}]}`, w.Body.String())
		assert.Equal(t, counts{Begins: 1, Rollbacks: 1}, db.take())
	})

	t.Run("panic while responding", func(t *testing.T) {
		db := &fakeDB{}
		h := New(testConfig(mutationSchema(t, succeed), db))
		assert.PanicsWithValue(t, "broken connection", func() {
			h.ServeHTTP(brokenWriter{httptest.NewRecorder()}, asJSON("mutation{run}").build())
		})
		assert.Equal(t, counts{Begins: 1, Commits: 1}, db.take(), "it was saved before it was sent")
	})
}

// actsAsJSON is called when it is encoded.
type actsAsJSON func()

func (f actsAsJSON) MarshalJSON() ([]byte, error) { f(); return []byte("1"), nil }

type brokenWriter struct{ http.ResponseWriter }

func (brokenWriter) Write([]byte) (int, error) { panic("broken connection") }

// graphql-go responds as soon as a request is cancelled, while the resolver is still running.
func TestCancelledMutation(t *testing.T) {
	conn, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	mock.ExpectBegin()
	mock.ExpectRollback()

	ctx, cancel := context.WithCancel(context.Background())
	responded, lateWrite := make(chan struct{}), make(chan error, 1)
	schema := mutationSchema(t, func(p graphql.ResolveParams) (any, error) {
		cancel()
		<-responded
		_, err := resolver.MutationContextFromContext(p.Context).Tx().ExecContext(context.Background(), "INSERT")
		lateWrite <- err
		return "done", nil
	})
	w := httptest.NewRecorder()
	New(testConfig(schema, dbexec.NewStandardExecutor(conn))).ServeHTTP(w, asJSON("mutation{run}").build().WithContext(ctx))
	close(responded)

	assert.Equal(t, 200, w.Code, "part of it might have run")
	assert.JSONEq(t, `{"data":null,"errors":[{"message":"context canceled","locations":[]}]}`, w.Body.String())
	assert.ErrorIs(t, <-lateWrite, sql.ErrTxDone)
	assert.NoError(t, mock.ExpectationsWereMet())
}
