//go:build integration
// +build integration

package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlhandler"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMutationOutcomes sends mutations to the HTTP handler and checks that the answer agrees with the tables.
func TestMutationOutcomes(t *testing.T) {
	requireIntegrationEnv(t)

	testDB := tidbcloud.NewTestDB(t)
	testDB.LoadSchema(t, "../fixtures/mutation_schema.sql")
	testDB.LoadFixtures(t, "../fixtures/mutation_seed.sql")

	executor := &outcomeExecutor{StandardExecutor: dbexec.NewStandardExecutor(testDB.DB), db: testDB.DB}
	manager, err := schemarefresh.NewManager(context.Background(), schemarefresh.Config{
		DB: testDB.DB, DatabaseName: testDB.DatabaseName, Executor: executor,
		MinInterval: time.Minute, MaxInterval: 5 * time.Minute,
	})
	require.NoError(t, err)
	handler := gqlhandler.New(gqlhandler.Config{
		Snapshots: manager, Executor: executor, MaxBodyBytes: gqlrequest.DefaultMaxBodyBytes,
		Limits: gqlrequest.DefaultLimits(), CostLimits: gqlcost.DefaultLimits(),
	})

	send := func(t *testing.T, query string) string {
		t.Helper()
		body, err := json.Marshal(map[string]string{"query": query})
		require.NoError(t, err)
		r := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(string(body)))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		return w.Body.String()
	}
	count := func(t *testing.T, query string, args ...any) (n int) {
		t.Helper()
		require.NoError(t, testDB.DB.QueryRow(query, args...).Scan(&n))
		return n
	}

	t.Run("works", func(t *testing.T) {
		body := send(t, `mutation{createCategory(input:{name:"Works"}){__typename}}`)
		assert.JSONEq(t, `{"data":{"createCategory":{"__typename":"CreateCategorySuccess"}}}`, body)
		assert.Equal(t, 1, count(t, "SELECT COUNT(*) FROM categories WHERE name = 'Works'"))
	})

	t.Run("one of two fails", func(t *testing.T) {
		const result = "{__typename ...on MutationError{message}}"
		body := send(t, `mutation{a:createCategory(input:{name:"Mixed"})`+result+` b:createCategory(input:{name:"Books"}){__typename}}`)
		assert.JSONEq(t, `{"data":{"a":{"__typename":"InternalError","message":"nothing was saved, because another mutation in the request failed"},"b":{"__typename":"ConflictError"}}}`, body)
		assert.Zero(t, count(t, "SELECT COUNT(*) FROM categories WHERE name = 'Mixed'"))
	})

	t.Run("related row can't be read", func(t *testing.T) {
		executor.failRead = "`categories`"
		defer func() { executor.failRead = "" }()
		body := send(t, `mutation{createProduct(input:{categoryId:1,sku:"UNREAD",name:"Unread",price:"1.00"}){__typename ...on CreateProductSuccess{product{sku category{name}}}}}`)
		var response struct {
			Data   json.RawMessage
			Errors []struct{ Path []any }
		}
		require.NoError(t, json.Unmarshal([]byte(body), &response))
		assert.Equal(t, "null", string(response.Data), body)
		require.Len(t, response.Errors, 1, body)
		assert.Equal(t, []any{"createProduct", "product", "category"}, response.Errors[0].Path)
		assert.Zero(t, count(t, "SELECT COUNT(*) FROM products WHERE sku = 'UNREAD'"))
	})

	// In an optimistic transaction TiDB finds conflicting writes when it commits.
	t.Run("commit refused", func(t *testing.T) {
		executor.beforeCommit = func() {
			_, err := testDB.DB.Exec("UPDATE categories SET description = 'theirs' WHERE id = 1")
			assert.NoError(t, err)
		}
		defer func() { executor.beforeCommit = nil }()
		body := send(t, `mutation{updateCategory(id:"`+nodeIDForTable("categories", 1)+`",set:{description:"ours"}){__typename ...on MutationError{message}}}`)
		assert.JSONEq(t, `{"data":{"updateCategory":{"__typename":"InternalError","message":"nothing was saved, because the changes could not be committed"}}}`, body)
		assert.True(t, dbexec.NothingSaved(executor.commitErr), "%v", executor.commitErr)
		assert.Equal(t, 1, count(t, "SELECT COUNT(*) FROM categories WHERE id = 1 AND description = 'theirs'"))
	})
}

// outcomeExecutor can make a read or a commit in a mutation fail.
type outcomeExecutor struct {
	*dbexec.StandardExecutor
	db           *sql.DB
	failRead     string
	beforeCommit func() // also makes the transaction optimistic
	commitErr    error
}

func (e *outcomeExecutor) BeginTx(ctx context.Context) (dbexec.TxExecutor, error) {
	conn, err := e.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	mode := "pessimistic"
	if e.beforeCommit != nil {
		mode = "optimistic"
	}
	if _, err := conn.ExecContext(ctx, "SET tidb_txn_mode = ?", mode); err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	return &outcomeTx{Tx: tx, conn: conn, executor: e}, nil
}

type outcomeTx struct {
	*sql.Tx
	conn     *sql.Conn
	executor *outcomeExecutor
}

func (tx *outcomeTx) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	if fail := tx.executor.failRead; fail != "" && strings.Contains(query, fail) {
		return nil, errors.New("read failed")
	}
	return tx.Tx.QueryContext(ctx, query, args...)
}

func (tx *outcomeTx) Commit() error {
	defer func() { _ = tx.conn.Close() }()
	if tx.executor.beforeCommit != nil {
		tx.executor.beforeCommit()
	}
	tx.executor.commitErr = tx.Tx.Commit()
	return tx.executor.commitErr
}

func (tx *outcomeTx) Rollback() error {
	defer func() { _ = tx.conn.Close() }()
	return tx.Tx.Rollback()
}
