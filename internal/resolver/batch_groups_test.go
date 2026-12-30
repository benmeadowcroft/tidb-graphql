package resolver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/schemafilter"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// answeringExecutor answers each statement with a function and counts them.
type answeringExecutor struct {
	fakeExecutor
	answer func(statement int, sql string, args []any) ([][]any, error)
}

func (e *answeringExecutor) QueryContext(_ context.Context, sql string, args ...any) (dbexec.Rows, error) {
	e.calls++
	e.args = append(e.args, args)
	rows, err := e.answer(e.calls, sql, args)
	if err != nil {
		return nil, err
	}
	return &fakeRows{rows: rows}, nil
}

// relationCase calls one of the four batched relationship types for a parent whose key is id.
type relationCase struct {
	name string
	// windowArgs is how many arguments follow the parent values.
	windowArgs int
	// row is the i-th related row of a parent, before adding the chunk position.
	row func(parent, i int) []any
	// columns are the GraphQL names of the values in row.
	columns []string
	resolve func(r *Resolver, ctx context.Context, source map[string]interface{}, id int) (map[string]interface{}, bool, error)
}

func relationCases() []relationCase {
	companies := introspection.Table{Name: "companies", Columns: []introspection.Column{{Name: "id", DataType: "int", ColumnType: "int", IsPrimaryKey: true}}}
	users := introspection.Table{Name: "users", Columns: []introspection.Column{{Name: "id", DataType: "int", ColumnType: "int", IsPrimaryKey: true}, {Name: "company_id", DataType: "int", ColumnType: "int"}}}
	params := func(ctx context.Context, source map[string]interface{}, name string, first int, selections ...ast.Selection) graphql.ResolveParams {
		field := &ast.Field{Name: &ast.Name{Value: name}, SelectionSet: &ast.SelectionSet{Selections: selections}}
		p := graphql.ResolveParams{Source: source, Context: ctx, Info: graphql.ResolveInfo{FieldName: name, FieldASTs: []*ast.Field{field}}}
		if first > 0 {
			p.Args = map[string]interface{}{"first": first}
		}
		return p
	}
	selectField := func(name string, selections ...ast.Selection) ast.Selection {
		return &ast.Field{Name: &ast.Name{Value: name}, SelectionSet: &ast.SelectionSet{Selections: selections}}
	}

	return []relationCase{
		{
			name: relationOneToMany, windowArgs: 2,
			row:     func(parent, i int) []any { return []any{parent*10 + i} },
			columns: []string{"id"},
			resolve: func(r *Resolver, ctx context.Context, source map[string]interface{}, id int) (map[string]interface{}, bool, error) {
				rel := introspection.Relationship{IsOneToMany: true, LocalColumns: []string{"id"}, RemoteTable: "users", RemoteColumns: []string{"company_id"}, GraphQLFieldName: "users"}
				return r.tryBatchOneToManyConnection(params(ctx, source, "users", 2, selectField("nodes", selectField("id"))), companies, rel, id)
			},
		},
		{
			name: relationManyToMany, windowArgs: 2,
			row:     func(parent, i int) []any { return []any{parent*10 + i} },
			columns: []string{"id"},
			resolve: func(r *Resolver, ctx context.Context, source map[string]interface{}, id int) (map[string]interface{}, bool, error) {
				rel := introspection.Relationship{
					IsManyToMany: true, LocalColumns: []string{"id"}, RemoteTable: "tags", RemoteColumns: []string{"id"},
					JunctionTable: "company_tags", JunctionLocalFKColumns: []string{"company_id"}, JunctionRemoteFKColumns: []string{"tag_id"}, GraphQLFieldName: "tags",
				}
				return r.tryBatchManyToManyConnection(params(ctx, source, "tags", 2, selectField("nodes", selectField("id"))), companies, rel, []interface{}{id})
			},
		},
		{
			name: relationEdgeList, windowArgs: 2,
			row:     func(parent, i int) []any { return []any{parent, i} },
			columns: []string{"companyId", "tagId"},
			resolve: func(r *Resolver, ctx context.Context, source map[string]interface{}, id int) (map[string]interface{}, bool, error) {
				rel := introspection.Relationship{
					IsEdgeList: true, LocalColumns: []string{"id"}, JunctionTable: "company_tags",
					JunctionLocalFKColumns: []string{"company_id"}, GraphQLFieldName: "companyTags",
				}
				return r.tryBatchEdgeListConnection(params(ctx, source, "companyTags", 2, selectField("nodes", selectField("tagId"))), companies, rel, []interface{}{id})
			},
		},
		{
			name: relationManyToOne,
			row:  func(parent, _ int) []any { return []any{parent} },
			resolve: func(r *Resolver, ctx context.Context, source map[string]interface{}, id int) (map[string]interface{}, bool, error) {
				rel := introspection.Relationship{IsManyToOne: true, LocalColumns: []string{"company_id"}, RemoteTable: "companies", RemoteColumns: []string{"id"}, GraphQLFieldName: "company"}
				return r.tryBatchManyToOne(params(ctx, source, "company", 0, selectField("id")), users, rel, []interface{}{id})
			},
		},
	}
}

func newRelationResolver(executor dbexec.QueryExecutor) *Resolver {
	pk := func(name string) introspection.Column { return introspection.Column{Name: name, IsPrimaryKey: true} }
	schema := &introspection.Schema{Tables: []introspection.Table{
		{Name: "companies", Columns: []introspection.Column{pk("id")}},
		{Name: "users", Columns: []introspection.Column{pk("id"), {Name: "company_id", DataType: "int", ColumnType: "int"}}},
		{Name: "tags", Columns: []introspection.Column{pk("id")}},
		{Name: "company_tags", Columns: []introspection.Column{pk("company_id"), pk("tag_id")}},
	}}
	return NewResolver(executor, schema, 0, schemafilter.Config{}, naming.DefaultConfig())
}

// wantRows is what a list should contain for a parent.
func (tc relationCase) wantRows(parent, count int) [][]any {
	rows := make([][]any, count)
	for i := range rows {
		rows[i] = tc.row(parent, i+1)
	}
	return rows
}

func rowValues(rows []map[string]interface{}, columns []string) [][]any {
	values := make([][]any, len(rows))
	for i, row := range rows {
		for _, column := range columns {
			values[i] = append(values[i], row[column])
		}
	}
	return values
}

// startRequest begins a request that has already fetched one group of parents, with ids from 1 to count.
func startRequest(t *testing.T, count int) (context.Context, *batchState, []map[string]interface{}) {
	t.Helper()
	ctx := NewBatchingContext(context.Background())
	state, ok := GetBatchState(ctx)
	require.True(t, ok)
	parents := make([]map[string]interface{}, count)
	for i := range parents {
		parents[i] = map[string]interface{}{"id": i + 1, "companyId": i + 1, batchParentKeyField: "parents"}
	}
	state.setParentRows("parents", parents)
	return ctx, state, parents
}

// answerWith returns the given number of related rows for each parent a statement asks about.
func answerWith(tc relationCase, rowsPerParent int) func(int, string, []any) ([][]any, error) {
	return func(_ int, _ string, args []any) ([][]any, error) {
		var rows [][]any
		for pos, parent := range args[:len(args)-tc.windowArgs] {
			for i := 1; i <= rowsPerParent; i++ {
				row := tc.row(parent.(int), i)
				rows = append(rows, append(row, int64(pos)))
			}
		}
		return rows, nil
	}
}

func TestBatchReturnsEveryChunkAsOneGroup(t *testing.T) {
	const parentCount = 2500
	for _, tc := range relationCases() {
		t.Run(tc.name, func(t *testing.T) {
			isList := tc.name != relationManyToOne
			rowsPerParent := 1
			if isList {
				rowsPerParent = 3 // one more than the page, as when there is another page
			}
			executor := &answeringExecutor{answer: answerWith(tc, rowsPerParent)}
			r := newRelationResolver(executor)
			ctx, state, parents := startRequest(t, parentCount)

			groups := map[string]bool{}
			// Read everything twice: the second time comes from the cache, and must not change the marks.
			for i := 0; i < parentCount*2; i++ {
				id := i%parentCount + 1
				result, ok, err := tc.resolve(r, ctx, parents[id-1], id)
				require.NoError(t, err)
				require.True(t, ok)
				if !isList {
					require.EqualValues(t, id, result["id"])
					continue
				}
				nodes := result["nodes"].([]map[string]interface{})
				require.Equal(t, tc.wantRows(id, 2), rowValues(nodes, tc.columns), "parent %d", id)
				for _, node := range nodes {
					groups[node[batchParentKeyField].(string)] = true
				}
			}
			assert.Equal(t, 3, executor.calls)
			assert.EqualValues(t, 1, state.GetCacheMisses())
			assert.EqualValues(t, parentCount*2-1, state.GetCacheHits())

			if !isList {
				return
			}
			require.Len(t, groups, 1, "all rows join one group")
			for key := range groups {
				assert.Len(t, state.getParentRows(key), parentCount*2, "the extra row of each page stays out of the group")
				for _, row := range state.getParentRows(key) {
					require.Equal(t, key, row[batchParentKeyField])
				}
			}
		})
	}
}

func TestBatchLooksUpRepeatedValueOnce(t *testing.T) {
	for _, tc := range relationCases() {
		t.Run(tc.name, func(t *testing.T) {
			executor := &answeringExecutor{answer: answerWith(tc, 1)}
			r := newRelationResolver(executor)
			ctx, _, parents := startRequest(t, 3)
			parents[2]["id"], parents[2]["companyId"] = 1, 1

			for i, id := range []int{1, 2, 1} {
				result, ok, err := tc.resolve(r, ctx, parents[i], id)
				require.NoError(t, err)
				require.True(t, ok)
				require.NotEmpty(t, result)
				if nodes, isList := result["nodes"].([]map[string]interface{}); isList {
					require.Equal(t, tc.wantRows(id, 1), rowValues(nodes, tc.columns))
				} else {
					require.EqualValues(t, id, result["id"])
				}
			}
			assert.Equal(t, 1, executor.calls)
			assert.Len(t, executor.args[0], 2+tc.windowArgs)
		})
	}
}

func TestFailedBatchHasOneResult(t *testing.T) {
	const parentCount = 2500
	down := errors.New("connection lost")
	for _, tc := range relationCases() {
		t.Run(tc.name, func(t *testing.T) {
			works := answerWith(tc, 1)
			executor := &answeringExecutor{answer: func(statement int, sql string, args []any) ([][]any, error) {
				if statement == 3 {
					return nil, down
				}
				return works(statement, sql, args)
			}}
			r := newRelationResolver(executor)
			ctx, state, parents := startRequest(t, parentCount)

			// Parents from the statements that worked fail too, because the batch as a whole did.
			for _, id := range []int{1, 1001, 2500, 1} {
				result, ok, err := tc.resolve(r, ctx, parents[id-1], id)
				require.ErrorIs(t, err, down)
				assert.True(t, ok, "a failed batch doesn't fall back to one query per parent")
				assert.Nil(t, result)
			}
			assert.Equal(t, 3, executor.calls, "no statement runs twice")
			assert.Empty(t, state.connectionRows)
			assert.Empty(t, state.childRows)
			assert.Len(t, state.parentRows, 1, "rows from a failed batch don't form a group")

			// The next request starts afresh.
			ctx, _, parents = startRequest(t, parentCount)
			_, ok, err := tc.resolve(r, ctx, parents[0], 1)
			require.NoError(t, err)
			assert.True(t, ok)
			assert.Equal(t, 6, executor.calls)
		})
	}
}

func TestCancelledBatchRunsNothingMore(t *testing.T) {
	for _, tc := range relationCases() {
		for _, statementFails := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, statement fails=%v", tc.name, statementFails), func(t *testing.T) {
				works := answerWith(tc, 1)
				ctx, _, parents := startRequest(t, 2500)
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				executor := &answeringExecutor{answer: func(statement int, sql string, args []any) ([][]any, error) {
					if statement == 2 {
						cancel()
						if statementFails {
							return nil, ctx.Err()
						}
					}
					return works(statement, sql, args)
				}}
				r := newRelationResolver(executor)
				for _, id := range []int{1, 1500, 2500} {
					_, _, err := tc.resolve(r, ctx, parents[id-1], id)
					require.ErrorIs(t, err, context.Canceled)
				}
				assert.Equal(t, 2, executor.calls)
			})
		}
	}
}

// An invalid position must never seed a group or leave partial results.
func TestInvalidPositionFailsBatchWithoutSeedingGroups(t *testing.T) {
	for _, tc := range relationCases() {
		t.Run(tc.name, func(t *testing.T) {
			works := answerWith(tc, 1)
			executor := &answeringExecutor{answer: func(statement int, sql string, args []any) ([][]any, error) {
				rows, err := works(statement, sql, args)
				return append(rows, append(tc.row(999, 1), int64(999))), err
			}}
			r := newRelationResolver(executor)
			ctx, state, parents := startRequest(t, 2)
			result, ok, err := tc.resolve(r, ctx, parents[0], 1)
			require.True(t, ok)
			require.ErrorContains(t, err, "invalid batch position")
			require.Nil(t, result)
			assert.Empty(t, state.connectionRows)
			assert.Empty(t, state.childRows)
			assert.Len(t, state.parentRows, 1)
			_, _, again := tc.resolve(r, ctx, parents[1], 2)
			require.ErrorIs(t, again, err)
			assert.Equal(t, 1, executor.calls)
		})
	}
}

func TestSkippedBatchFallsBack(t *testing.T) {
	for _, tc := range relationCases() {
		t.Run(tc.name, func(t *testing.T) {
			executor := &answeringExecutor{answer: answerWith(tc, 1)}
			r := newRelationResolver(executor)
			ctx, _, parents := startRequest(t, 1)
			delete(parents[0], batchParentKeyField)

			_, ok, err := tc.resolve(r, ctx, parents[0], 1)
			require.NoError(t, err)
			assert.False(t, ok)
			assert.Zero(t, executor.calls)
		})
	}

	// A batch that is skipped once it has started isn't kept as a failure.
	r := newRelationResolver(&fakeExecutor{})
	ctx, state, parents := startRequest(t, 1)
	_, ok, err := r.connectionFromBatch(graphql.ResolveParams{Context: ctx, Source: parents[0]}, state, "key", relationOneToMany, "1",
		func() (map[string]map[string]interface{}, error) { return nil, errBatchSkip })
	require.NoError(t, err)
	assert.False(t, ok)
	assert.NoError(t, state.getBatchError("key"))
}

func TestBatchUsesMutationTransaction(t *testing.T) {
	for _, tc := range relationCases() {
		t.Run(tc.name, func(t *testing.T) {
			executor := &txAwareFakeExecutor{}
			tx, err := executor.BeginTx(context.Background())
			require.NoError(t, err)
			r := newRelationResolver(executor)
			ctx, _, parents := startRequest(t, 2)
			_, ok, err := tc.resolve(r, WithMutationContext(ctx, NewMutationContext(tx)), parents[0], 1)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, 1, executor.txCalls)
			assert.Zero(t, executor.baseCalls)
		})
	}
}

func TestBatchKeyTellsBatchesApart(t *testing.T) {
	params := func(field string, args map[string]interface{}) graphql.ResolveParams {
		return graphql.ResolveParams{Context: context.Background(), Args: args, Info: graphql.ResolveInfo{FieldName: field}}
	}
	columns := func(names ...string) []introspection.Column {
		cols := make([]introspection.Column, len(names))
		for i, name := range names {
			cols[i] = introspection.Column{Name: name}
		}
		return cols
	}
	args := map[string]interface{}{"first": 1, "where": map[string]interface{}{"id": map[string]interface{}{"eq": 1}}}
	base := batchKey(params("author", args), "group", columns("id", "name"))

	at := func(when time.Time) string {
		p := params("author", args)
		p.Context = dbexec.WithSnapshotRead(p.Context, dbexec.SnapshotRead{Time: when})
		return batchKey(p, "group", columns("id", "name"))
	}
	morning := time.Date(2026, 1, 2, 9, 0, 0, 0, time.UTC)

	assert.Equal(t, base, batchKey(params("author", args), "group", columns("name", "id")), "column order")
	assert.NotEqual(t, at(morning), at(morning.Add(time.Second)), "two snapshots")
	for name, key := range map[string]string{
		"group":              batchKey(params("author", args), "other", columns("id", "name")),
		"field":              batchKey(params("editor", args), "group", columns("id", "name")),
		"arguments":          batchKey(params("author", map[string]interface{}{"first": 2}), "group", columns("id", "name")),
		"no arguments":       batchKey(params("author", nil), "group", columns("id", "name")),
		"columns":            batchKey(params("author", args), "group", columns("id")),
		"comma in a name":    batchKey(params("author", args), "group", columns("id,name")),
		"snapshot":           at(morning),
		"field in the group": batchKey(params("", args), "groupauthor", columns("id", "name")),
	} {
		assert.NotEqual(t, base, key, name)
	}
}

// Each field that a failed batch was for reports the error with its own path.
func TestFailedBatchErrorPaths(t *testing.T) {
	saved := batchChunkSize
	batchChunkSize = 1
	t.Cleanup(func() { batchChunkSize = saved })

	users := introspection.Table{Name: "users", Columns: []introspection.Column{{Name: "id", DataType: "int", ColumnType: "int", IsPrimaryKey: true}, {Name: "name", DataType: "varchar"}}}
	posts := introspection.Table{Name: "posts", Columns: []introspection.Column{{Name: "id", DataType: "int", ColumnType: "int", IsPrimaryKey: true}, {Name: "editor_id", DataType: "int", ColumnType: "int", IsNullable: true}}}
	posts.Relationships = []introspection.Relationship{{IsManyToOne: true, LocalColumns: []string{"editor_id"}, RemoteTable: "users", RemoteColumns: []string{"id"}, GraphQLFieldName: "editor"}}
	renamePrimaryKeyID(&users)
	renamePrimaryKeyID(&posts)

	executor := &answeringExecutor{}
	executor.answer = func(_ int, sql string, args []any) ([][]any, error) {
		if strings.Contains(sql, "`posts`") {
			return [][]any{{1, 11}, {2, 12}, {3, 13}}, nil
		}
		if args[0] == 13 {
			return nil, errors.New("connection lost")
		}
		return [][]any{{args[0], "name", 0}}, nil
	}
	r := NewResolver(executor, &introspection.Schema{Tables: []introspection.Table{users, posts}}, 0, schemafilter.Config{}, naming.DefaultConfig())
	schema, err := r.BuildGraphQLSchema()
	require.NoError(t, err)

	result := graphql.Do(graphql.Params{Schema: schema, RequestString: "{ posts { nodes { editor { name } } } }", Context: NewBatchingContext(context.Background())})
	require.Len(t, result.Errors, 3)
	for i, resultErr := range result.Errors {
		assert.Equal(t, "connection lost", resultErr.Message)
		assert.Equal(t, []interface{}{"posts", "nodes", i, "editor"}, resultErr.Path)
	}
	assert.Equal(t, 4, executor.calls)
}

func TestBatchMetadataErrorBeforeLookup(t *testing.T) {
	schema := simpleAsOfSchema()
	schema.Tables[0].Columns[0].ColumnType = "int(999) private_detail"
	executor := &fakeExecutor{responses: [][][]any{{{11}, {12}}}}
	r := NewResolver(executor, schema, 0, schemafilter.Config{}, naming.DefaultConfig())
	gql, err := r.BuildGraphQLSchema()
	require.NoError(t, err)
	result := graphql.Do(graphql.Params{Schema: gql, RequestString: "{ users { nodes { databaseId posts { nodes { databaseId } } } } }", Context: NewBatchingContext(context.Background())})
	require.NotEmpty(t, result.Errors)
	for _, e := range result.Errors {
		assert.Equal(t, "invalid relationship key metadata", e.Message)
	}
	assert.Equal(t, 1, executor.calls, "only the root query should run")
}
