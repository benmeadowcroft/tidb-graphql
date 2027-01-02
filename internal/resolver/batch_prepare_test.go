package resolver

import (
	"errors"
	"fmt"
	"testing"

	"tidb-graphql/internal/planner"

	sq "github.com/Masterminds/squirrel"
	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What a list needs is prepared once for all its parents, however many there are.
func TestListsArePreparedOnce(t *testing.T) {
	const where = "users(where:{databaseId:{in:[1,2]}})"
	for _, tt := range []struct {
		name, query string
		lists       int // below another list
		err         string
	}{
		{"one list", "{companies{nodes{" + where + "{nodes{databaseId}}}}}", 1, ""},
		{"with totals", "{companies{nodes{" + where + "{totalCount aggregate{count max{databaseId}}}}}}", 1, ""},
		{"the same list twice", "{companies{nodes{users{nodes{databaseId}} users{totalCount}}}}", 1, ""},
		{"different arguments", "{companies{nodes{a:users(first:1){nodes{databaseId}} b:users(first:2){nodes{databaseId}} c:users(last:1){nodes{databaseId}}}}}", 3, ""},
		{"a wrong order", "{companies{nodes{users(orderBy:[]){nodes{databaseId}}}}}", 1, "orderBy"},
		{"now and then", `{now:companies{...F} then:companies @asOf(time:"2026-04-01T12:00:00Z"){...F}} fragment F on CompaniesConnection{nodes{users{nodes{databaseId}}}}`, 2, ""},
		// The fragment is one place in the query, but on one side it is merged with another field.
		{"a fragment merged with another field", "{companies{nodes{...F} edges{node{...F users{totalCount}}}}} fragment F on Companies{users{nodes{databaseId}}}", 2, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runner := newFieldRunner(t, false)
			for _, parents := range []int{1, 50} {
				runner.db.rows = parents
				ctx := NewBatchingContext(t.Context())
				result := graphql.Do(graphql.Params{Schema: runner.schema, RequestString: tt.query, Context: ctx})
				if tt.err == "" {
					require.Empty(t, result.Errors)
				} else {
					require.Len(t, result.Errors, 1) // it ends the whole list
					assert.ErrorContains(t, result.Errors[0], tt.err)
				}
				state, ok := GetBatchState(ctx)
				require.True(t, ok)
				assert.Len(t, state.prepared, tt.lists, "%d parents", parents)
			}
		})
	}
}

func TestPrepareRunsOnce(t *testing.T) {
	field := &ast.Field{}
	p := graphql.ResolveParams{Info: graphql.ResolveInfo{FieldASTs: []*ast.Field{field}}}
	for _, want := range []error{nil, errors.New("wrong")} {
		state, _ := GetBatchState(NewBatchingContext(t.Context()))
		runs := 0
		for range 3 {
			got, err := state.prepare(p, "parents", func() (preparedConnection, error) {
				runs++
				return preparedConnection{first: 7}, want
			})
			assert.Equal(t, want, err)
			assert.Equal(t, 7, got.first)
		}
		assert.Equal(t, 1, runs)
	}
}

func TestBatchSize(t *testing.T) {
	filter := func(values int) *planner.WhereClause {
		return &planner.WhereClause{Condition: sq.Expr("x", make([]any, values)...)}
	}
	for _, tt := range []struct {
		where      *planner.WhereClause
		keyColumns int
		want       int
	}{
		{nil, 1, 1000},
		{&planner.WhereClause{}, 2, 1000},
		{filter(64535), 1, 1000},
		{filter(64536), 1, 999},
		{filter(64535), 2, 500},
		{filter(65533), 1, 2},
		{filter(65533), 2, 1},
		{filter(65534), 1, 1},
		// Not even one parent fits, and neither would a query for it alone. TiDB refuses both.
		{filter(65535), 1, 1},
		{filter(70000), 1, 1},
	} {
		t.Run(fmt.Sprint(tt.want, tt.keyColumns), func(t *testing.T) {
			assert.Equal(t, tt.want, batchSize(tt.where, tt.keyColumns))
		})
	}
}
