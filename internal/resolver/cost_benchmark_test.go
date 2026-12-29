package resolver

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/require"
)

// BenchmarkCostCheck measures the largest requests that the other limits let through, on 200 tables.
func BenchmarkCostCheck(b *testing.B) {
	f := largeSchema(b, 200)
	limits := gqlcost.Limits{MaxDepth: gqlcost.DefaultMaxDepth, MaxRows: 1_000_000, MaxComplexity: 1_000_000}
	repeat := func(n int, field string) string {
		var query strings.Builder
		for i := range n {
			fmt.Fprintf(&query, "a%d:%s ", i, field)
		}
		return query.String()
	}
	lists := repeat(1600, "table000s(first:1){nodes{col0}}")
	nested := "__schema{types{" + strings.Repeat("possibleTypes{interfaces{", 9) + "name" + strings.Repeat("}}", 9) + "}}"
	manyVariables := "query("
	for i := range 1600 {
		manyVariables += fmt.Sprintf("$v%d:NonNegativeInt ", i)
	}
	manyVariables += "){"
	for i := range 1600 {
		manyVariables += fmt.Sprintf("a%d:table000s(first:$v%d){totalCount} ", i, i)
	}
	manyVariables += "}"
	large := map[string]any{"n": strings.Repeat("x", gqlrequest.DefaultMaxBodyBytes-100_000)}
	for _, bm := range []struct {
		name, query string
		variables   map[string]any
		rejected    bool
	}{
		{"lists", "{" + lists + "}", nil, false},
		{"standard introspection", standardQuery(b), nil, false},
		{"introspection over budget", "{" + nested + "}", nil, true},
		{"many introspection fields over budget", "{" + repeat(400, "__schema{types{fields{name args{name type{name}}}}}") + "}", nil, true},
		{"lists and introspection over budget", "{" + lists + nested + "}", nil, true},
		{"long name in a fragment", "{" + repeat(1600, "table000(id:\"x\"){...F}") + "} fragment F on Table000s{" + strings.Repeat("x", 200_000) + ":col0}", nil, false},
		{"many variables left out", manyVariables, nil, false},
		{"large variable", "query($n:String!){" + repeat(2400, "__type(name:$n){name}") + "}", large, false},
	} {
		request := analyze(b, &f.schema, bm.query, bm.variables)
		b.Run(bm.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				require.Equal(b, bm.rejected, f.costs.Check(request, limits) != nil)
			}
		})
		if bm.variables != nil {
			b.Run(bm.name+", running it", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					graphql.Execute(graphql.ExecuteParams{Schema: f.schema, AST: request.Document, Args: bm.variables, Context: context.Background()})
				}
			})
		}
	}
	request := analyze(b, &f.schema, "{__schema{types{name}}}", nil)
	b.Run("first introspection query", func(b *testing.B) { // which works out the budget
		b.ReportAllocs()
		for b.Loop() {
			require.Nil(b, gqlcost.NewSchema(&f.schema, nil).Check(request, gqlcost.Limits{}))
		}
	})
}
