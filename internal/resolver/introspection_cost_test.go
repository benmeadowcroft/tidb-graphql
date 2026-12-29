package resolver

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"tidb-graphql/internal/gqlcost"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// standardQuery reads the query that sets the budget.
func standardQuery(t testing.TB) string {
	t.Helper()
	query, err := os.ReadFile("../gqlcost/introspection.graphql")
	require.NoError(t, err)
	return string(query)
}

func TestIntrospectionCountIsWhatComesBack(t *testing.T) {
	queries := map[string]string{
		"standard":           standardQuery(t),
		"roots":              "{__schema{queryType{name} mutationType{name} subscriptionType{name kind} __typename}}",
		"one type":           `{__type(name:"Companies"){name fields{name type{name ofType{name ofType{name}}}} interfaces{name possibleTypes{name}}}}`,
		"missing type":       `{__type(name:"Nothing"){name}}`,
		"aliases and copies": `{a:__schema{types{name}} b:__schema{types{name kind}} __schema{types{name}} __schema{types{name kind}}}`,
		"fragments":          `{...F ...F} fragment F on Query{__schema{...G types{...on __Type{name}}}} fragment G on __Schema{types{kind name}}`,
		"deprecated":         `{__type(name:"__Directive"){fields(includeDeprecated:true){name}}}`,
		"not deprecated":     `{__type(name:"__Directive"){fields{name} b:fields(includeDeprecated:false){name args{name}}}}`,
		"enums and inputs":   `{__schema{types{enumValues{name isDeprecated} inputFields{name type{name ofType{kind}} defaultValue} possibleTypes{name fields{name}}}}}`,
		"directives":         `{__schema{directives{name locations args{name type{kind ofType{name fields{name}}}} onField}}}`,
		"nested":             `{__type(name:"Users"){fields{type{fields{type{fields{name}}} ofType{fields{name args{type{inputFields{name}}}}}}}}}`,
		"variables":          `query($name:String!,$d:Boolean=true){__type(name:$name){fields(includeDeprecated:$d){name}}}`,
	}
	variables := map[string]any{"name": "__Directive"}
	schemas := map[string]*fieldRunner{"flat": newFieldRunner(t, false), "namespaced": newFieldRunner(t, true), "12 tables": largeSchema(t, 12)}
	for schemaName, f := range schemas {
		for name, query := range queries {
			t.Run(schemaName+", "+name, func(t *testing.T) {
				var sent map[string]any
				if name == "variables" {
					sent = variables
				}
				want, _ := f.respond(t, query, sent)
				request := analyze(t, &f.schema, query, sent)
				got := f.costs.CountIntrospection(request, math.MaxInt-1)
				assert.Equal(t, want, got)
				assert.Equal(t, gqlcost.Cost{}, f.costs.Cost(request), "it only counts against the budget")
				assert.Nil(t, f.costs.Check(request, gqlcost.Limits{MaxDepth: 1, MaxRows: 1, MaxComplexity: 1}))

				// It stops as soon as it is over.
				assert.Equal(t, min(want, 4), f.costs.CountIntrospection(request, 3))
			})
		}
	}
}

func TestIntrospectionCountOfLargeSchema(t *testing.T) {
	f := largeSchema(t, 200)
	want, _ := f.respond(t, standardQuery(t), nil)
	assert.Equal(t, want, f.costs.CountIntrospection(analyze(t, &f.schema, standardQuery(t), nil), math.MaxInt-1))
}

// The first requests for a schema can arrive together.
func TestIntrospectionBudgetIsSafeToShare(t *testing.T) {
	f := newFieldRunner(t, false)
	request := analyze(t, &f.schema, standardQuery(t), nil)
	var wait sync.WaitGroup
	for range 8 {
		wait.Go(func() { assert.Nil(t, f.costs.Check(request, gqlcost.DefaultLimits())) })
	}
	wait.Wait()
}

// A variable is only converted once, however often it is used. BenchmarkCostCheck covers the time it takes.
func TestLargeVariableUsedManyTimes(t *testing.T) {
	f := newFieldRunner(t, false)
	var query strings.Builder
	query.WriteString("query($n:String!){")
	for i := range 1000 {
		fmt.Fprintf(&query, "a%d:__type(name:$n){name} ", i)
	}
	size := 1_000_000
	request := analyze(t, &f.schema, query.String()+"}", map[string]any{"n": strings.Repeat("x", size)})
	require.Nil(t, f.costs.Check(request, gqlcost.DefaultLimits())) // which works out the budget

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	assert.Nil(t, f.costs.Check(request, gqlcost.DefaultLimits()))
	runtime.ReadMemStats(&after)
	assert.Less(t, int(after.TotalAlloc-before.TotalAlloc), 10*size)
}

func TestIntrospectionBudget(t *testing.T) {
	standard := standardQuery(t)
	const start = "query IntrospectionQuery {\n  __schema {"
	require.True(t, strings.HasPrefix(standard, start))
	copies := func(n int) string {
		body, rest, _ := strings.Cut(strings.TrimPrefix(standard, "query IntrospectionQuery {"), "\n}\n")
		query := "{"
		for i := range n {
			query += string(rune('a'+i)) + ":" + strings.TrimSpace(body) + " "
		}
		return query + "}" + rest
	}
	clients, err := filepath.Glob("testdata/introspection/*.graphql")
	require.NoError(t, err)
	require.Len(t, clients, 2)

	for name, f := range map[string]*fieldRunner{"small": newFieldRunner(t, false), "namespaced": newFieldRunner(t, true), "200 tables": largeSchema(t, 200)} {
		t.Run(name, func(t *testing.T) {
			check := func(query string) string {
				if err := f.costs.Check(analyze(t, &f.schema, query, nil), gqlcost.Limits{MaxRows: 50}); err != nil {
					assert.Equal(t, "QUERY_LIMIT_EXCEEDED", err.Code)
					return err.Message
				}
				return ""
			}
			assert.Empty(t, check(standard))
			for _, client := range clients {
				query, err := os.ReadFile(client)
				require.NoError(t, err)
				assert.Empty(t, check(string(query)), client)
			}
			assert.Empty(t, check(copies(2)))
			assert.Contains(t, check(copies(3)), "fields about the schema")
			assert.Contains(t, check("{__schema{types{"+strings.Repeat("possibleTypes{interfaces{", 9)+"name"+strings.Repeat("}}", 9)+"}}}"), "fields about the schema")

			// A query of both kinds has to be within both limits.
			data := "table000s(first:%s){nodes{__typename}}"
			switch name {
			case "small":
				data = "users(first:%s){nodes{__typename}}"
			case "namespaced":
				data = "shop{users(first:%s){nodes{__typename}}}"
			}
			few, many := "__schema{types{name}}", "__schema{types{"+strings.Repeat("possibleTypes{interfaces{", 9)+"name"+strings.Repeat("}}", 9)+"}}"
			assert.Empty(t, check("{"+few+" "+fmt.Sprintf(data, "50")+"}"))
			assert.Contains(t, check("{"+few+" "+fmt.Sprintf(data, "51")+"}"), "rows")
			assert.Contains(t, check("{"+many+" "+fmt.Sprintf(data, "50")+"}"), "fields about the schema")
		})
	}
}
