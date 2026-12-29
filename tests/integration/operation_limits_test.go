//go:build integration
// +build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/gqlvalidate"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCostIsWhatComesBack runs queries whose lists are all full, with batching and without. Every field in the response
// must be in the query's complexity, and every row, marked with row:__typename, in its rows.
func TestCostIsWhatComesBack(t *testing.T) {
	requireIntegrationEnv(t)
	db, audit := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
	seedBatchingFixture(t, db)
	execStatements(t, audit.DB,
		fmt.Sprintf(`CREATE TABLE events (id INT PRIMARY KEY, company_id INT NOT NULL, label VARCHAR(20) NOT NULL,
			CONSTRAINT fk_company FOREIGN KEY (company_id) REFERENCES %s.companies (id))`, quoteDatabaseName(db.DatabaseName)),
		fmt.Sprintf("INSERT INTO events SELECT id * 10 + n, id, 'event' FROM %s.companies, (SELECT 1 n UNION SELECT 2 UNION SELECT 3) numbers", quoteDatabaseName(db.DatabaseName)))

	executor := &countingExecutor{StandardExecutor: dbexec.NewStandardExecutor(db.DB)}
	result, err := schemarefresh.BuildSchema(context.Background(), schemarefresh.BuildSchemaConfig{
		Queryer:      db.DB,
		Executor:     executor,
		Databases:    []schemarefresh.DatabaseBuildEntry{{Name: db.DatabaseName, Namespace: "main"}, {Name: audit.DatabaseName, Namespace: "audit"}},
		Naming:       naming.DefaultConfig(),
		DefaultLimit: 100,
	})
	require.NoError(t, err)

	// The first three companies of each region have at least two of everything.
	const companies = "{main{regions(first:3){nodes{row:__typename companies(first:3){nodes{row:__typename databaseId %s}}}}}}"
	tests := []struct {
		name, query string
		rows        int
		statements  int // with batching
	}{
		{"one-to-many", fmt.Sprintf(companies, "users(first:2){nodes{row:__typename name}}"), 3 + 9 + 18, 3},
		{"four levels", fmt.Sprintf(companies, "users(first:2){nodes{row:__typename name orders(first:2){edges{cursor node{row:__typename total}}}}}"), 3 + 9 + 18 + 36, 4},
		{"many-to-many", fmt.Sprintf(companies, "tags(first:2){nodes{row:__typename name} edges{cursor node{row:__typename}}}"), 3 + 9 + 18*2, 3},
		{"composite key", fmt.Sprintf(companies, "places(first:2){nodes{row:__typename name}}"), 3 + 9 + 18, 3},
		{"edge list, then to-one", fmt.Sprintf(companies, "memberships(first:2){nodes{row:__typename roleLevel person{row:__typename name}}}"), 3 + 9 + 18*2, 4},
		{"to another database and back", fmt.Sprintf(companies, "events(first:2){nodes{row:__typename label company{row:__typename name}}}"), 3 + 9 + 18*2, 4},
		{"last", fmt.Sprintf(companies, "users(last:2){nodes{row:__typename name}}"), 3 + 9 + 18, 11},
		{"different sizes", fmt.Sprintf(companies, "one:users(first:1){nodes{row:__typename}} two:users(first:2){nodes{row:__typename name}}"), 3 + 9 + 9 + 18, 4},
		{
			"copies with a variable", "query($n:NonNegativeInt=1)" + fmt.Sprintf(companies, "users(first:$n){nodes{row:__typename name}} ...F users(first:$n){edges{cursor}}") +
				" fragment F on Main_Company{users(first:$n){nodes{databaseId orders(first:$n){nodes{row:__typename total}}}}}", 3 + 9 + 18 + 36, 4,
		},
	}
	variables := map[string]any{"n": 2.0}
	startOfList := regexp.MustCompile(`(first|last):[^)]*\)\{`)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.query = startOfList.ReplaceAllString(tt.query, "${0}list:__typename ")
			request := gqlrequest.AnalyzeEnvelope(gqlrequest.Envelope{Query: tt.query, Variables: variables}, gqlrequest.DefaultLimits())
			require.NoError(t, request.ParseError)
			require.Empty(t, gqlvalidate.Validate(&result.GraphQLSchema, request.Document))
			cost := result.Costs.Cost(request)
			assert.EqualValues(t, tt.rows, cost.Rows)

			base := gqlrequest.WithAnalysis(context.Background(), request)
			for name, ctx := range map[string]context.Context{"batched": resolver.NewBatchingContext(base), "unbatched": base} {
				executor.statements, executor.rows = 0, 0
				response := graphql.Execute(graphql.ExecuteParams{Schema: result.GraphQLSchema, AST: request.Document, Args: variables, Context: ctx})
				require.Empty(t, response.Errors, name)
				body, err := json.Marshal(response.Data)
				require.NoError(t, err)
				var data any
				require.NoError(t, json.Unmarshal(body, &data))
				assert.EqualValues(t, countResponseFields(data), cost.Complexity, name)
				assert.Equal(t, tt.rows, strings.Count(string(body), `"row":`), name)
				// One more row than the page is read for each list, to see whether there is another page.
				lists := strings.Count(string(body), `"list":`)
				assert.LessOrEqual(t, executor.rows, tt.rows+lists, name)
				if name == "batched" {
					assert.Equal(t, tt.statements, executor.statements)
				}
			}
		})
	}
}

// The settings reach the server.
func TestOperationLimitsInServer(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	seedBatchingFixture(t, db)

	const threeLists = "{regions{nodes{companies{nodes{users{nodes{name}}}}}}}"
	const deep = "{regions(first:1){nodes{companies(first:1){nodes{users(first:1){nodes{company{region{name}}}}}}}}}"
	defaults := gqlcost.DefaultLimits()
	for i, tt := range []struct {
		name    string
		limits  gqlcost.Limits
		refused map[string]string // by query, part of the message
		allowed []string
	}{
		{"defaults", defaults, map[string]string{threeLists: "1010100 rows, over the limit of 100000", deep: "a depth of 6, over the limit of 5"}, []string{"{regions{nodes{companies{nodes{name}}}}}"}},
		{"no row limit", gqlcost.Limits{MaxDepth: defaults.MaxDepth, MaxComplexity: defaults.MaxComplexity}, map[string]string{threeLists: "complexity of 1020202, over the limit of 250000"}, nil},
		{"no limits", gqlcost.Limits{}, nil, []string{threeLists, deep}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			port := 18110 + i
			cfg := buildBaseTestConfig(port)
			cfg.Database.Database = db.DatabaseName
			cfg.Server.GraphQLMaxDepth, cfg.Server.GraphQLMaxRows, cfg.Server.GraphQLMaxComplexity = tt.limits.MaxDepth, tt.limits.MaxRows, tt.limits.MaxComplexity
			_, _, _ = startTestAppWithConfig(t, cfg)
			for query, message := range tt.refused {
				result := executeGraphQLHTTPRaw(t, port, query, nil, "")
				assert.Equal(t, http.StatusUnprocessableEntity, result.StatusCode)
				assert.Contains(t, result.RawBody, "QUERY_LIMIT_EXCEEDED")
				assert.Contains(t, result.RawBody, message)
			}
			for _, query := range tt.allowed {
				executeGraphQLHTTP(t, port, query)
			}
		})
	}
}
