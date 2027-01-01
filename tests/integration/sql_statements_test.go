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
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlhandler"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// answers runs a query with and without batching, and returns both answers with the number of statements of the first.
func (s storedKeySchema) answers(t *testing.T, query string, variables map[string]any) (batched, single string, statements int) {
	t.Helper()
	run := func(ctx context.Context) string {
		s.executor.statements = 0
		body, err := json.Marshal(graphql.Do(graphql.Params{Schema: s.Schema, RequestString: query, VariableValues: variables, Context: ctx}))
		require.NoError(t, err)
		return string(body)
	}
	single = run(t.Context())
	batched = run(resolver.NewBatchingContext(t.Context()))
	return batched, single, s.executor.statements
}

// Every kind of page, total and aggregate is the same read for all parents at once as for each of them alone.
func TestPagesAndTotalsMatchUnbatched(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE teams (id INT PRIMARY KEY, name VARCHAR(20))", "CREATE TABLE tags (id INT PRIMARY KEY, label VARCHAR(20))",
		"CREATE TABLE users (id INT PRIMARY KEY, team_id INT, score INT, KEY(team_id,score), FOREIGN KEY(team_id) REFERENCES teams(id))",
		"CREATE TABLE user_tags (user_id INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(user_id,tag_id), FOREIGN KEY(user_id) REFERENCES users(id), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE badges (user_id INT NOT NULL, tag_id INT NOT NULL, level INT, PRIMARY KEY(user_id,tag_id), FOREIGN KEY(user_id) REFERENCES users(id), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"INSERT INTO teams VALUES (1,'ties'),(2,'a null'),(3,'empty'),(4,'only nulls')", "INSERT INTO tags VALUES (1,'x'),(2,'y'),(3,'z')",
		"INSERT INTO users VALUES (1,1,5),(2,1,5),(3,1,7),(4,2,1),(5,2,NULL),(6,NULL,1),(7,4,NULL)",
		"INSERT INTO user_tags VALUES (1,1),(1,2),(2,1),(4,3)", "INSERT INTO badges VALUES (1,1,10),(1,2,NULL),(2,1,3),(4,3,4)")
	s := buildStoredKeySchema(t, db, nil)

	const numbers = "countDistinct{%[1]s} sum{%[1]s} avg{%[1]s} min{%[1]s} max{%[1]s}"
	const words = "countDistinct{%[1]s} min{%[1]s} max{%[1]s}"
	pages := []string{"", "(first:0)", "(first:1)", "(last:0)", "(last:1)", "(last:2)", "(where:{%s:{gt:1}})", "(last:1,where:{%s:{gt:1}})"}
	userPages := append([]string{"(orderBy:[{teamId:ASC},{score:DESC}])", "(first:1,orderBy:[{teamId:DESC},{score:ASC}])", "(last:1,orderBy:[{teamId:ASC},{score:DESC}])", "(last:2,orderBy:[{teamId:DESC},{score:DESC}])"}, pages...)
	for _, list := range []struct {
		in, field, key, column, aggregates string
		pages                              []string
		statements                         int
	}{
		{"{teams{nodes{name %s}}}", "users", "databaseId", "score", numbers, userPages, 4},
		{"{users{nodes{databaseId %s}}}", "tags", "databaseId", "label", words, pages, 4},
		{"{users{nodes{databaseId %s}}}", "badges", "tagId", "level", numbers, pages, 4},
		{"{users{nodes{databaseId team{%s}}}}", "users", "databaseId", "score", numbers, userPages, 5},
		{"{badges{nodes{user{%s}}}}", "tags", "databaseId", "label", words, pages, 5},
	} {
		for _, page := range list.pages {
			if strings.Contains(page, "%s") {
				page = fmt.Sprintf(page, list.key)
			}
			query := fmt.Sprintf(list.in, list.field+page+"{edges{cursor} pageInfo{hasNextPage hasPreviousPage startCursor endCursor} totalCount aggregate{count "+
				fmt.Sprintf(list.aggregates, list.column)+"}}")
			batched, single, statements := s.answers(t, query, nil)
			assert.NotContains(t, single, `"errors"`, query)
			assert.JSONEq(t, single, batched, query)
			assert.Equal(t, list.statements, statements, query)
		}
	}

	s.want(t, "{teams{nodes{users{totalCount aggregate{count countDistinct{score} max{score} sum{score} avg{score}}}}}}", `{"teams":{"nodes":[
		{"users":{"totalCount":3,"aggregate":{"count":3,"countDistinct":{"score":2},"max":{"score":7},"sum":{"score":17},"avg":{"score":5.6667}}}},
		{"users":{"totalCount":2,"aggregate":{"count":2,"countDistinct":{"score":1},"max":{"score":1},"sum":{"score":1},"avg":{"score":1}}}},
		{"users":{"totalCount":0,"aggregate":{"count":0,"countDistinct":{"score":0},"max":{"score":null},"sum":null,"avg":null}}},
		{"users":{"totalCount":1,"aggregate":{"count":1,"countDistinct":{"score":0},"max":{"score":null},"sum":null,"avg":null}}}]}}`)

	t.Run("a fragment merged with other fields", func(t *testing.T) {
		batched, single, _ := s.answers(t, "{teams{nodes{...F} edges{node{...F users{totalCount nodes{score}}}}}} fragment F on Teams{users{nodes{databaseId}}}", nil)
		assert.NotContains(t, single, `"errors"`)
		assert.JSONEq(t, single, batched)
	})

	// The rows of a page that starts at a cursor are parents of the next level too.
	t.Run("below a cursor page", func(t *testing.T) {
		data, _ := s.do(t.Context(), "{badges(first:1){edges{cursor}}}")
		start := regexp.MustCompile(`"cursor":"([^"]+)"`).FindStringSubmatch(data)[1]
		execStatements(t, db.DB, "INSERT INTO badges VALUES (1,3,1)")
		batched, single, statements := s.answers(t, "query($c:String){users(first:1){nodes{badges(first:5,after:$c){nodes{tag{badges{totalCount}}}}}}}", map[string]any{"c": start})
		assert.NotContains(t, single, `"errors"`)
		assert.Contains(t, single, `"totalCount":2`)
		assert.JSONEq(t, single, batched)
		assert.Equal(t, 5, statements)
	})
}

func TestVectorResultsAreBatched(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE docs (id INT PRIMARY KEY, v VECTOR(2))", "CREATE TABLE parts (id INT PRIMARY KEY, doc_id INT NOT NULL, KEY(doc_id), FOREIGN KEY(doc_id) REFERENCES docs(id))",
		"INSERT INTO docs VALUES (1,'[1,0]'),(2,'[1,1]'),(3,'[1,2]'),(4,'[1,3]')", "INSERT INTO parts VALUES (11,1),(12,1),(31,3)")
	executor := &countingExecutor{StandardExecutor: dbexec.NewStandardExecutor(db.DB)}
	built, err := schemarefresh.BuildSchema(t.Context(), schemarefresh.BuildSchemaConfig{
		Queryer: db.DB, Executor: executor, Databases: []schemarefresh.DatabaseBuildEntry{{Name: db.DatabaseName}}, Naming: naming.DefaultConfig(), VectorMaxTopK: 100,
	})
	require.NoError(t, err)
	s := storedKeySchema{built.GraphQLSchema, executor}
	batched, single, statements := s.answers(t, "{searchDocsByVVector(vector:[1,0],metric:L2,first:4){nodes{databaseId parts{totalCount nodes{databaseId}}} edges{node{parts{nodes{databaseId}}}}}}", nil)
	assert.NotContains(t, single, `"errors"`)
	assert.Contains(t, single, `{"databaseId":1,"parts":{"nodes":[{"databaseId":11},{"databaseId":12}],"totalCount":2}}`)
	assert.JSONEq(t, single, batched)
	assert.LessOrEqual(t, statements, 4)
}

// TiDB accepts 65,535 parameters in a statement. A filter that fits with one parent's key also works for many parents.
func TestLargestFilterIsBatched(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE teams (id INT PRIMARY KEY)", "CREATE TABLE users (id INT PRIMARY KEY, team_id INT NOT NULL, KEY(team_id), FOREIGN KEY(team_id) REFERENCES teams(id))",
		"CREATE TABLE places (a INT, b INT, PRIMARY KEY(a,b))", "CREATE TABLE tags (id INT PRIMARY KEY)",
		"CREATE TABLE place_tags (a INT, b INT, tag_id INT, PRIMARY KEY(a,b,tag_id), FOREIGN KEY(a,b) REFERENCES places(a,b), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"INSERT INTO teams VALUES (1),(2)", "INSERT INTO users VALUES (1,1),(2,1),(3,2)",
		"INSERT INTO places VALUES (1,1),(1,2)", "INSERT INTO tags VALUES (1),(2)", "INSERT INTO place_tags VALUES (1,1,1),(1,1,2),(1,2,2)")
	s := buildStoredKeySchema(t, db, nil)
	for _, tt := range []struct {
		name, query string
		keyColumns  int
	}{
		{"one key column", "query($in:[Int!]){teams{nodes{users(%s,where:{databaseId:{in:$in}}){totalCount nodes{databaseId}}}}}", 1},
		{"two key columns", "query($in:[Int!]){places{nodes{tags(%s,where:{databaseId:{in:$in}}){totalCount nodes{databaseId}}}}}", 2},
	} {
		for _, page := range []string{"first:1", "last:1"} {
			t.Run(tt.name+" "+page, func(t *testing.T) {
				// There is room for the keys of two parents, then of one, and then of none.
				spares := []int{1, 0, -1}
				if tt.keyColumns == 2 {
					spares = []int{2, 1, 0, -1}
				}
				for _, spare := range spares {
					values := make([]any, 65535-tt.keyColumns-spare)
					for i := range values {
						values[i] = i
					}
					batched, single, statements := s.answers(t, fmt.Sprintf(tt.query, page), map[string]any{"in": values})
					if spare < 0 {
						assert.Contains(t, single, "too many placeholders")
						assert.Contains(t, batched, "too many placeholders")
						continue
					}
					assert.NotContains(t, single, `"errors"`)
					assert.JSONEq(t, single, batched)
					want := 1 + 1 + 1
					if spare < tt.keyColumns {
						want = 1 + 2 + 2
					}
					assert.Equal(t, want, statements, "%d to spare", spare)
				}
			})
		}
	}
}

// Totals for some parents don't read the rows of the others, and more parents than fit in one statement need one more.
func TestTotalsReadOnlyTheirRows(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE digits (d INT PRIMARY KEY)", "INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)",
		"CREATE TABLE customers (id INT PRIMARY KEY)", "INSERT INTO customers SELECT 1+a.d+10*b.d+100*c.d FROM digits a,digits b,digits c",
		"CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL, total INT NOT NULL, KEY(customer_id), FOREIGN KEY(customer_id) REFERENCES customers(id))",
		"INSERT INTO orders SELECT (c.id-1)*20+a.d+10*b.d+1, c.id, a.d FROM customers c, digits a, digits b WHERE b.d<2",
		"CREATE TABLE items (id INT PRIMARY KEY, order_id INT NOT NULL, KEY(order_id), FOREIGN KEY(order_id) REFERENCES orders(id))",
		"INSERT INTO items SELECT id, id FROM orders WHERE id % 2 = 0", "ANALYZE TABLE customers, orders, items")
	s := buildStoredKeySchema(t, db, nil)
	for _, field := range []string{"totalCount", "aggregate{sum{total}}"} {
		_, errs := s.do(resolver.NewBatchingContext(t.Context()), "{customers(first:50){nodes{orders(first:1){"+field+"}}}}")
		require.Empty(t, errs)
		assert.Equal(t, 3, s.executor.statements)
		for _, step := range explainAnalyze(t, db, s.executor.last, s.executor.lastArgs) {
			if strings.Contains(step["id"], "Scan") && !strings.Contains(step["id"], "TableFullScan") {
				assert.Equal(t, "1000", step["actRows"], "%s: %v", field, step)
			} else {
				assert.NotContains(t, step["id"], "FullScan", field)
			}
		}
	}

	// 100 customers have 2,000 orders, so their items take two statements, and so do the counts of those.
	data, errs := s.do(resolver.NewBatchingContext(t.Context()), "{customers(first:100){nodes{orders(last:20){nodes{items{totalCount}}}}}}")
	require.Empty(t, errs)
	assert.Equal(t, 1+1+2+2, s.executor.statements)
	assert.Equal(t, 1000, strings.Count(data, `"totalCount":1`))
	assert.Equal(t, 1000, strings.Count(data, `"totalCount":0`))
}

func statementLimitHandler(t *testing.T, db *tidbcloud.TestDB, executor dbexec.QueryExecutor, limit int) http.Handler {
	t.Helper()
	manager, err := schemarefresh.NewManager(t.Context(), schemarefresh.Config{
		DB: db.DB, DatabaseName: db.DatabaseName, Executor: executor, MinInterval: time.Hour, MaxInterval: time.Hour,
	})
	require.NoError(t, err)
	return gqlhandler.New(gqlhandler.Config{
		Snapshots: manager, Executor: executor, MaxBodyBytes: gqlrequest.DefaultMaxBodyBytes, Limits: gqlrequest.DefaultLimits(), Timeout: 10 * time.Second, MaxStatements: limit,
	})
}

// A request that needs too many statements gets no data, saves nothing, and leaves the connection as it was.
func TestStatementLimit(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE owners (id INT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(20) NOT NULL)",
		"CREATE TABLE pets (id INT PRIMARY KEY AUTO_INCREMENT, owner_id INT NOT NULL, name VARCHAR(20) NOT NULL, FOREIGN KEY(owner_id) REFERENCES owners(id))",
		"INSERT INTO owners VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d')", "INSERT INTO pets VALUES (1,1,'x'),(2,1,'y'),(3,2,'z')")
	role := newTestRole(t, db)
	const limit = 4
	const tooMany = `{"data":null,"errors":[{"message":"the request needs more SQL statements than the limit of 4 (server.graphql_max_sql_statements)","locations":[],"extensions":{"code":"QUERY_LIMIT_EXCEEDED"}}]}`
	plain := openPool(t, limitedConnector(t, db, 10*time.Second, nil))
	page, _ := sendTo(t, statementLimitHandler(t, db, standardExecutor(plain), 0), "{pets(first:1){pageInfo{endCursor}}}")
	start := regexp.MustCompile(`"endCursor": ?"([^"]+)"`).FindStringSubmatch(page)[1]
	pets := func(n int) string { return strings.TrimSuffix(strings.Repeat(`{name:"new"},`, n), ",") }
	count := func(t *testing.T) (owners, pets int) {
		require.NoError(t, db.DB.QueryRow("SELECT (SELECT COUNT(*) FROM owners), (SELECT COUNT(*) FROM pets)").Scan(&owners, &pets))
		return owners, pets
	}

	for name, newExecutor := range map[string]func() (dbexec.QueryExecutor, func() [6]string){
		"standard": func() (dbexec.QueryExecutor, func() [6]string) {
			pool := openPool(t, limitedConnector(t, db, 10*time.Second, nil))
			return standardExecutor(pool), func() [6]string { return session(t, pool) }
		},
		"role": func() (dbexec.QueryExecutor, func() [6]string) {
			pool := openPool(t, limitedConnector(t, db, 10*time.Second, nil))
			return roleExecutor(pool, db, role), func() [6]string { return session(t, pool) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			executor, state := newExecutor()
			handler, before := statementLimitHandler(t, db, executor, limit), state()
			for _, tt := range []struct{ name, fits, over string }{
				{"aliases", "{a:owners{nodes{name}} b:owners{nodes{name}} c:owners{nodes{name}} d:owners{nodes{name}}}",
					"{a:owners{nodes{name}} b:owners{nodes{name}} c:owners{nodes{name}} d:owners{nodes{name}} e:owners{nodes{name}}}"},
				{"nested create", `mutation{createOwner(input:{name:"new",petsCreate:[` + pets(2) + `]}){__typename}}`, `mutation{createOwner(input:{name:"new",petsCreate:[` + pets(3) + `]}){__typename}}`},
				{"creates", `mutation{a:createOwner(input:{name:"new"}){__typename} b:createOwner(input:{name:"new"}){__typename}}`,
					`mutation{a:createOwner(input:{name:"new"}){__typename} b:createOwner(input:{name:"new"}){__typename} c:createOwner(input:{name:"new"}){__typename}}`},
				// Each owner needs a statement for its page.
				{"cursor pages", fmt.Sprintf("{owners(first:3){nodes{pets(first:1,after:%q){nodes{name}}}}}", start), fmt.Sprintf("{owners(first:4){nodes{pets(first:1,after:%q){nodes{name}}}}}", start)},
			} {
				t.Run(tt.name, func(t *testing.T) {
					owners, allPets := count(t)
					body, _ := sendTo(t, handler, tt.over)
					assert.JSONEq(t, tooMany, body)
					ownersAfter, petsAfter := count(t)
					assert.Equal(t, []int{owners, allPets}, []int{ownersAfter, petsAfter}, "nothing is saved")
					assert.Equal(t, before, state())

					body, _ = sendTo(t, handler, tt.fits)
					assert.NotContains(t, body, `"errors"`)
					assert.NotContains(t, body, "Error")
					assert.Equal(t, before, state())
				})
			}
		})
	}
}

// The past and the present are separate lists, also when the same fragment asks for both.
func TestTotalsWithAsOf(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	requireSnapshotReadSupport(t, db.DB)
	execStatements(t, db.DB, "CREATE TABLE teams (id INT PRIMARY KEY)", "CREATE TABLE users (id INT PRIMARY KEY, team_id INT NOT NULL, KEY(team_id), FOREIGN KEY(team_id) REFERENCES teams(id))",
		"INSERT INTO teams VALUES (1),(2),(3)", "INSERT INTO users VALUES (1,1),(2,1),(3,2)")
	var marker time.Time
	require.NoError(t, db.DB.QueryRow("SELECT NOW(6)").Scan(&marker))
	time.Sleep(time.Second)
	execStatements(t, db.DB, "DELETE FROM users WHERE id = 1", "INSERT INTO users VALUES (4,3)")

	pool := openPool(t, limitedConnector(t, db, 10*time.Second, nil))
	body, _ := sendTo(t, statementLimitHandler(t, db, standardExecutor(pool), 6), fmt.Sprintf(`{then:teams @asOf(time:%q){nodes{...F}} now:teams{nodes{...F}}}
		fragment F on Teams{users(last:1){totalCount nodes{databaseId}}}`, marker.UTC().Format(time.RFC3339Nano)))
	assert.JSONEq(t, `{"data":{
		"then":{"nodes":[{"users":{"totalCount":2,"nodes":[{"databaseId":2}]}},{"users":{"totalCount":1,"nodes":[{"databaseId":3}]}},{"users":{"totalCount":0,"nodes":[]}}]},
		"now":{"nodes":[{"users":{"totalCount":1,"nodes":[{"databaseId":2}]}},{"users":{"totalCount":1,"nodes":[{"databaseId":3}]}},{"users":{"totalCount":1,"nodes":[{"databaseId":4}]}}]}}}`, body)
}

func TestStatementLimitWithAsOf(t *testing.T) {
	requireIntegrationEnv(t)
	db := newItemsDB(t)
	requireSnapshotReadSupport(t, db.DB)
	var marker time.Time
	require.NoError(t, db.DB.QueryRow("SELECT NOW(6)").Scan(&marker))
	time.Sleep(time.Second)
	runSQL(t, db, "DELETE FROM items WHERE id > 1")
	then := fmt.Sprintf("@asOf(time:%q)", marker.UTC().Format(time.RFC3339Nano))

	pool := openPool(t, limitedConnector(t, db, 10*time.Second, nil))
	handler, before := statementLimitHandler(t, db, standardExecutor(pool), 2), session(t, pool)
	body, _ := sendTo(t, handler, "{a:items "+then+"{nodes{databaseId}} b:items{nodes{databaseId}}}")
	assert.JSONEq(t, `{"data":{"a":{"nodes":[{"databaseId":1},{"databaseId":2},{"databaseId":3}]},"b":{"nodes":[{"databaseId":1}]}}}`, body)
	body, _ = sendTo(t, handler, "{a:items "+then+"{nodes{databaseId}} b:items{nodes{databaseId}} c:items "+then+"{nodes{databaseId} totalCount}}")
	assert.Contains(t, body, "QUERY_LIMIT_EXCEEDED")
	assert.Equal(t, before, session(t, pool))
}

func TestStatementLimitSetting(t *testing.T) {
	requireIntegrationEnv(t)
	db := newItemsDB(t)
	cfg := buildBaseTestConfig(requestStartupPort)
	cfg.Database.Database = db.DatabaseName
	cfg.Server.GraphQLMaxSQLStatements = 1
	startTestAppWithConfig(t, cfg)
	assert.Empty(t, executeGraphQLHTTPRaw(t, requestStartupPort, "{items{nodes{databaseId}}}", nil, "").Errors)
	assert.Contains(t, executeGraphQLHTTPRaw(t, requestStartupPort, "{items{nodes{databaseId} totalCount}}", nil, "").RawBody, "server.graphql_max_sql_statements")
}
