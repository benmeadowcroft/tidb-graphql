//go:build integration
// +build integration

package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"tidb-graphql/internal/config"
	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingExecutor counts the statements a query runs, and the rows it reads.
type countingExecutor struct {
	*dbexec.StandardExecutor
	statements int
	rows       int
}

func (e *countingExecutor) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	e.statements++
	rows, err := e.StandardExecutor.QueryContext(ctx, query, args...)
	return &countingRows{rows, &e.rows}, err
}

type countingRows struct {
	dbexec.Rows
	count *int
}

func (r *countingRows) Next() bool {
	more := r.Rows.Next()
	if more {
		*r.count++
	}
	return more
}

func buildCountingSchema(t *testing.T, db *tidbcloud.TestDB) (graphql.Schema, *countingExecutor) {
	t.Helper()
	return countingSchema(t, db.DB, db.DatabaseName, nil)
}

func buildKeySchema(t *testing.T, db *tidbcloud.TestDB, interpolate bool, uuidColumns map[string][]string) (graphql.Schema, *countingExecutor) {
	t.Helper()
	pool := db.OpenBinaryCollationPool(t, interpolate)
	var collation string
	require.NoError(t, pool.QueryRow("SELECT @@collation_connection").Scan(&collation))
	require.Equal(t, "utf8mb4_bin", collation)
	return countingSchema(t, pool, db.DatabaseName, uuidColumns)
}

func countingSchema(t *testing.T, pool *sql.DB, database string, uuidColumns map[string][]string) (graphql.Schema, *countingExecutor) {
	t.Helper()
	executor := &countingExecutor{StandardExecutor: dbexec.NewStandardExecutor(pool)}
	result, err := schemarefresh.BuildSchema(context.Background(), schemarefresh.BuildSchemaConfig{
		Queryer:       pool,
		UUIDColumns:   uuidColumns,
		Executor:      executor,
		Databases:     []schemarefresh.DatabaseBuildEntry{{Name: database}},
		GlobalFilters: schemafilter.Config{},
		Naming:        naming.DefaultConfig(),
		DefaultLimit:  100,
	})
	require.NoError(t, err)
	return result.GraphQLSchema, executor
}

// seedBatchingFixture creates 5 regions of 4 companies. Each company has 3 users, 2 tags and 2 memberships,
// except the last company of each region, which has none. Each user has 2 orders.
func seedBatchingFixture(t *testing.T, db *tidbcloud.TestDB) {
	t.Helper()
	db.LoadSchema(t, "../fixtures/batching_schema.sql")

	rows := map[string][]string{}
	add := func(table, format string, args ...any) {
		rows[table] = append(rows[table], "("+fmt.Sprintf(format, args...)+")")
	}
	for i := 1; i <= 4; i++ {
		add("tags", "%d, 'tag %d'", i, i)
		add("people", "%d, 'person %d'", i, i)
		// The same city number is used in two countries.
		add("places", "%d, %d, 'place %d'", i%2+1, i/3+1, i)
		add("visits", "%d, %d, %d, 'visit %d'", i, i%2+1, i/3+1, i)
	}
	for r := 1; r <= 5; r++ {
		add("regions", "%d, 'region %d'", r, r)
		for c := 1; c <= 4; c++ {
			company := r*10 + c
			add("companies", "%d, %d, 'company %d'", company, r, company)
			if c == 4 {
				continue
			}
			// Neighbouring companies share a tag and a person, so two groups can lead to the same row.
			for i := 0; i < 2; i++ {
				add("company_tags", "%d, %d", company, (company+i)%4+1)
				add("company_places", "%d, %d, %d", company, i+1, c%2+1)
				add("memberships", "%d, %d, 'level %d'", company, (company+i)%4+1, i)
			}
			for u := 1; u <= 3; u++ {
				user := company*10 + u
				add("users", "%d, %d, 'user %d'", user, company, user)
				add("orders", "%d, %d, %d", user*10+1, user, u)
				add("orders", "%d, %d, %d", user*10+2, user, u*2)
			}
		}
	}
	add("posts", "1, 111, 211")
	add("posts", "2, 112, 212")
	add("posts", "3, 113, NULL")

	var statements []string
	for _, table := range []string{"regions", "companies", "users", "orders", "tags", "company_tags", "people", "memberships", "posts", "places", "company_places", "visits"} {
		statements = append(statements, "INSERT INTO "+table+" VALUES "+strings.Join(rows[table], ", "))
	}
	execStatements(t, db.DB, statements...)
}

// TestBatchingMatchesUnbatched runs each query with and without batching. The responses must be the same, and the
// batched run must not need more statements than expected.
func TestBatchingMatchesUnbatched(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	seedBatchingFixture(t, db)
	// Both junction columns also occur on the target. Its score is unrelated to the tag score.
	execStatements(t, db.DB,
		"CREATE TABLE articles (id INT PRIMARY KEY)",
		"CREATE TABLE labels (tag_id INT PRIMARY KEY, score INT NOT NULL, INDEX(score,tag_id))",
		"CREATE TABLE article_labels (score INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(score,tag_id), FOREIGN KEY(score) REFERENCES articles(id), FOREIGN KEY(tag_id) REFERENCES labels(tag_id))",
		"INSERT INTO articles VALUES (41),(42)", "INSERT INTO labels VALUES (5,10),(6,20)",
		"INSERT INTO article_labels VALUES (41,5),(41,6),(42,6)",
		"CREATE TABLE districts (code VARCHAR(20) COLLATE utf8mb4_general_ci, region INT, label INT, PRIMARY KEY(code,region))",
		"CREATE TABLE stops (id INT PRIMARY KEY, district_id VARCHAR(20) COLLATE utf8mb4_general_ci, region INT, FOREIGN KEY(district_id,region) REFERENCES districts(code,region))",
		"INSERT INTO districts VALUES ('ann',1,10),('ann',2,20)",
		"INSERT INTO stops VALUES (1,'ANN',2),(2,'Ann',1),(3,'ann',2)",
		"CREATE TABLE owners (code VARCHAR(20) COLLATE utf8mb4_general_ci PRIMARY KEY)",
		"CREATE TABLE pets (id INT PRIMARY KEY, owner_id VARCHAR(20) COLLATE utf8mb4_general_ci, FOREIGN KEY(owner_id) REFERENCES owners(code))",
		"CREATE TABLE owner_labels (owner_code VARCHAR(20) COLLATE utf8mb4_general_ci, tag_id INT, PRIMARY KEY(owner_code,tag_id), FOREIGN KEY(owner_code) REFERENCES owners(code), FOREIGN KEY(tag_id) REFERENCES labels(tag_id))",
		"CREATE TABLE adoptions (owner_code VARCHAR(20) COLLATE utf8mb4_general_ci, article_id INT, notes VARCHAR(20), PRIMARY KEY(owner_code,article_id), FOREIGN KEY(owner_code) REFERENCES owners(code), FOREIGN KEY(article_id) REFERENCES articles(id))",
		"INSERT INTO owners VALUES ('ann'),('bob')", "INSERT INTO pets VALUES (11,'ANN'),(12,'ann'),(13,'bob')",
		"INSERT INTO owner_labels VALUES ('ANN',5),('bob',6)", "INSERT INTO adoptions VALUES ('ANN',41,'a'),('bob',42,'b')")
	for _, mode := range batchDriverModes {
		t.Run(mode.name, func(t *testing.T) {
			schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
			checkBatchingMatchesUnbatched(t, schema, executor)
		})
	}
}

var batchDriverModes = []struct {
	name        string
	interpolate bool
}{{"prepared", false}, {"interpolated", true}}

func checkBatchingMatchesUnbatched(t *testing.T, schema graphql.Schema, executor *countingExecutor) {
	t.Helper()

	run := func(t *testing.T, ctx context.Context, query string) (string, int) {
		t.Helper()
		executor.statements = 0
		result := graphql.Do(graphql.Params{Schema: schema, RequestString: query, Context: ctx})
		require.Empty(t, result.Errors)
		data, err := json.MarshalIndent(result.Data, "", " ")
		require.NoError(t, err)
		return string(data), executor.statements
	}

	for _, tc := range []struct {
		name, query, expected string
		statements            int
	}{
		{"keys shared", "{ articles { nodes { labels { nodes { tagId score } } } } }",
			`{"articles":{"nodes":[{"labels":{"nodes":[{"tagId":5,"score":10},{"tagId":6,"score":20}]}},{"labels":{"nodes":[{"tagId":6,"score":20}]}}]}}`, 2},
		{"keys totals", "{ articles { nodes { labels(where:{score:{gt:0}}, orderBy:[{score:DESC}]) { nodes { score } totalCount aggregate { sum { score } } } } } }",
			`{"articles":{"nodes":[{"labels":{"nodes":[{"score":20},{"score":10}],"totalCount":2,"aggregate":{"sum":{"score":30}}}},{"labels":{"nodes":[{"score":20}],"totalCount":1,"aggregate":{"sum":{"score":20}}}}]}}`, 6},
		{"keys children", "{ owners { nodes { code pets { nodes { databaseId } } } } }",
			`{"owners":{"nodes":[{"code":"ann","pets":{"nodes":[{"databaseId":11},{"databaseId":12}]}},{"code":"bob","pets":{"nodes":[{"databaseId":13}]}}]}}`, 2},
		{"keys junctions", "{ owners { nodes { labels { nodes { score } } adoptions { nodes { notes } } } } }",
			`{"owners":{"nodes":[{"labels":{"nodes":[{"score":10}]},"adoptions":{"nodes":[{"notes":"a"}]}},{"labels":{"nodes":[{"score":20}]},"adoptions":{"nodes":[{"notes":"b"}]}}]}}`, 3},
		{"keys composite collation", "{ stops { nodes { district { label } } } }",
			`{"stops":{"nodes":[{"district":{"label":20}},{"district":{"label":10}},{"district":{"label":20}}]}}`, 2},
		{"keys inverse", "{ pets { nodes { owner { code } } } }",
			`{"pets":{"nodes":[{"owner":{"code":"ann"}},{"owner":{"code":"ann"}},{"owner":{"code":"bob"}}]}}`, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, direct := run(t, context.Background(), tc.query)
			assert.JSONEq(t, tc.expected, want)
			got, count := run(t, resolver.NewBatchingContext(context.Background()), tc.query)
			t.Logf("statements direct=%d batched=%d", direct, count)
			assert.JSONEq(t, tc.expected, got)
			assert.LessOrEqual(t, count, tc.statements)
		})
	}
	const companies = "{ regions { nodes { databaseId companies { nodes { databaseId %s } } } } }"
	below := func(selection string) string { return fmt.Sprintf(companies, selection) }

	tests := []struct {
		name          string
		query         string
		maxStatements int
	}{
		{"one-to-many", below("users { nodes { databaseId name } }"), 3},
		{"many-to-many", below("tags { nodes { databaseId name } }"), 3},
		{"edge list", below("memberships { nodes { personId roleLevel } }"), 3},
		{"edge list, then to-one", below("memberships { nodes { roleLevel person { name } } }"), 4},
		{"four levels", below("users { nodes { databaseId orders { nodes { databaseId total } } } }"), 4},
		{"edges", "{ regions { edges { node { companies { edges { cursor node { databaseId users { edges { node { databaseId } } } } } } } } } }", 3},
		{"nodes and edges together", below("users { nodes { databaseId orders { nodes { databaseId } } } edges { node { databaseId orders { nodes { databaseId } } } } }"), 4},
		{"three lists, then to-one", below("users { nodes { databaseId company { name } } }"), 4},
		{"a shared row reached from many parents", below("tags { nodes { databaseId companies { nodes { databaseId } } } }"), 4},
		{"two root aliases", "{ a: regions(first: 2) { nodes { companies { nodes { databaseId users { nodes { databaseId } } } } } } " +
			"b: regions(where: {databaseId: {gt: 2}}) { nodes { companies { nodes { databaseId users { nodes { databaseId } } } } } } }", 6},
		{"aliases with different arguments", below("some: users(first: 1) { nodes { databaseId } pageInfo { hasNextPage } } all: users { nodes { databaseId } }"), 4},
		{"aliases with different columns", below("ids: users { nodes { databaseId } } names: users { nodes { name } }"), 4},
		{"aliases with different levels below", below("a: users { nodes { databaseId orders { nodes { total } } } } b: users { nodes { databaseId orders(first: 1) { nodes { total } } } }"), 5},
		{"page size", "{ regions { nodes { companies(first: 2) { nodes { databaseId users(first: 2) { nodes { databaseId orders(first: 1) { nodes { databaseId } } } pageInfo { hasNextPage } } } } } } }", 4},
		{"empty page", below("users(first: 0) { nodes { databaseId } pageInfo { hasNextPage } }"), 3},
		{"filter and order", below("users(where: {companyId: {in: [11, 21, 31]}}, orderBy: [{databaseId: DESC}]) { nodes { databaseId } }"), 3},
		{"composite key, many-to-many", below("places { nodes { name companies { nodes { databaseId places { nodes { name } } } } } }"), 5},
		{"composite key, edge list", below("places { nodes { name visits { nodes { notes person { name } } } } }"), 5},
		{"two links to one table", "{ posts { nodes { databaseId author { name } editor { name } } } }", 3},
		{"total count", below("users(first: 1) { totalCount nodes { databaseId } }"), 23},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want, _ := run(t, context.Background(), tt.query)
			got, statements := run(t, resolver.NewBatchingContext(context.Background()), tt.query)
			assert.Equal(t, want, got)
			assert.LessOrEqual(t, statements, tt.maxStatements, "statements")
		})
	}

	// The comparison above means little if the data is missing.
	data, _ := run(t, context.Background(), below("users { nodes { name } }"))
	assert.Equal(t, 45, strings.Count(data, `"name": "user `))
}

// Each of two databases has an events table that refers to accounts. The first refers to it twice, so its field gets
// a longer name.
func TestBatchingKeepsRelationshipsApartAcrossDatabases(t *testing.T) {
	requireIntegrationEnv(t)
	mainDB, first, second := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)

	accounts := quoteDatabaseName(mainDB.DatabaseName) + ".accounts(id)"
	execStatements(t, mainDB.DB,
		"CREATE TABLE accounts (id BIGINT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
		"INSERT INTO accounts VALUES (1, 'one'), (2, 'two')")
	execStatements(t, first.DB,
		fmt.Sprintf(`CREATE TABLE events (id BIGINT PRIMARY KEY, account_id BIGINT NOT NULL, other_id BIGINT NULL, label VARCHAR(20) NOT NULL,
			CONSTRAINT fk_account FOREIGN KEY (account_id) REFERENCES %s,
			CONSTRAINT fk_other FOREIGN KEY (other_id) REFERENCES %s)`, accounts, accounts),
		"INSERT INTO events VALUES (1, 1, NULL, 'first'), (2, 2, NULL, 'first')")
	execStatements(t, second.DB,
		fmt.Sprintf(`CREATE TABLE events (id BIGINT PRIMARY KEY, account_id BIGINT NOT NULL, label VARCHAR(20) NOT NULL,
			CONSTRAINT fk_account FOREIGN KEY (account_id) REFERENCES %s)`, accounts),
		"INSERT INTO events VALUES (1, 1, 'second'), (2, 2, 'second')")

	cfg := buildBaseTestConfig(18097)
	cfg.Database.Database = mainDB.DatabaseName
	cfg.Database.Databases = []config.DatabaseEntryConfig{
		{Name: mainDB.DatabaseName, Namespace: "main"},
		{Name: first.DatabaseName, Namespace: "first"},
		{Name: second.DatabaseName, Namespace: "second"},
	}
	_, _, _ = startTestAppWithConfig(t, cfg)

	data := executeGraphQLHTTP(t, cfg.Server.Port,
		"{ main { accounts { nodes { name events { nodes { label } } accountEvents { nodes { label } } } } } }")
	nodes := asConnectionNodes(t, asMap(t, data["main"])["accounts"])
	require.Len(t, nodes, 2)
	for _, node := range nodes {
		account := asMap(t, node)
		for field, want := range map[string]string{"events": "second", "accountEvents": "first"} {
			events := asConnectionNodes(t, account[field])
			require.Len(t, events, 1, field)
			assert.Equal(t, want, asMap(t, events[0])["label"], field)
		}
	}
}

// TestBatchKeyTypes compares the same bindings through the real row scanner
// and both relationship directions. The result contains no key scalars, so
// display formatting cannot hide a wrong match.
func TestBatchKeyTypes(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range []struct{ name, typ, a, b, x, y string }{
		{"unsigned", "BIGINT UNSIGNED", "18446744073709551614", "18446744073709551615", "", ""},
		{"decimal", "DECIMAL(30,3)", "999999999999999999999.101", "999999999999999999999.102", "", ""},
		{"binary", "VARCHAR(20) COLLATE utf8mb4_bin", "'ANN'", "'ann'", "", ""},
		{"accent", "VARCHAR(20) COLLATE utf8mb4_unicode_ci", "'ann'", "'bob'", "'ÁNN'", "'bob '"},
		{"uuid", "BINARY(16)", "x'12345678123442348234000000000001'", "x'12345678123442348234000000000002'", "", ""},
		{"bytes", "BINARY(16)", "x'00ff'", "x'01ff'", "", ""},
		{"date", "DATE", "'2000-01-01'", "'2001-01-01'", "", ""},
		{"time", "TIME", "'01:02:03'", "'02:03:04'", "", ""},
		{"datetime", "DATETIME", "'2000-01-01 01:02:03'", "'2001-01-01 02:03:04'", "", ""},
		{"timestamp", "TIMESTAMP", "'2000-01-01 01:02:03'", "'2001-01-01 02:03:04'", "", ""},
		{"year", "YEAR", "2000", "2001", "", ""},
		{"float", "FLOAT", "1.25", "2.5", "", ""},
		{"double", "DOUBLE", "1.25", "2.5", "", ""},
		{"enum", "ENUM('a','b')", "'a'", "'b'", "", ""},
		{"set", "SET('a','b')", "'a'", "'b'", "", ""},
		{"bit", "BIT(8)", "0", "1", "", ""},
		{"boolean", "TINYINT(1)", "0", "1", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			if tc.x == "" {
				tc.x, tc.y = tc.a, tc.b
			}
			execStatements(t, db.DB,
				"CREATE TABLE owners (code "+tc.typ+" PRIMARY KEY, label INT NOT NULL)",
				"CREATE TABLE pets (id INT PRIMARY KEY, owner_id "+tc.typ+" NOT NULL, FOREIGN KEY(owner_id) REFERENCES owners(code))",
				"INSERT INTO owners VALUES ("+tc.a+",10),("+tc.b+",20)",
				"INSERT INTO pets VALUES (11,"+tc.x+"),(12,"+tc.y+")")
			if tc.name == "boolean" || tc.name == "bit" {
				execStatements(t, db.DB, "INSERT INTO owners VALUES (2,30)", "INSERT INTO pets VALUES (13,2)")
			}
			var uuidColumns map[string][]string
			if tc.name == "uuid" {
				uuidColumns = map[string][]string{"owners": {"code"}, "pets": {"owner_id"}}
			}
			for _, mode := range batchDriverModes {
				t.Run(mode.name, func(t *testing.T) {
					schema, executor := buildKeySchema(t, db, mode.interpolate, uuidColumns)
					checkBatchKeyType(t, tc.name, schema, executor)
				})
			}
		})
	}
}

func checkBatchKeyType(t *testing.T, name string, schema graphql.Schema, executor *countingExecutor) {
	t.Helper()
	if name == "uuid" {
		result := graphql.Do(graphql.Params{Schema: schema, RequestString: "{ pets { nodes { owner { code } } } }", Context: resolver.NewBatchingContext(t.Context())})
		require.Empty(t, result.Errors)
		data, err := json.Marshal(result.Data)
		require.NoError(t, err)
		assert.JSONEq(t, `{"pets":{"nodes":[{"owner":{"code":"12345678-1234-4234-8234-000000000001"}},{"owner":{"code":"12345678-1234-4234-8234-000000000002"}}]}}`, string(data))
	}
	if name == "decimal" || name == "unsigned" {
		// Request each lazy field separately so a cached aggregate count
		// cannot hide an incorrect count predicate.
		for _, totals := range []struct{ field, expected string }{
			{"totalCount", `{"owners":{"nodes":[{"pets":{"totalCount":1}},{"pets":{"totalCount":1}}]}}`},
			{"aggregate { sum { databaseId } }", `{"owners":{"nodes":[{"pets":{"aggregate":{"sum":{"databaseId":11}}}},{"pets":{"aggregate":{"sum":{"databaseId":12}}}}]}}`},
		} {
			query := "{ owners { nodes { pets { " + totals.field + " } } } }"
			for i, ctx := range []context.Context{context.Background(), resolver.NewBatchingContext(context.Background())} {
				executor.statements = 0
				result := graphql.Do(graphql.Params{Schema: schema, RequestString: query, Context: ctx})
				require.Empty(t, result.Errors)
				data, err := json.Marshal(result.Data)
				require.NoError(t, err)
				assert.JSONEq(t, totals.expected, string(data))
				assert.Equal(t, 5-i, executor.statements)
			}
		}
	}
	for direction, q := range []struct{ query, expected string }{
		{"{ owners { nodes { label pets { nodes { databaseId } } } } }", `{"owners":{"nodes":[{"label":10,"pets":{"nodes":[{"databaseId":11}]}},{"label":20,"pets":{"nodes":[{"databaseId":12}]}}]}}`},
		{"{ pets { nodes { owner { label } } } }", `{"pets":{"nodes":[{"owner":{"label":10}},{"owner":{"label":20}}]}}`},
	} {
		// Existing BIT bindings compare both byte strings to zero. Preserve
		// the direct behaviour until raw keys are handled separately.
		if name == "bit" {
			q.expected = []string{
				`{"owners":{"nodes":[{"label":10,"pets":{"nodes":[{"databaseId":11}]}},{"label":20,"pets":{"nodes":[{"databaseId":11}]}},{"label":30,"pets":{"nodes":[{"databaseId":11}]}}]}}`,
				`{"pets":{"nodes":[{"owner":{"label":10}},{"owner":{"label":10}},{"owner":{"label":10}}]}}`,
			}[direction]
		}
		// The existing boolean conversion maps both 1 and 2 to true.
		if name == "boolean" {
			q.expected = []string{
				`{"owners":{"nodes":[{"label":10,"pets":{"nodes":[{"databaseId":11}]}},{"label":20,"pets":{"nodes":[{"databaseId":12}]}},{"label":30,"pets":{"nodes":[{"databaseId":12}]}}]}}`,
				`{"pets":{"nodes":[{"owner":{"label":10}},{"owner":{"label":20}},{"owner":{"label":20}}]}}`,
			}[direction]
		}
		for i, ctx := range []context.Context{context.Background(), resolver.NewBatchingContext(context.Background())} {
			executor.statements = 0
			result := graphql.Do(graphql.Params{Schema: schema, RequestString: q.query, Context: ctx})
			data, err := json.Marshal(result.Data)
			require.NoError(t, err)
			// SET already fails in v0.14.0 batches. The driver rejects
			// the scanner's []string, while direct predicates expand it.
			if name == "set" && i == 1 {
				require.Len(t, result.Errors, direction+1)
				for _, e := range result.Errors {
					assert.Contains(t, e.Message, "unsupported type []string")
				}
				assert.Equal(t, 2, executor.statements)
				continue
			}
			assert.Empty(t, result.Errors)
			assert.JSONEq(t, q.expected, string(data))
			if i == 1 {
				assert.Equal(t, 2, executor.statements)
			}
		}
	}
}

func TestBatchAfterSchemaRefresh(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	pool := db.OpenBinaryCollationPool(t, false)
	execStatements(t, db.DB,
		"CREATE TABLE owners (code VARCHAR(20) COLLATE utf8mb4_general_ci PRIMARY KEY)",
		"INSERT INTO owners VALUES ('ann'),('bob')")
	executor := &countingExecutor{StandardExecutor: dbexec.NewStandardExecutor(pool)}
	manager, err := schemarefresh.NewManager(t.Context(), schemarefresh.Config{
		DB: pool, DatabaseName: db.DatabaseName, Executor: executor, Naming: naming.DefaultConfig(),
	})
	require.NoError(t, err)
	before := manager.CurrentSnapshot()
	execStatements(t, db.DB,
		"CREATE TABLE pets (id INT PRIMARY KEY, owner_id VARCHAR(20) COLLATE utf8mb4_general_ci, FOREIGN KEY(owner_id) REFERENCES owners(code))",
		"INSERT INTO pets VALUES (11,'ANN'),(12,'bob')")
	require.NoError(t, manager.RefreshNowContext(t.Context()))
	after := manager.CurrentSnapshot()
	require.NotSame(t, before, after)
	require.Empty(t, findTable(t, before.DBSchema, "owners").Relationships)
	executor.statements = 0
	result := graphql.Do(graphql.Params{Schema: *after.Schema, RequestString: "{ owners { nodes { code pets { nodes { databaseId } } } } }", Context: resolver.NewBatchingContext(t.Context())})
	require.Empty(t, result.Errors)
	data, err := json.Marshal(result.Data)
	require.NoError(t, err)
	assert.JSONEq(t, `{"owners":{"nodes":[{"code":"ann","pets":{"nodes":[{"databaseId":11}]}},{"code":"bob","pets":{"nodes":[{"databaseId":12}]}}]}}`, string(data))
	assert.Equal(t, 2, executor.statements)
}
