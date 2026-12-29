//go:build integration
// +build integration

package integration

import (
	"context"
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
	executor := &countingExecutor{StandardExecutor: dbexec.NewStandardExecutor(db.DB)}
	result, err := schemarefresh.BuildSchema(context.Background(), schemarefresh.BuildSchemaConfig{
		Queryer:       db.DB,
		Executor:      executor,
		Databases:     []schemarefresh.DatabaseBuildEntry{{Name: db.DatabaseName}},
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
	schema, executor := buildCountingSchema(t, db)

	run := func(t *testing.T, ctx context.Context, query string) (string, int) {
		t.Helper()
		executor.statements = 0
		result := graphql.Do(graphql.Params{Schema: schema, RequestString: query, Context: ctx})
		require.Empty(t, result.Errors)
		data, err := json.MarshalIndent(result.Data, "", " ")
		require.NoError(t, err)
		return string(data), executor.statements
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
