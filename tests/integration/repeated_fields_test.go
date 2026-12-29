//go:build integration
// +build integration

package integration

import (
	"context"
	"encoding/json"
	"testing"

	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Repeated copies of a field return everything they ask for between them, without extra statements.
func TestRepeatedFields(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE companies (id INT PRIMARY KEY, size INT NULL, city VARCHAR(20) NULL)",
		"CREATE TABLE users (id INT PRIMARY KEY, company_id INT NOT NULL, name VARCHAR(20) NULL, age INT NULL, FOREIGN KEY (company_id) REFERENCES companies (id))",
		"INSERT INTO companies VALUES (1, 10, 'Leeds'), (2, 20, 'York')",
		"INSERT INTO users VALUES (1, 1, 'Ann', 31), (2, 1, 'Bob', 32), (3, 2, 'Cat', 33)")
	schema, executor := buildCountingSchema(t, db)

	for _, tt := range []struct {
		name, once, repeated string
		statements           int
	}{
		{
			"many-to-one, through fragments", "{users{nodes{company{databaseId size}}}}",
			"{users{nodes{...Header ...Body}}} fragment Header on Users{company{databaseId}} fragment Body on Users{company{size}}", 2,
		},
		{
			"one-to-many", "{companies{nodes{city users{nodes{name age}}}}}",
			"{companies{nodes{city users{nodes{name}} users{nodes{age}}}}}", 2,
		},
		{
			"root field", "{companies{nodes{databaseId size city}}}",
			"{companies{nodes{databaseId size}} companies{nodes{city}}}", 1,
		},
		{
			"aggregate, through fragments", "{companies{aggregate{count max{size city} sum{size}}}}",
			"{companies{aggregate{count max{size}} aggregate{max{...M} sum{size}}}} fragment M on CompaniesMaxFields{city}", 2,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			run := func(query string) string {
				executor.statements = 0
				result := graphql.Do(graphql.Params{Schema: schema, RequestString: query, Context: resolver.NewBatchingContext(context.Background())})
				require.Empty(t, result.Errors, query)
				body, err := json.Marshal(result.Data)
				require.NoError(t, err)
				assert.Equal(t, tt.statements, executor.statements, query)
				return string(body)
			}
			want := run(tt.once)
			assert.NotContains(t, want, "null")
			assert.Equal(t, want, run(tt.repeated))
		})
	}
}

// The note column has the same name as the object the mutation returns.
func TestMutationReturnsColumnNamedAfterItsType(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE notes (id INT PRIMARY KEY AUTO_INCREMENT, note VARCHAR(20) NULL, author VARCHAR(20) NULL)")
	schema, executor := buildMutationSchemaWithUUIDMappings(t, db, nil)

	created := executeMutation(t, schema, executor,
		`mutation{createNote(input:{note:"first",author:"Ann"}){...on CreateNoteSuccess{note{id note author}}}}`, nil)
	note := asMap(t, mutationResultField(t, created, "createNote")["note"])
	assert.Equal(t, "first", note["note"])
	assert.Equal(t, "Ann", note["author"])

	updated := executeMutation(t, schema, executor,
		`mutation($id:ID!){updateNote(id:$id,set:{note:"second"}){...on UpdateNoteSuccess{note{note author}}}}`, map[string]any{"id": note["id"]})
	note = asMap(t, mutationResultField(t, updated, "updateNote")["note"])
	assert.Equal(t, "second", note["note"])
	assert.Equal(t, "Ann", note["author"])
}
