//go:build integration
// +build integration

package integration

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/schemasnapshot"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests compare the whole generated GraphQL schema with a checked-in file, so that any change to the
// public API shows up as a diff. See "GraphQL Schema Snapshots" in tests/README.md.

func TestSchemaSnapshot_SingleDatabase(t *testing.T) {
	requireIntegrationEnv(t)

	testDB := tidbcloud.NewTestDB(t)
	testDB.LoadSchema(t, "../fixtures/schema_snapshot_schema.sql")

	schema := buildSnapshotSchema(t, testDB, schemarefresh.BuildSchemaConfig{
		// No Namespace: setting one, even for a single database, switches to the namespaced layout.
		Databases:          []schemarefresh.DatabaseBuildEntry{{Name: testDB.DatabaseName}},
		GlobalFilters:      schemafilter.Config{ScanViewsEnabled: true}, // Views are left out by default.
		UUIDColumns:        map[string][]string{"type_samples": {"external_id"}},
		TinyInt1IntColumns: map[string][]string{"type_samples": {"level"}},
	})

	require.Contains(t, schema.QueryType().Fields(), "authors", "tables should be directly on Query")
	require.Contains(t, schema.MutationType().Fields(), "createAuthor", "tables should be directly on Mutation")

	checkSchemaSnapshot(t, schema, "schema_single_database.graphql", testDB)
}

func TestSchemaSnapshot_Namespaced(t *testing.T) {
	requireIntegrationEnv(t)

	catalogDB := tidbcloud.NewTestDB(t)
	salesDB := tidbcloud.NewTestDB(t)
	execStatements(t, catalogDB.DB,
		`CREATE TABLE products (
			id INT NOT NULL AUTO_INCREMENT,
			name VARCHAR(100) NOT NULL,
			PRIMARY KEY (id)
		)`,
	)
	execStatements(t, salesDB.DB,
		`CREATE TABLE customers (
			id INT NOT NULL AUTO_INCREMENT,
			name VARCHAR(100) NOT NULL,
			PRIMARY KEY (id)
		)`,
		fmt.Sprintf(`CREATE TABLE orders (
			id INT NOT NULL AUTO_INCREMENT,
			customer_id INT NOT NULL,
			product_id INT NOT NULL,
			PRIMARY KEY (id),
			KEY idx_orders_customer (customer_id),
			KEY idx_orders_product (product_id),
			CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers (id),
			CONSTRAINT fk_orders_product FOREIGN KEY (product_id) REFERENCES %s.products (id)
		)`, quoteDatabaseName(catalogDB.DatabaseName)),
	)

	schema := buildSnapshotSchema(t, salesDB, schemarefresh.BuildSchemaConfig{
		Databases: []schemarefresh.DatabaseBuildEntry{
			{Name: catalogDB.DatabaseName, Namespace: "catalog"},
			{Name: salesDB.DatabaseName, Namespace: "sales"},
		},
	})

	queryFields := schema.QueryType().Fields()
	require.Len(t, queryFields, 3, "Query should have only the two namespaces and node")
	for _, name := range []string{"catalog", "sales", "node"} {
		require.Contains(t, queryFields, name)
	}
	require.Len(t, schema.MutationType().Fields(), 2, "Mutation should have only the two namespaces")

	checkSchemaSnapshot(t, schema, "schema_namespaced.graphql", catalogDB, salesDB)
}

// buildSnapshotSchema fills in the settings both snapshots share and builds the schema as the server does.
func buildSnapshotSchema(t *testing.T, testDB *tidbcloud.TestDB, cfg schemarefresh.BuildSchemaConfig) graphql.Schema {
	t.Helper()

	cfg.Queryer = testDB.DB
	cfg.Executor = dbexec.NewStandardExecutor(testDB.DB)
	cfg.Naming = naming.DefaultConfig()
	// Vector search needs an index by default, and a vector index needs TiFlash, which CI doesn't have.
	cfg.VectorRequireIndex = false
	cfg.VectorMaxTopK = 100

	result, err := schemarefresh.BuildSchema(context.Background(), cfg)
	require.NoError(t, err)
	return result.GraphQLSchema
}

func checkSchemaSnapshot(t *testing.T, schema graphql.Schema, file string, testDBs ...*tidbcloud.TestDB) {
	t.Helper()

	printed, err := schemasnapshot.Print(schema)
	require.NoError(t, err)
	for _, testDB := range testDBs {
		// Test databases have a new name each run, so a schema that included it could never match.
		assert.NotContains(t, printed, testDB.DatabaseName, "the schema should not include the database name")
	}
	if t.Failed() {
		return
	}

	update := os.Getenv("UPDATE_SCHEMA_SNAPSHOT") == "1"
	if err := schemasnapshot.Compare(filepath.Join("testdata", file), printed, update); err != nil {
		t.Fatal(err)
	}
}
