package resolver

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/gqlvalidate"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/junction"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemanaming"
	"tidb-graphql/internal/tablekey"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	sqlTable   = regexp.MustCompile(`(?ms)^CREATE TABLE (\w+) \(\n(.*?)^\)`)
	sqlColumn  = regexp.MustCompile(`(?m)^  (\w+) +(BIGINT|INT|VARCHAR|TEXT|DATE|TIMESTAMP|DECIMAL|BOOLEAN|ENUM|SET|VECTOR)\b(\([^)]*\))?(.*)`)
	sqlKey     = regexp.MustCompile(`(PRIMARY|UNIQUE)? ?KEY (\w+)? ?\(([^)]*)\)`)
	sqlForeign = regexp.MustCompile(`FOREIGN KEY \((\w+)\) REFERENCES (?:(\w+)\.)?(\w+)\((\w+)\)`)
	quoted     = regexp.MustCompile(`'(\w+)'`)
)

// tutorialSchema builds the schema for the databases used in the docs, from the SQL files that create them. It
// understands only as much SQL as they use.
func tutorialSchema(t *testing.T, namespaced bool) *fieldRunner {
	t.Helper()
	const store, shipping = "tidb_graphql_tutorial", "tidb_graphql_shipping"
	files := []struct{ database, name string }{{store, "sample-data.sql"}, {store, "sample-data-vectors.sql"}}
	cfg := ResolverConfig{Naming: naming.DefaultConfig(), Filters: schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}}}
	if namespaced {
		files = append(files, struct{ database, name string }{shipping, "sample-data-multi-db.sql"})
		cfg.NamespacedRoot, cfg.NamespaceMap = true, map[string]string{store: "store", shipping: "shipping"}
	}
	databases := map[string]*introspection.Schema{store: {}, shipping: {}}
	for _, file := range files {
		dbSchema := databases[file.database]
		sql, err := os.ReadFile("../../docs/tutorials/" + file.name)
		require.NoError(t, err)
		for _, create := range sqlTable.FindAllStringSubmatch(string(sql), -1) {
			table := introspection.Table{Name: create[1]}
			if namespaced {
				table.Key = tablekey.TableKey{Database: file.database, Table: create[1]}
			}
			for _, c := range sqlColumn.FindAllStringSubmatch(create[2], -1) {
				column := introspection.Column{Name: c[1], DataType: strings.ToLower(c[2]), ColumnType: strings.ToLower(c[2] + c[3]), IsNullable: !strings.Contains(c[4], "NOT NULL"), HasDefault: strings.Contains(c[4], "DEFAULT"), IsAutoRandom: strings.Contains(c[4], "AUTO_RANDOM"), IsGenerated: strings.Contains(c[4], " AS (")}
				if strings.Contains(c[4], "PRIMARY KEY") {
					column.IsPrimaryKey, column.IsNullable = true, false
					table.Indexes = append(table.Indexes, introspection.Index{Name: "PRIMARY", Unique: true, Columns: []string{c[1]}})
				}
				for _, value := range quoted.FindAllStringSubmatch(c[3], -1) {
					column.EnumValues = append(column.EnumValues, value[1])
				}
				if c[2] == "VECTOR" {
					column.VectorDimension = 8
				}
				table.Columns = append(table.Columns, column)
			}
			for _, key := range sqlKey.FindAllStringSubmatch(strings.ReplaceAll(create[2], "FOREIGN KEY", ""), -1) {
				index := introspection.Index{Name: key[2], Unique: key[1] != "", Columns: strings.Split(key[3], ", ")}
				if key[1] == "PRIMARY" {
					index.Name = "PRIMARY"
					for i := range table.Columns {
						table.Columns[i].IsPrimaryKey = slices.Contains(index.Columns, table.Columns[i].Name)
					}
				}
				if index.Name != "" {
					table.Indexes = append(table.Indexes, index)
				}
			}
			for _, key := range sqlForeign.FindAllStringSubmatch(create[2], -1) {
				table.ForeignKeys = append(table.ForeignKeys, introspection.ForeignKey{ColumnName: key[1], ReferencedDatabase: key[2], ReferencedTable: key[3], ReferencedColumn: key[4], ConstraintName: create[1] + key[1]})
			}
			dbSchema.Tables = append(dbSchema.Tables, table)
		}
	}
	namer := naming.New(naming.DefaultConfig(), nil)
	dbSchema := &introspection.Schema{Junctions: introspection.JunctionMap{}}
	for _, name := range []string{store, shipping} { // as schemarefresh.BuildSchema does
		junctions := junction.ClassifyJunctions(databases[name]).ToIntrospectionMap()
		require.NoError(t, introspection.RebuildRelationshipsWithJunctions(context.Background(), databases[name], namer, junctions))
		dbSchema.Tables = append(dbSchema.Tables, databases[name].Tables...)
		maps.Copy(dbSchema.Junctions, junctions)
	}
	require.NoError(t, introspection.ResolveCrossDatabaseRelationships(dbSchema, namer))
	schemanaming.ApplyWithNamespaces(dbSchema, namer, cfg.NamespaceMap, nil)
	r := NewResolverWithConfig(&onesDB{}, dbSchema, 0, cfg)
	r.SetVectorSearchConfig(VectorSearchConfig{RequireIndex: false, MaxTopK: 100, DefaultFirst: 10})
	schema, err := r.BuildGraphQLSchema()
	require.NoError(t, err)
	return &fieldRunner{&onesDB{}, schema, r.Costs(&schema)}
}

// Every query in the docs that uses the tutorial tables is valid and accepted by the default limits. A search by text is
// checked as a search by vector.
func TestQueriesInDocsAreWithinTheDefaultLimits(t *testing.T) {
	schemas := []*fieldRunner{tutorialSchema(t, false), tutorialSchema(t, true)}
	pages := []string{"../../README.md"}
	for _, pattern := range []string{"../../docs/*/*.md", "../../examples/*/*/README.md"} {
		found, err := filepath.Glob(pattern)
		require.NoError(t, err)
		pages = append(pages, found...)
	}
	placeholders := strings.NewReplacer("<orderId>", "1", "<productId>", "1")
	queryText := regexp.MustCompile(`queryText: "[^"]*"`) // which needs a column that makes its own embeddings
	block := regexp.MustCompile("(?s)```graphql\n(.*?)```")
	checked := 0
	for _, page := range pages {
		text, err := os.ReadFile(page)
		require.NoError(t, err)
		for _, found := range block.FindAllStringSubmatch(string(text), -1) {
			sample := queryText.ReplaceAllString(placeholders.Replace(found[1]), "vector: [1]")
			if strings.HasPrefix(sample, "type ") || strings.HasPrefix(sample, "...") || strings.HasPrefix(sample, "aggregate") {
				continue // part of a schema or a query
			}
			for _, query := range strings.Split(sample, "\n\n# Works across namespaces too:\n") {
				request := gqlrequest.AnalyzeEnvelope(gqlrequest.Envelope{Query: query}, gqlrequest.DefaultLimits())
				require.Nil(t, request.Rejected, "%s: %s", page, query)
				require.NoError(t, request.ParseError, "%s: %s", page, query)
				require.NotNil(t, request.Operation, "%s: %s", page, query)
				known := false
				var invalid []string
				for _, f := range schemas {
					errs := gqlvalidate.Validate(&f.schema, request.Document)
					for _, err := range errs {
						invalid = append(invalid, err.Message)
					}
					if len(errs) == 0 {
						known = true
						assert.Nil(t, f.costs.Check(request, gqlcost.DefaultLimits()), "%s: %s", page, query)
						t.Logf("%+v %s: %.60q", f.costs.Cost(request), page, query)
					}
				}
				// These use tables that aren't in the tutorial.
				if madeUp := regexp.MustCompile(`^{\s*(files|posts)\(|\bposts: {`).MatchString(query); madeUp {
					continue
				}
				assert.True(t, known, "%s: this isn't valid: %s\n%s", page, query, strings.Join(invalid, "\n"))
				checked++
			}
		}
	}
	assert.Greater(t, checked, 50)
}

// The defaults are high enough for an ordinary page of data. The costs are recorded so that a change to them shows up.
func TestDefaultLimits(t *testing.T) {
	f := tutorialSchema(t, false)
	const order = "id databaseId status total createdAt lastUpdated"
	const item = "id quantity unitPrice orderId productId"
	const product = "product{sku name price tags createdAt}"
	tests := []struct {
		name, query string
		want        gqlcost.Cost
		ok          bool
	}{
		{"every column of a full page", "{orders{nodes{" + order + "} pageInfo{hasNextPage endCursor} totalCount}}", gqlcost.Cost{Depth: 2, Rows: 100, Complexity: 606}, true},
		{"a dashboard", "{orders(first:10){nodes{" + order + " user{fullName email}}} users(first:10){nodes{fullName orders(first:5){totalCount nodes{" + order + "}}}} products(first:20){nodes{sku name categories(first:5){nodes{name}}}}}", gqlcost.Cost{Depth: 3, Rows: 200, Complexity: 616}, true},
		{"25 orders with their items and products", "{orders(first:25){nodes{" + order + " user{fullName email} orderItems(first:25){nodes{" + item + " " + product + "}}}}}", gqlcost.Cost{Depth: 4, Rows: 1300, Complexity: 7152}, true},
		{"two full lists", "{orders{nodes{" + order + " orderItems{nodes{" + item + " " + product + "}}}}}", gqlcost.Cost{Depth: 4, Rows: 20100, Complexity: 110802}, true},
		{"two full lists as edges", "{orders{edges{cursor node{" + order + " orderItems{edges{cursor node{" + item + " " + product + "}}}}}}}", gqlcost.Cost{Depth: 4, Rows: 20100, Complexity: 131002}, true},
		{"two full lists, twice", "{a:orders{nodes{orderItems{nodes{" + item + " " + product + "}}}} b:orders{nodes{orderItems{nodes{" + item + " " + product + "}}}}}", gqlcost.Cost{Depth: 4, Rows: 40200, Complexity: 220404}, true},
		{"three lists of 40", "{users(first:40){nodes{fullName orders(first:40){nodes{" + order + " orderItems(first:40){nodes{" + item + "}}}}}}}", gqlcost.Cost{Depth: 4, Rows: 65640, Complexity: 332922}, false},
		{"three lists of 25", "{users(first:25){nodes{fullName orders(first:25){nodes{" + order + " orderItems(first:25){nodes{" + item + " product{sku name}}}}}}}}", gqlcost.Cost{Depth: 5, Rows: 31900, Complexity: 130077}, true},
		{"three full lists", "{users{nodes{orders{nodes{orderItems{nodes{quantity}}}}}}}", gqlcost.Cost{Depth: 4, Rows: 1010100, Complexity: 1020202}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := analyze(t, &f.schema, tt.query, nil)
			assert.Equal(t, tt.want, f.costs.Cost(request))
			assert.Equal(t, tt.ok, f.costs.Check(request, gqlcost.DefaultLimits()) == nil)
		})
	}
}
