package resolver

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemanaming"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Names are at most 64 characters in TiDB, and an index has at most 16 columns, but the lookup for a unique index has them
// all in its name. The limit on aliases must not stop it being used.
func TestLongestLookupCanBeQueried(t *testing.T) {
	table := introspection.Table{
		Name:    strings.Repeat("t", 64),
		Columns: []introspection.Column{{Name: "id", DataType: "int", IsPrimaryKey: true}},
		Indexes: []introspection.Index{{Name: "PRIMARY", Unique: true, Columns: []string{"id"}}, {Name: "long", Unique: true}},
	}
	field, arguments := table.Name+"_by", ""
	for i := range 16 {
		name := fmt.Sprintf("%s%02d", strings.Repeat("c", 62), i)
		table.Columns = append(table.Columns, introspection.Column{Name: name, DataType: "int"})
		table.Indexes[1].Columns = append(table.Indexes[1].Columns, name)
		field += "_" + name
		arguments += name + ":1 "
	}
	dbSchema := &introspection.Schema{Tables: []introspection.Table{table}}
	schemanaming.Apply(dbSchema, naming.New(naming.DefaultConfig(), nil))
	filters := schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}}
	db := &onesDB{}
	schema, err := NewResolver(db, dbSchema, 100, filters, naming.DefaultConfig()).BuildGraphQLSchema()
	require.NoError(t, err)

	require.Contains(t, schema.QueryType().Fields(), field)
	assert.Len(t, field, 64+len("_by")+16*(1+64))
	request := analyze(t, &schema, "{"+field+"("+arguments+"){databaseId}}", nil)
	result := graphql.Execute(graphql.ExecuteParams{Schema: schema, AST: request.Document, Context: gqlrequest.WithAnalysis(context.Background(), request)})
	require.Empty(t, result.Errors)
	assert.NotNil(t, result.Data.(map[string]any)[field])
}
