package planner

import (
	"testing"

	"tidb-graphql/internal/introspection"

	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parseField returns the first root field of a query, and the query's fragments.
func parseField(t testing.TB, query string) (*ast.Field, map[string]ast.Definition) {
	t.Helper()
	doc, err := parser.Parse(parser.ParseParams{Source: query})
	require.NoError(t, err)

	var field *ast.Field
	fragments := map[string]ast.Definition{}
	for _, definition := range doc.Definitions {
		switch d := definition.(type) {
		case *ast.OperationDefinition:
			field = d.SelectionSet.Selections[0].(*ast.Field)
		case *ast.FragmentDefinition:
			fragments[d.Name.Value] = d
		}
	}
	require.NotNil(t, field)
	return field, fragments
}

func TestParseAggregateSelection_Fragments(t *testing.T) {
	table := introspection.Table{Name: "t", Columns: []introspection.Column{{Name: "a", DataType: "int"}, {Name: "b", DataType: "int"}, {Name: "c", DataType: "varchar"}}}
	for query, want := range map[string][]string{
		`{ aggregate { max { b b } } }`:                                                               {"b"},
		`{ aggregate { max { a } max { b b } } }`:                                                     {"a", "b"},
		`{ aggregate { ...F max { a } ...F } } fragment F on A { max { b } }`:                         {"b", "a"},
		`{ aggregate { max { ...F a ... { b } } } } fragment F on M { c ...G } fragment G on M { b }`: {"c", "b", "a"},
		`{ aggregate { max { a ...Missing } } }`:                                                      {"a"},
	} {
		field, fragments := parseField(t, query)
		assert.Equal(t, want, ParseAggregateSelection(table, field, fragments).MaxColumns, query)
	}

	field, fragments := parseField(t, `{ aggregate { sum { ...F } avg { ...F } } } fragment F on S { a c }`)
	selection := ParseAggregateSelection(table, field, fragments)
	assert.Equal(t, []string{"a"}, selection.SumColumns, "only numbers can be added up")
	assert.Equal(t, []string{"a"}, selection.AvgColumns)
}

func TestSelectedColumns_Fragments(t *testing.T) {
	table := introspection.Table{Name: "users", Columns: []introspection.Column{
		{Name: "id", IsPrimaryKey: true}, {Name: "email"}, {Name: "name"}, {Name: "age"},
	}}

	field, fragments := parseField(t, `{ user { ...F name ...F } } fragment F on User { email }`)
	assert.Equal(t, []string{"id", "email", "name"}, columnNamesOnly(SelectedColumns(table, field, fragments)))

	for _, query := range []string{
		`{ users { nodes { ...F } edges { node { name ...F } } } } fragment F on User { email }`,
		`{ users { edges { node { ...F } } nodes { ...G } } } fragment F on User { name ...G } fragment G on User { email }`,
		// The same fragment is reached both when looking for nodes and when collecting columns.
		`{ users { nodes { ...F } nodes { name } } } fragment F on User { email ...F2 } fragment F2 on User { id }`,
	} {
		field, fragments := parseField(t, query)
		assert.Equal(t, []string{"id", "email", "name"}, columnNamesOnly(SelectedColumnsForConnection(table, field, fragments, nil)), query)
	}
}

// Validation rejects these fragments before planning. The planner still has to finish if given one.
func TestSelections_FragmentIncludesItself(t *testing.T) {
	const fragments = ` fragment F on N { id ...G } fragment G on N { name ...F }`
	table := introspection.Table{Name: "users", Columns: []introspection.Column{{Name: "id", IsPrimaryKey: true}, {Name: "name"}, {Name: "age"}}}

	field, defs := parseField(t, `{ users { nodes { ...F } } }`+fragments)
	assert.Equal(t, []string{"id", "name"}, columnNamesOnly(SelectedColumnsForConnection(table, field, defs, nil)))

	field, defs = parseField(t, `{ user { ...F } }`+fragments)
	assert.Equal(t, []string{"id", "name"}, columnNamesOnly(SelectedColumns(table, field, defs)))

	field, defs = parseField(t, `{ aggregate { ...A } } fragment A on A { count max { ...M } ...A } fragment M on M { name ...M }`)
	selection := ParseAggregateSelection(table, field, defs)
	assert.True(t, selection.Count)
	assert.Equal(t, []string{"name"}, selection.MaxColumns)
}
