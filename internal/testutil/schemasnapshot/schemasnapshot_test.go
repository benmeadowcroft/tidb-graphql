package schemasnapshot

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// everyKindSDL is written by hand, not generated, so that it can show whether Print leaves anything out.
const everyKindSDL = `schema {
  query: Query
  mutation: Mutation
}

"Reads from the past."
directive @asOf(
  "Seconds before now."
  offset: Int = 5
  time: String
) on FIELD | QUERY

enum Color {
  BLUE
  "The \"warm\" one."
  GREEN
  RED @deprecated(reason: "Too bright.")
}

"Narrows a search."
input Filter {
  active: Boolean = true
  color: Color
  limit: Int! = 10
  "Matches the start\nof a name."
  name: String = "a \"b\""
  ratio: Float = 1.5
  tags: [String!]
}

type Mutation {
  rename(
    id: ID!
    name: String
  ): User!
}

"Has an ID."
interface Node {
  id: ID!
}

type Post implements Node {
  id: ID!
}

type Query {
  search(filter: Filter): [SearchResult!]!
}

"Anything that can be found."
union SearchResult = Post | User

interface Tagged {
  tags: [[String!]]!
}

"An exact time."
scalar Timestamp

"A person."
type User implements Node & Tagged {
  created: Timestamp
  id: ID!
  "Old name."
  login(
    "Change the case."
    upper: Boolean = false
  ): String @deprecated(reason: "Use name.")
  tags: [[String!]]!
}
`

func everyKindSchema(t *testing.T) graphql.Schema {
	t.Helper()

	color := graphql.NewEnum(graphql.EnumConfig{
		Name: "Color",
		Values: graphql.EnumValueConfigMap{
			"RED":   {Value: "red", DeprecationReason: "Too bright."},
			"GREEN": {Value: "green", Description: `The "warm" one.`},
			"BLUE":  {Value: "blue"},
		},
	})
	timestamp := graphql.NewScalar(graphql.ScalarConfig{
		Name:        "Timestamp",
		Description: "An exact time.",
		Serialize:   func(value interface{}) interface{} { return value },
	})
	node := graphql.NewInterface(graphql.InterfaceConfig{
		Name:        "Node",
		Description: "Has an ID.",
		Fields:      graphql.Fields{"id": {Type: graphql.NewNonNull(graphql.ID)}},
	})
	nestedTags := graphql.NewNonNull(graphql.NewList(graphql.NewList(graphql.NewNonNull(graphql.String))))
	tagged := graphql.NewInterface(graphql.InterfaceConfig{
		Name:   "Tagged",
		Fields: graphql.Fields{"tags": {Type: nestedTags}},
	})
	always := func(graphql.IsTypeOfParams) bool { return true }
	user := graphql.NewObject(graphql.ObjectConfig{
		Name:        "User",
		Description: "A person.",
		Interfaces:  []*graphql.Interface{tagged, node},
		IsTypeOf:    always,
		Fields: graphql.Fields{
			"tags":    {Type: nestedTags},
			"id":      {Type: graphql.NewNonNull(graphql.ID)},
			"created": {Type: timestamp},
			"login": {
				Type:              graphql.String,
				Description:       "Old name.",
				DeprecationReason: "Use name.",
				Args: graphql.FieldConfigArgument{
					"upper": {Type: graphql.Boolean, DefaultValue: false, Description: "Change the case."},
				},
			},
		},
	})
	post := graphql.NewObject(graphql.ObjectConfig{
		Name:       "Post",
		Interfaces: []*graphql.Interface{node},
		IsTypeOf:   always,
		Fields:     graphql.Fields{"id": {Type: graphql.NewNonNull(graphql.ID)}},
	})
	searchResult := graphql.NewUnion(graphql.UnionConfig{
		Name:        "SearchResult",
		Description: "Anything that can be found.",
		Types:       []*graphql.Object{user, post},
	})
	filter := graphql.NewInputObject(graphql.InputObjectConfig{
		Name:        "Filter",
		Description: "Narrows a search.",
		Fields: graphql.InputObjectConfigFieldMap{
			"tags":   {Type: graphql.NewList(graphql.NewNonNull(graphql.String))},
			"name":   {Type: graphql.String, DefaultValue: `a "b"`, Description: "Matches the start\nof a name."},
			"limit":  {Type: graphql.NewNonNull(graphql.Int), DefaultValue: 10},
			"ratio":  {Type: graphql.Float, DefaultValue: 1.5},
			"active": {Type: graphql.Boolean, DefaultValue: true},
			"color":  {Type: color},
		},
	})

	schema, err := graphql.NewSchema(graphql.SchemaConfig{
		Query: graphql.NewObject(graphql.ObjectConfig{
			Name: "Query",
			Fields: graphql.Fields{
				"search": {
					Type: graphql.NewNonNull(graphql.NewList(graphql.NewNonNull(searchResult))),
					Args: graphql.FieldConfigArgument{"filter": {Type: filter}},
				},
			},
		}),
		Mutation: graphql.NewObject(graphql.ObjectConfig{
			Name: "Mutation",
			Fields: graphql.Fields{
				"rename": {
					Type: graphql.NewNonNull(user),
					Args: graphql.FieldConfigArgument{
						"name": {Type: graphql.String},
						"id":   {Type: graphql.NewNonNull(graphql.ID)},
					},
				},
			},
		}),
		Directives: []*graphql.Directive{
			graphql.NewDirective(graphql.DirectiveConfig{
				Name:        "asOf",
				Description: "Reads from the past.",
				Locations:   []string{graphql.DirectiveLocationQuery, graphql.DirectiveLocationField},
				Args: graphql.FieldConfigArgument{
					"time":   {Type: graphql.String},
					"offset": {Type: graphql.Int, DefaultValue: 5, Description: "Seconds before now."},
				},
			}),
		},
	})
	require.NoError(t, err)
	return schema
}

func TestPrint_MatchesHandwrittenSDL(t *testing.T) {
	got, err := Print(everyKindSchema(t))
	require.NoError(t, err)
	assert.Equal(t, everyKindSDL, got)

	_, err = parser.Parse(parser.ParseParams{Source: got})
	assert.NoError(t, err, "output should be valid SDL")
}

func TestPrint_IsStableAcrossBuilds(t *testing.T) {
	for i := 0; i < 50; i++ {
		got, err := Print(everyKindSchema(t))
		require.NoError(t, err)
		require.Equal(t, everyKindSDL, got)
	}
}

// schemaWithArg builds a schema whose only argument has the given type and default.
func schemaWithArg(t *testing.T, argType graphql.Input, defaultValue interface{}) graphql.Schema {
	t.Helper()
	schema, err := graphql.NewSchema(graphql.SchemaConfig{
		Query: graphql.NewObject(graphql.ObjectConfig{
			Name: "Query",
			Fields: graphql.Fields{
				"thing": {
					Type: graphql.String,
					Args: graphql.FieldConfigArgument{"arg": {Type: argType, DefaultValue: defaultValue}},
				},
			},
		}),
	})
	require.NoError(t, err)
	return schema
}

func TestPrint_RejectsDefaultsThatWouldBeMisreported(t *testing.T) {
	color := graphql.NewEnum(graphql.EnumConfig{
		Name:   "Color",
		Values: graphql.EnumValueConfigMap{"RED": {Value: "red"}},
	})
	input := graphql.NewInputObject(graphql.InputObjectConfig{
		Name:   "Input",
		Fields: graphql.InputObjectConfigFieldMap{"name": {Type: graphql.String}},
	})

	tests := []struct {
		name         string
		argType      graphql.Input
		defaultValue interface{}
	}{
		{"list", graphql.NewList(graphql.String), []string{"a"}},
		{"single value for a list", graphql.NewList(graphql.String), "a"},
		{"enum", color, "red"},
		{"map", input, map[string]interface{}{"name": "a"}},
		{"int64", graphql.Int, int64(5)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Print(schemaWithArg(t, tt.argType, tt.defaultValue))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "Query.thing(arg:)")
			assert.Empty(t, got)
		})
	}

	t.Run("input field", func(t *testing.T) {
		withDefault := graphql.NewInputObject(graphql.InputObjectConfig{
			Name:   "Input",
			Fields: graphql.InputObjectConfigFieldMap{"color": {Type: color, DefaultValue: "red"}},
		})
		_, err := Print(schemaWithArg(t, withDefault, nil))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Input.color")
	})

	t.Run("directive argument", func(t *testing.T) {
		schema, err := graphql.NewSchema(graphql.SchemaConfig{
			Query: graphql.NewObject(graphql.ObjectConfig{
				Name:   "Query",
				Fields: graphql.Fields{"thing": {Type: graphql.String}},
			}),
			Directives: []*graphql.Directive{graphql.NewDirective(graphql.DirectiveConfig{
				Name:      "paint",
				Locations: []string{graphql.DirectiveLocationField},
				Args:      graphql.FieldConfigArgument{"color": {Type: color, DefaultValue: "red"}},
			})},
		})
		require.NoError(t, err)
		_, err = Print(schema)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "@paint(color:)")
	})
}

func TestPrint_RejectsTypesNestedTooDeeply(t *testing.T) {
	nested := func(depth int) graphql.Input {
		var argType graphql.Input = graphql.String
		for i := 0; i < depth; i++ {
			argType = graphql.NewList(argType)
		}
		return argType
	}

	got, err := Print(schemaWithArg(t, nested(7), nil))
	require.NoError(t, err)
	assert.Contains(t, got, "thing(arg: [[[[[[[String]]]]]]]): String")

	got, err = Print(schemaWithArg(t, nested(8), nil))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nested too deeply")
	assert.Empty(t, got)
}

func TestPrint_ReportsIntrospectionErrors(t *testing.T) {
	got, err := Print(graphql.Schema{})
	require.Error(t, err)
	assert.Empty(t, got)
}

func TestCompare(t *testing.T) {
	path := filepath.Join(t.TempDir(), "testdata", "schema.graphql")
	original := "type A {\n  one: Int\n  two: Int\n}\n\ntype B {\n  three: Int\n}\n"

	err := Compare(path, original, false)
	require.Error(t, err, "a missing snapshot must fail")
	assert.NoFileExists(t, path, "a missing snapshot must not be created unless updating")

	require.NoError(t, Compare(path, original, true))
	require.NoError(t, Compare(path, original, false))

	changed := strings.Replace(original, "three: Int", "three: Int!", 1)
	err = Compare(path, changed, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "  type B {\n-   three: Int\n+   three: Int!\n")
	assert.NotContains(t, err.Error(), "type A")
	assert.Contains(t, err.Error(), "just update-schema-snapshot")

	stored, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	assert.Equal(t, original, string(stored), "a failed comparison must not change the file")
}

func TestLineDiff(t *testing.T) {
	before := "type A {\n  one: Int\n  two: Int\n}\n\ntype B {\n  three: Int\n}\n"
	after := "type A {\n  two: Int\n}\n\ntype B {\n  four: Int\n  three: Int\n}\n"
	assert.Equal(t, "  type A {\n-   one: Int\n  type B {\n+   four: Int\n", lineDiff(before, after))
	assert.Empty(t, lineDiff(before, before))
}
