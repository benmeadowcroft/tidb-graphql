package gqlvalidate

import (
	"fmt"
	"math"
	"math/rand"
	"regexp"
	"slices"
	"strings"
	"testing"

	"tidb-graphql/internal/scalars"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// literalSchema has one field with an argument of each type, named after its position in the result.
func literalSchema(t testing.TB) (*graphql.Schema, []string) {
	t.Helper()
	list, required := graphql.NewList, graphql.NewNonNull
	size := graphql.NewEnum(graphql.EnumConfig{Name: "Size", Values: graphql.EnumValueConfigMap{"BIG": {}, "SMALL": {}}})
	var filter *graphql.InputObject
	filter = graphql.NewInputObject(graphql.InputObjectConfig{Name: "Filter", Fields: graphql.InputObjectConfigFieldMapThunk(func() graphql.InputObjectConfigFieldMap {
		return graphql.InputObjectConfigFieldMap{
			"i": {Type: graphql.Int}, "s": {Type: graphql.String}, "e": {Type: size}, "l": {Type: list(graphql.Int)},
			"and": {Type: list(required(filter))}, "not": {Type: filter}, "ll": {Type: list(list(required(graphql.Int)))},
		}
	})})
	input := graphql.NewInputObject(graphql.InputObjectConfig{Name: "Input", Fields: graphql.InputObjectConfigFieldMap{
		"i": {Type: required(graphql.Int)}, "s": {Type: required(graphql.String)}, "l": {Type: required(list(required(graphql.Int)))},
		"e": {Type: size}, "and": {Type: list(filter)}, "not": {Type: filter},
	}})
	types := []graphql.Input{
		filter, input, list(filter), required(list(required(input))), graphql.Int, graphql.Float, graphql.String, graphql.Boolean, graphql.ID,
		graphql.DateTime, size, list(graphql.Int), list(list(graphql.String)), required(graphql.Int),
		scalars.JSON(), scalars.NonNegativeInt(), scalars.Decimal(), scalars.Date(), scalars.UUID(), scalars.Vector(), scalars.Bytes(),
		scalars.BigInt(), scalars.Time(), scalars.Year(),
	}
	fields := graphql.Fields{}
	var names []string
	for i, inputType := range types {
		fields[fmt.Sprintf("f%d", i)] = &graphql.Field{Type: graphql.String, Args: graphql.FieldConfigArgument{"x": {Type: inputType}}}
		names = append(names, inputType.String())
	}
	schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: graphql.NewObject(graphql.ObjectConfig{Name: "Query", Fields: fields})})
	require.NoError(t, err)
	return &schema, names
}

var simpleLiterals = []string{
	"1", "-1", "2024", "99999999999", "1.5", `""`, `"é\\n"`, `"AQID"`, `"2026-01-02"`, `"2026-01-02T03:04:05Z"`, `"12:30:00"`, `"2024"`, `"1.5"`,
	`"7d8f2f3e-3a55-4a7c-9b1e-0c8a5f6b7d10"`, "true", "BIG", "SMALL", "HUGE", "[]", "{}", "[1,2.5]", `{i:1,s:"a",l:[1]}`,
}

// literal writes a value, right or wrong. Objects have at most the given number of fields.
func literal(random *rand.Rand, depth, fields int) string {
	pick := func(options ...string) string { return options[random.Intn(len(options))] }
	if depth == 0 || random.Intn(3) == 0 {
		return pick(append(simpleLiterals, "$v")...)
	}
	var parts []string
	if random.Intn(2) == 0 {
		for range random.Intn(4) {
			parts = append(parts, literal(random, depth-1, fields))
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	for range random.Intn(fields + 1) {
		parts = append(parts, pick("i", "s", "e", "l", "and", "not", "ll", "zz")+":"+literal(random, depth-1, fields))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

var elementNumber = regexp.MustCompile(`element #\d+`)

func TestLiteralRulesMatchLibrary(t *testing.T) {
	schema, types := literalSchema(t)
	compare := func(field int, value string, exact bool) (valid bool) {
		t.Helper()
		for _, query := range []string{
			fmt.Sprintf("{f%d(x:%s)}", field, value),
			fmt.Sprintf("query($d:%s=%s){f%d(x:$d)}", types[field], value, field),
		} {
			if strings.HasPrefix(query, "query") && strings.Contains(value, "$") {
				continue // which isn't GraphQL
			}
			doc := parse(t, query)
			want := graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{graphql.ArgumentsOfCorrectTypeRule, graphql.DefaultValuesOfCorrectTypeRule}).Errors
			got := graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{argumentsOfCorrectTypeRule, defaultValuesOfCorrectTypeRule}).Errors
			if query[0] == '{' {
				valid = len(want) == 0
			}
			if !exact {
				require.Equal(t, elementNumbers(want), elementNumbers(got), query)
				sortProblems(want)
				sortProblems(got)
			}
			require.Equal(t, want, got, query)
		}
		return valid
	}

	for field, name := range types {
		valid, invalid := 0, 0
		for _, value := range simpleLiterals {
			if compare(field, value, !strings.Contains(name, "Input")) {
				valid++
			} else {
				invalid++
			}
		}
		assert.Positive(t, valid, name)
		assert.Positive(t, invalid, name)
	}

	random := rand.New(rand.NewSource(6))
	for i := range 5000 {
		// graphql-go lists the problems in an object in a random order, and numbers them in that order. Objects with one
		// optional field can be compared exactly.
		field := i % len(types)
		exact, fields := i%2 == 0 && !strings.Contains(types[field], "Input"), 4
		if exact {
			fields = 1
		}
		compare(field, literal(random, 4, fields), exact)
	}
}

// elementNumbers returns the element numbers in each message in order of size, because their order in the message varies.
func elementNumbers(errs []gqlerrors.FormattedError) [][]string {
	var all [][]string
	for _, err := range errs {
		numbers := elementNumber.FindAllString(err.Message, -1)
		slices.Sort(numbers)
		all = append(all, numbers)
	}
	return all
}

func sortProblems(errs []gqlerrors.FormattedError) {
	for i, err := range errs {
		lines := strings.Split(elementNumber.ReplaceAllString(err.Message, "element"), "\n")
		slices.Sort(lines)
		errs[i] = gqlerrors.FormattedError{Message: strings.Join(lines, "\n"), Locations: err.Locations}
	}
}

func TestLiteralProblemText(t *testing.T) {
	schema, _ := literalSchema(t)
	for value, want := range map[string]string{
		`{l:["a","b"]}`: `In field "l": In element #1: Expected type "Int", found "a".
In field "l": In element #1: Expected type "Int", found "b".`,
		`{and:[{zz:1,yy:1,i:"a"},{xx:1,i:"b"}]}`: `In field "and": In element #1: In field "zz": Unknown field.
In field "and": In element #2: In field "yy": Unknown field.
In field "and": In element #3: In field "i": Expected type "Int", found "a".
In field "and": In element #1: In field "xx": Unknown field.
In field "and": In element #2: In field "i": Expected type "Int", found "b".`,
		`{ll:[["a"],["b","c"]]}`: `In field "ll": In element #1: In element #1: Expected type "Int", found "a".
In field "ll": In element #1: In element #1: Expected type "Int", found "b".
In field "ll": In element #2: In element #1: Expected type "Int", found "c".`,
	} {
		errs := graphql.ValidateDocument(schema, parse(t, "{f0(x:"+value+")}"), []graphql.ValidationRuleFn{argumentsOfCorrectTypeRule}).Errors
		require.Len(t, errs, 1, value)
		_, got, _ := strings.Cut(errs[0].Message, "\n")
		assert.Equal(t, want, got, value)
	}

	// Our rule lists the missing fields in alphabetical order.
	errs := graphql.ValidateDocument(schema, parse(t, "{f3(x:[{s:1},{}])}"), []graphql.ValidationRuleFn{argumentsOfCorrectTypeRule}).Errors
	require.Len(t, errs, 1)
	_, got, _ := strings.Cut(errs[0].Message, "\n")
	assert.Equal(t, `In element #1: In field "s": Expected type "String", found 1.
In element #2: In field "i": Expected "Int!", found null.
In element #3: In field "l": Expected "[Int!]!", found null.
In element #1: In field "i": Expected "Int!", found null.
In element #2: In field "l": Expected "[Int!]!", found null.
In element #3: In field "s": Expected "String!", found null.`, got)
}

func TestIsNullish(t *testing.T) {
	nan, one := math.NaN(), 1.0
	for _, value := range []any{nil, nan, &nan, (*int)(nil), (*string)(nil)} {
		assert.True(t, isNullish(value), "%#v", value)
	}
	for _, value := range []any{0, one, &one, "", false, []any(nil), map[string]any(nil)} {
		assert.False(t, isNullish(value), "%#v", value)
	}
}

// Leaving out the end of a long message must not change the part that is kept.
func TestLongLiteralMessagesMatchLibrary(t *testing.T) {
	schema, _ := literalSchema(t)
	for name, value := range map[string]string{
		"many wrong values":         "{l:[" + strings.Repeat(`"a",`, 3000) + "]}",
		"many wrong objects":        "{and:[" + strings.Repeat(`{i:"a"},`, 3000) + "]}",
		"many right, then a wrong":  "{l:[" + strings.Repeat("1,", 3000) + `"a"]}`,
		"many unknown fields":       "{" + repeat(3000, "z%d:1,") + "}",
		"a wrong string, non-ASCII": `{i:"` + strings.Repeat("é", 5000) + `"}`,
		"a long unknown field":      "{" + strings.Repeat("z", 5000) + ":1}",
		"an object for a number":    "{i:{and:[" + strings.Repeat("{i:1},", 3000) + "]}}",
		"empty objects":             "{and:[" + strings.Repeat("{},", 5000) + "1]}",
	} {
		t.Run(name, func(t *testing.T) {
			doc := parse(t, "{f0(x:"+value+")}")
			want := graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{graphql.ArgumentsOfCorrectTypeRule}).Errors
			got := graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{argumentsOfCorrectTypeRule}).Errors
			require.Len(t, want, 1)
			require.Len(t, got, 1)
			assert.LessOrEqual(t, len(got[0].Message), 60000)
			TrimMessages(want)
			TrimMessages(got)
			assert.Equal(t, want[0].Message, got[0].Message)
			assert.Equal(t, want[0].Locations, got[0].Locations)
		})
	}
}
