package gqlvalidate

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tableSchema has the kinds of names a database with many tables gives.
func tableSchema(t testing.TB, tables int) *graphql.Schema {
	t.Helper()
	fields := graphql.Fields{}
	for i := range tables {
		prefix := []string{"Order", "Customer", "Product", "Invoice", "Shipment"}[i%5]
		name := fmt.Sprintf("%sItem%d", prefix, i)
		row := graphql.NewObject(graphql.ObjectConfig{Name: name, Fields: graphql.Fields{"databaseId": {Type: graphql.Int}, "createdAt": {Type: graphql.String}}})
		edge := graphql.NewObject(graphql.ObjectConfig{Name: name + "Edge", Fields: graphql.Fields{"node": {Type: row}}})
		connection := graphql.NewObject(graphql.ObjectConfig{Name: name + "Connection", Fields: graphql.Fields{"edges": {Type: graphql.NewList(edge)}}})
		lower := strings.ToLower(name[:1]) + name[1:]
		fields[lower] = &graphql.Field{Type: row}
		fields[lower+"s"] = &graphql.Field{Type: connection}
	}
	schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: graphql.NewObject(graphql.ObjectConfig{Name: "Query", Fields: fields})})
	require.NoError(t, err)
	return &schema
}

func misspell(random *rand.Rand, name string) string {
	letters := []byte(name)
	for range random.Intn(8) {
		at := random.Intn(len(letters))
		switch random.Intn(3) {
		case 0:
			letters[at] = byte('a' + random.Intn(26))
		case 1:
			letters = slices.Insert(letters, at, byte('a'+random.Intn(26)))
		case 2:
			if len(letters) > 1 {
				letters = slices.Delete(letters, at, at+1)
			}
		}
	}
	return string(letters) + strings.Repeat("x", random.Intn(3)*random.Intn(10))
}

// slowDistance is the full edit distance table, as graphql-go works it out.
func slowDistance(a, b string) int {
	table := make([][]int, len(a)+1)
	for i := range table {
		table[i] = make([]int, len(b)+1)
		table[i][0] = i
	}
	for j := range table[0] {
		table[0][j] = j
	}
	for i := 1; i <= len(a); i++ {
		for j := 1; j <= len(b); j++ {
			substitute := table[i-1][j-1]
			if a[i-1] != b[j-1] {
				substitute++
			}
			table[i][j] = min(table[i-1][j]+1, table[i][j-1]+1, substitute)
		}
	}
	return table[len(a)][len(b)]
}

func TestSimilarNames(t *testing.T) {
	types := tableSchema(t, 200).TypeMap()
	var names []string
	for name := range types {
		names = append(names, name)
	}
	slices.Sort(names)
	random := rand.New(rand.NewSource(1))
	for range 100 {
		misspelt := misspell(random, names[random.Intn(len(names))])
		var want []string
		for _, name := range names {
			if slowDistance(misspelt, name) <= max(len(misspelt)/2, len(name)/2, 1) {
				want = append(want, name)
			}
		}
		slices.SortStableFunc(want, func(a, b string) int { return slowDistance(misspelt, a) - slowDistance(misspelt, b) })
		got := similarNames(misspelt, types)
		require.Equal(t, len(want), len(got), misspelt)
		if len(want) > 0 {
			require.Equal(t, want, got, misspelt)
		}
	}
}

// graphql-go lists up to five names, but its sort doesn't keep names and distances together, so its order means nothing.
// Compare the names when it can list them all.
func TestSuggestionMessagesMatchLibrary(t *testing.T) {
	schema := tableSchema(t, 4)
	random := rand.New(rand.NewSource(2))
	compared := map[int]int{}
	for i := range 3000 {
		var query, misspelt string
		var similar []string
		if i%2 == 0 {
			misspelt = misspell(random, "orderItem0")
			query = "{" + misspelt + "}"
			similar = similarNames(misspelt, schema.QueryType().Fields())
		} else {
			misspelt = misspell(random, "OrderItem0Edge")
			query = "{...on " + misspelt + "{a}}"
			similar = similarNames(misspelt, schema.TypeMap())
		}
		if misspelt[0] >= '0' && misspelt[0] <= '9' {
			continue
		}
		if len(similar) > maxSuggestions {
			continue
		}
		want := graphql.ValidateDocument(schema, parse(t, query), []graphql.ValidationRuleFn{graphql.FieldsOnCorrectTypeRule, graphql.KnownTypeNamesRule}).Errors
		got := graphql.ValidateDocument(schema, parse(t, query), []graphql.ValidationRuleFn{fieldsOnCorrectTypeRule, knownTypeNamesRule}).Errors
		require.Equal(t, len(want), len(got))
		for j := range want {
			require.Equal(t, sortedWords(want[j].Message), sortedWords(got[j].Message))
		}
		compared[len(similar)]++
	}
	assert.Positive(t, compared[0])
	assert.Positive(t, compared[1])
	assert.Positive(t, compared[2])
}

func sortedWords(message string) []string {
	words := strings.Fields(strings.NewReplacer(",", "", "?", "", " or ", " ").Replace(message))
	slices.Sort(words)
	return words
}

// With more than five names to choose from, the closest are listed, and then in alphabetical order.
func TestSuggestionsListTheClosest(t *testing.T) {
	fields := graphql.Fields{}
	for _, name := range []string{"orderG", "orderF", "orderE", "orderD", "orderC", "orderXY", "orderAAA"} {
		fields[name] = &graphql.Field{Type: graphql.String}
	}
	schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: graphql.NewObject(graphql.ObjectConfig{Name: "Query", Fields: fields})})
	require.NoError(t, err)
	errs := Validate(&schema, parse(t, "{orderX}"))
	require.Len(t, errs, 1)
	assert.Equal(t, `Cannot query field "orderX" on type "Query". Did you mean "orderC", "orderD", "orderE", "orderF", or "orderG"?`, errs[0].Message)
}

func TestQuotedOrList(t *testing.T) {
	names := []string{"a", "b", "c", "d", "e", "f"}
	assert.Equal(t, `"a"`, quotedOrList(names[:1]))
	assert.Equal(t, `"a" or "b"`, quotedOrList(names[:2]))
	assert.Equal(t, `"a", "b", or "c"`, quotedOrList(names[:3]))
	assert.Equal(t, `"a", "b", "c", "d", or "e"`, quotedOrList(names))
}

// graphql-go also suggests types to use on an interface or a union. That part is unchanged.
func TestUnknownFieldOnInterface(t *testing.T) {
	errs := Validate(petSchema(t), parse(t, "{named{title nam} pet{title}}"))
	require.Len(t, errs, 3)
	assert.Equal(t, `Cannot query field "title" on type "Named". Did you mean to use an inline fragment on "Cat" or "Dog"?`, errs[0].Message)
	assert.Equal(t, `Cannot query field "nam" on type "Named". Did you mean "name"?`, errs[1].Message)
	assert.Equal(t, `Cannot query field "title" on type "Pet". Did you mean to use an inline fragment on "Cat" or "Dog"?`, errs[2].Message)
}
