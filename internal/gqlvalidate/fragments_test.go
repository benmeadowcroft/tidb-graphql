package gqlvalidate

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFragmentRulesMatchLibrary(t *testing.T) {
	schema := petSchema(t)
	random := rand.New(rand.NewSource(5))
	names := []string{"A", "B", "C", "D", "E", "Missing"}
	cycles, unused := 0, 0
	for range 2000 {
		var query strings.Builder
		spreads := func(most int) {
			query.WriteString("title ")
			for range random.Intn(most) {
				spread := "..." + names[random.Intn(len(names))] + " "
				if random.Intn(3) == 0 {
					spread = "one{" + spread + "} "
				}
				query.WriteString(spread)
			}
			query.WriteString("} ")
		}
		for range 1 + random.Intn(2) {
			query.WriteString("query{cat{")
			spreads(3)
			query.WriteString("} ")
		}
		for _, i := range random.Perm(5) {
			query.WriteString("fragment " + names[i] + " on Cat{")
			spreads(4)
		}
		doc := parse(t, query.String())
		want := graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{graphql.NoFragmentCyclesRule}).Errors
		require.Equal(t, want, graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{noFragmentCyclesRule}).Errors, query.String())
		cycles += len(want)
		want = graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{graphql.NoUnusedFragmentsRule}).Errors
		require.Equal(t, want, graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{noUnusedFragmentsRule}).Errors, query.String())
		unused += len(want)
	}
	assert.Greater(t, cycles, 100)
	assert.Greater(t, unused, 100)
}
