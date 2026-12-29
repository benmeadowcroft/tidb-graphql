package gqlvalidate

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// variableQuery makes a document of operations and fragments that use a few variables in many positions, right and wrong.
func variableQuery(random *rand.Rand) string {
	pick := func(options ...string) string { return options[random.Intn(len(options))] }
	variable := func() string { return pick("$a", "$b", "$c", "$d") }
	selections := func() string {
		var b strings.Builder
		for range 1 + random.Intn(3) {
			b.WriteString(pick(
				"cat(x:"+variable()+"){title} ",
				"cat(in:"+variable()+"){title} ",
				"cat(in:{p:"+variable()+",list:["+variable()+","+variable()+"]}){title} ",
				"cat(in:{list:"+variable()+"}){title} ",
				"cat(nope:"+variable()+"){title} ",
				"cat{title @include(if:"+variable()+")} ",
				"cat{one{name(x:"+variable()+")}} ",
				"...F ", "...G ", "...H ", "__typename ",
			))
		}
		return b.String()
	}
	var b strings.Builder
	for i := range 1 + random.Intn(3) {
		b.WriteString(pick("query", "query", "mutation") + pick("", " Q"+string(rune('A'+i))))
		var definitions strings.Builder
		for range random.Intn(4) {
			definitions.WriteString(variable() + ":" + pick("Int", "Int!", "[Int]", "[Int!]!", "[[Int]]", "Filter", "Filter!", "Boolean", "Boolean!", "Cat", "Missing", "[Missing]") + pick("", "", "=1") + " ")
		}
		if definitions.Len() > 0 {
			b.WriteString("(" + definitions.String() + ")")
		}
		b.WriteString("{" + selections() + "} ")
	}
	for _, name := range []string{"F", "G", "H"} {
		b.WriteString("fragment " + name + " on Query{" + selections() + "} ")
	}
	return b.String()
}

func TestVariableRulesMatchLibrary(t *testing.T) {
	schema := petSchema(t)
	random := rand.New(rand.NewSource(4))
	library := []graphql.ValidationRuleFn{graphql.NoUndefinedVariablesRule, graphql.NoUnusedVariablesRule, graphql.VariablesInAllowedPositionRule}
	ours := []graphql.ValidationRuleFn{noUndefinedVariablesRule, noUnusedVariablesRule, variablesInAllowedPositionRule}
	compared := map[string]int{}
	for range 2000 {
		doc := parse(t, variableQuery(random))
		for i := range library {
			want := graphql.ValidateDocument(schema, doc, library[i:i+1]).Errors
			got := graphql.ValidateDocument(schema, doc, ours[i:i+1]).Errors
			require.Equal(t, want, got)
			compared[[]string{"undefined", "unused", "position"}[i]] += len(got)
		}
	}
	assert.Greater(t, compared["undefined"], 100)
	assert.Greater(t, compared["unused"], 100)
	assert.Greater(t, compared["position"], 100)
}

// The limit has to stop these rules in the middle of an operation, not only once it has been checked.
func TestRulesStopAtTheLimit(t *testing.T) {
	schema := petSchema(t)
	uses := strings.Repeat("$a ", 500)
	for name, tt := range map[string]struct {
		rule  graphql.ValidationRuleFn
		query string
	}{
		"undefined":           {noUndefinedVariablesRule, "{cat(in:{list:[" + uses + "]}){title}}"},
		"undefined, fragment": {noUndefinedVariablesRule, "{...F} fragment F on Query{cat(in:{list:[" + uses + "]}){title}}"},
		"unused":              {noUnusedVariablesRule, "query(" + repeat(500, "$v%d:Int ") + "){cat{title}}"},
		"unused fragments":    {noUnusedFragmentsRule, "{cat{title}} " + repeat(500, "fragment F%d on Cat{title} ")},
		"fragment cycles":     {noFragmentCyclesRule, "{cat{title}} fragment A on Cat{...B} fragment B on Cat{" + repeat(500, "a%d:one{...A} ") + "}"},
		"position":            {variablesInAllowedPositionRule, "query($a:String){cat(in:{list:[" + uses + "]}){title}}"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Len(t, graphql.ValidateDocument(schema, parse(t, tt.query), []graphql.ValidationRuleFn{tt.rule}).Errors, maxErrors+1)
		})
	}
}
