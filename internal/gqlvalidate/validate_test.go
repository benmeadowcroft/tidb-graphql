package gqlvalidate

import (
	"fmt"
	"math/rand"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A new version of graphql-go may add, remove or reorder rules.
func TestRulesMatchLibrary(t *testing.T) {
	name := func(rule graphql.ValidationRuleFn) string {
		full := runtime.FuncForPC(reflect.ValueOf(rule).Pointer()).Name()
		return strings.ToLower(full[strings.LastIndex(full, ".")+1:])
	}
	var want, got []string
	for _, rule := range graphql.SpecifiedRules {
		if name(rule) != "overlappingfieldscanbemergedrule" {
			want = append(want, name(rule))
		}
	}
	for _, rule := range rules {
		got = append(got, name(rule))
	}
	assert.Equal(t, want, got)
	assert.Len(t, graphql.SpecifiedRules, len(rules)+1)
}

func repeat(count int, format string) string {
	var b strings.Builder
	for i := range count {
		fmt.Fprintf(&b, format, i)
	}
	return b.String()
}

func TestValidateErrorLimit(t *testing.T) {
	schema := petSchema(t)
	for _, tt := range []struct{ name, format, end string }{
		{"rules", "z%d ", ""},
		{"conflicts", "a%[1]d:cat{title} a%[1]d:cat{x:title x:size} ", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Len(t, Validate(schema, parse(t, "{"+repeat(100, tt.format)+"}")), 100)

			errs := Validate(schema, parse(t, "{"+repeat(101, tt.format)+"}"))
			require.Len(t, errs, 101)
			assert.Equal(t, tooManyErrors, errs[100].Message)
			assert.Empty(t, errs[100].Locations)
		})
	}
	t.Run("one node with many errors", func(t *testing.T) {
		errs := Validate(schema, parse(t, "{"+repeat(5000, "a%[1]d:cat(x:$v%[1]d){title} ")+"}"))
		require.Len(t, errs, 101)
		assert.Equal(t, tooManyErrors, errs[100].Message)
	})
}

func TestValidateReportsConflictsLast(t *testing.T) {
	errs := Validate(petSchema(t), parse(t, "{cat{a:title a:size nope}}"))
	require.Len(t, errs, 1)
	assert.Contains(t, errs[0].Message, `Cannot query field "nope"`)
}

func TestValidateRejectsFragmentCycles(t *testing.T) {
	schema := petSchema(t)
	for _, query := range []string{
		"{...A} fragment A on Query{...A}",
		"{...A} fragment A on Query{...B} fragment B on Query{...A}",
		"{...A} fragment A on Query{...B} fragment B on Query{...C} fragment C on Query{...A}",
		"{cat{title}} fragment A on Query{...A}",
		"{cat{...A}} fragment A on Cat{one{...A}}",
		"{...A} fragment A on Query{cat{a:title a:size} ...A}",
	} {
		t.Run(query, func(t *testing.T) {
			errs := Validate(schema, parse(t, query))
			require.NotEmpty(t, errs)
			assert.True(t, slices.ContainsFunc(errs, func(err gqlerrors.FormattedError) bool {
				return strings.HasPrefix(err.Message, "Cannot spread fragment")
			}))
		})
	}
}

func TestTrimMessages(t *testing.T) {
	exact, long := strings.Repeat("é", maxMessageLength), strings.Repeat("é", maxMessageLength+1)
	errs := []gqlerrors.FormattedError{{Message: "short"}, {Message: exact}, {Message: long}}
	TrimMessages(errs)
	assert.Equal(t, "short", errs[0].Message)
	assert.Equal(t, exact, errs[1].Message)
	assert.Equal(t, strings.Repeat("é", maxMessageLength-1)+"…", errs[2].Message)
}

// Errors must be the same as graphql-go gives when it keeps the text and works out each location itself.
func TestLocationsMatchLibrary(t *testing.T) {
	schema := petSchema(t)
	random := rand.New(rand.NewSource(1))
	gaps := []string{" ", "\n", "\r", "\r\n", "\n\r", "\r\r\n", "\t", ","}
	// These only go before punctuation.
	comments := []string{"# é\n", "# 日本\r\n", "# é\r\r\n  "}
	tokens := strings.Fields(`{ nope cat { bad title ( zz : "é" ) } ... F } fragment F on Query { cat { nope one { nope } } } fragment G on Cat { title }`)
	for range 3000 {
		var b strings.Builder
		for _, token := range tokens {
			for range random.Intn(3) + 1 {
				b.WriteString(gaps[random.Intn(len(gaps))])
			}
			if strings.Contains("{}()", token) && random.Intn(4) == 0 {
				b.WriteString(comments[random.Intn(len(comments))])
			}
			b.WriteString(token)
		}
		query := b.String()
		withText, err := parser.Parse(parser.ParseParams{Source: query})
		require.NoError(t, err, "%q", query)
		want := graphql.ValidateDocument(schema, withText, rules).Errors
		got := Validate(schema, parse(t, query))
		NewLocator(query).Fix(got)
		require.Len(t, got, len(want))
		for i := range want {
			require.Equal(t, want[i].Message, got[i].Message)
			require.Equal(t, want[i].Locations, got[i].Locations, "%q", query)
		}
	}
}
