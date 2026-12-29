package gqlrequest

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckText(t *testing.T) {
	limits := Limits{MaxQueryBytes: 1000, MaxSelections: 1}
	for name, tt := range map[string]struct {
		query   string
		refused bool
	}{
		"empty":                       {"", false},
		"at the length limit":         {strings.Repeat(" ", 1000), false},
		"over the length limit":       {strings.Repeat(" ", 1001), true},
		"bytes, not characters":       {strings.Repeat("é", 501), true},
		"at the nesting limit":        {strings.Repeat("{", 100), false},
		"over the nesting limit":      {strings.Repeat("{", 101), true},
		"kinds of bracket add up":     {strings.Repeat("{[(", 34), true},
		"closed brackets don't count": {strings.Repeat("{}", 400), false},
		"extra closing brackets":      {"}}}" + strings.Repeat("{", 101), true},
		"brackets in a string":        {`"` + strings.Repeat("{", 200) + `"`, false},
		"brackets in a block string":  {`"""` + strings.Repeat("{", 200) + `"""`, false},
		"brackets in a comment":       {"#" + strings.Repeat("{", 200), false},
		"brackets after a comment":    {"#\n" + strings.Repeat("{", 200), true},
		"stops at a bad character":    {"?" + strings.Repeat("{", 200), false},
	} {
		t.Run(name, func(t *testing.T) {
			err, _ := limits.CheckText(tt.query)
			assert.Equal(t, tt.refused, err != nil)
			if err != nil {
				assert.Equal(t, 422, err.Status)
				assert.Equal(t, "QUERY_TOO_LARGE", err.Code)
			}
		})
	}
}

func TestSelectionCount(t *testing.T) {
	// Each fragment uses the next one twice, so the total doubles 40 times.
	var doubling strings.Builder
	doubling.WriteString("{...F0}")
	for i := range 40 {
		fmt.Fprintf(&doubling, " fragment F%d on T{...F%d ...F%d}", i, i+1, i+1)
	}
	doubling.WriteString(" fragment F40 on T{a}")

	for name, tt := range map[string]struct {
		query string
		want  int
	}{
		"fields":                      {"{a b c}", 3},
		"nested fields":               {"{a{b{c}} d}", 4},
		"inline fragments":            {"{... on T{a} ...{b}}", 4},
		"a fragment used twice":       {"{...F ...F} fragment F on T{a b}", 8},
		"a fragment that isn't used":  {"{a} fragment F on T{a b}", 3},
		"every operation":             {"query A{a} mutation B{b c}", 3},
		"a fragment that isn't there": {"{...F}", 1},
		// These are always invalid, so the count only has to end.
		"a fragment that uses itself":   {"{...F} fragment F on T{a ...F}", 7},
		"fragments that use each other": {"{...F} fragment F on T{...G} fragment G on T{...F}", 8},
		"totals stop at the limit":      {doubling.String(), 1001},
	} {
		t.Run(name, func(t *testing.T) {
			atLimit := AnalyzeEnvelope(Envelope{Query: tt.query}, Limits{MaxQueryBytes: MaxQueryBytes, MaxSelections: tt.want})
			over := AnalyzeEnvelope(Envelope{Query: tt.query}, Limits{MaxQueryBytes: MaxQueryBytes, MaxSelections: tt.want - 1})
			require.NotNil(t, over.Rejected)
			assert.Equal(t, "QUERY_TOO_LARGE", over.Rejected.Code)
			if tt.want > 1000 {
				assert.NotNil(t, atLimit.Rejected)
				return
			}
			assert.Nil(t, atLimit.Rejected)
		})
	}
}

func TestAliasLength(t *testing.T) {
	for name, query := range map[string]string{
		"field":                         "{%s:a}",
		"after other fields":            "{a b{c} %s:a}",
		"nested field":                  "{a{b{%s:c}}}",
		"skipped field":                 "{a %s:b @skip(if:true)}",
		"inline fragment":               "{...{... on T{%s:a}}}",
		"fragment":                      "{...F} fragment F on T{%s:a}",
		"fragment that isn't used":      "{a} fragment F on T{%s:a}",
		"fragment with the same name":   "{...F} fragment F on T{%s:a} fragment F on T{a}",
		"operation that isn't selected": "query A{a} query B{%s:a}",
		"mutation":                      "mutation{%s:a}",
	} {
		t.Run(name, func(t *testing.T) {
			operation := ""
			if strings.HasPrefix(query, "query A") {
				operation = "A"
			}
			check := func(length int) *Error {
				document := fmt.Sprintf(query, strings.Repeat("x", length))
				analysis := AnalyzeEnvelope(Envelope{Query: document, OperationName: operation}, DefaultLimits())
				require.NoError(t, analysis.ParseError)
				require.NoError(t, analysis.SelectionError)
				return analysis.Rejected
			}
			assert.Nil(t, check(256))
			err := check(257)
			require.NotNil(t, err)
			assert.Equal(t, 422, err.Status)
			assert.Equal(t, "QUERY_TOO_LARGE", err.Code)
			assert.Equal(t, "the query has an alias longer than 256 bytes", err.Message)
		})
	}

	// The error about selections comes first.
	both := AnalyzeEnvelope(Envelope{Query: "{a b " + strings.Repeat("x", 257) + ":c}"}, Limits{MaxQueryBytes: MaxQueryBytes, MaxSelections: 2})
	require.NotNil(t, both.Rejected)
	assert.Contains(t, both.Rejected.Message, "selections")

	long := strings.Repeat("x", 1200)
	for name, query := range map[string]string{
		"field":     "{%s}",
		"argument":  "{a(%s:1)}",
		"value":     "{a(b:%s)}",
		"operation": "query %s{a}",
		"variable":  "query($%s:Int){a}",
		"fragment":  "{a} fragment %s on T{a}",
		"type":      "{... on %s{a}}",
	} {
		t.Run("not limited/"+name, func(t *testing.T) {
			analysis := AnalyzeEnvelope(Envelope{Query: fmt.Sprintf(query, long)}, DefaultLimits())
			require.NoError(t, analysis.ParseError)
			assert.Nil(t, analysis.Rejected)
		})
	}
}

func TestLargestSelectionLimit(t *testing.T) {
	limits := Limits{MaxQueryBytes: MaxQueryBytes, MaxSelections: math.MaxInt}
	assert.Nil(t, AnalyzeEnvelope(Envelope{Query: "{a b c}"}, limits).Rejected)

	counter := selectionCounter{max: math.MaxInt / 2}
	assert.Equal(t, math.MaxInt/2, counter.add(math.MaxInt/2, math.MaxInt/2))
}

// The checks run in a fixed order, and nothing runs after one fails.
func TestAnalyzeEnvelopeStopsAtTheFirstProblem(t *testing.T) {
	limits := Limits{MaxQueryBytes: 1000, MaxSelections: 2}
	tooDeep := AnalyzeEnvelope(Envelope{Query: strings.Repeat("{a", 101)}, limits)
	require.NotNil(t, tooDeep.Rejected)
	assert.Nil(t, tooDeep.ParseError)
	assert.Nil(t, tooDeep.Document)

	tooMany := AnalyzeEnvelope(Envelope{Query: "{a b c}", OperationName: "Unknown"}, limits)
	require.NotNil(t, tooMany.Rejected)
	assert.NoError(t, tooMany.SelectionError)
	assert.Nil(t, tooMany.Operation)
}
