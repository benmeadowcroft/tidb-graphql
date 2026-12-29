package gqlrequest

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/graphql-go/graphql/language/lexer"
	"github.com/graphql-go/graphql/language/parser"
)

func hashFor(t *testing.T, query, operationName string) string {
	t.Helper()
	analysis := AnalyzeEnvelope(Envelope{Query: query, OperationName: operationName}, DefaultLimits())
	if analysis.Rejected != nil {
		t.Fatalf("analysis of %q failed: %v", query, analysis.Rejected)
	}
	for _, err := range []error{analysis.ParseError, analysis.SelectionError, analysis.HashError} {
		if err != nil {
			t.Fatalf("analysis of %q failed: %v", query, err)
		}
	}
	if len(analysis.OperationHash) != 64 {
		t.Fatalf("OperationHash = %q, want 64 hex characters", analysis.OperationHash)
	}
	return analysis.OperationHash
}

func TestOperationHash_SameOperation(t *testing.T) {
	tests := []struct {
		name, a, b, operationName string
	}{
		{"formatting, commas and comments", `query A { u(first: 1, last: 2) { id name } }`, "# note\nquery A {\n  u(first:1 last:2) { id, name } # end\n}", "A"},
		{"non-ASCII comment before punctuation", `query A { u { id } }`, "query A { u { id # é日本\n } } # é", "A"},
		{"non-ASCII string", `query A { u(n: "日本é") { id name } }`, "query  A {\n u(n:\"日本é\") { id, name } }", "A"},
		{"non-ASCII string before a fragment", `query A { u(n: "日本é") { ...F } } fragment F on U { id }`, `fragment F on U { id } query A { u(n: "日本é") { ...F } }`, "A"},
		{"escaped string", `query A { u(n: "a") { id } }`, `query A { u(n: "\u0061") { id } }`, "A"},
		{"block string", `query A { u(n: "hello") { id } }`, `query A { u(n: """hello""") { id } }`, "A"},
		{"block string with escaped quotes", `query A { u(n: """a \""" b""", m: 1) { id } }`, `query A { u(n: "a \"\"\" b" m: 1) { id } }`, "A"},
		{"escaped quotes in an earlier definition", `query A { u { id } }`, `query B { u(n: """a \""" b""") { id } } query A { u { id } }`, "A"},
		{"optional query keyword", `{ u { id } }`, `query { u { id } }`, ""},
		{"unused fragment", `query A { u { id } }`, `query A { u { id } } fragment F on U { id }`, "A"},
		{"other operation", `query A { u { id } }`, `query B { x } query A { u { id } } mutation C { y }`, "A"},
		{
			"fragment order",
			`query A { u { ...F ...G } } fragment F on U { id } fragment G on U { ...H } fragment H on U { x }`,
			`fragment H on U { x } fragment G on U { ...H } query A { u { ...F ...G } } fragment F on U { id }`,
			"A",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if hashFor(t, tt.a, tt.operationName) != hashFor(t, tt.b, tt.operationName) {
				t.Fatalf("hashes differ for\n%s\n%s", tt.a, tt.b)
			}
		})
	}
}

func TestOperationHash_DifferentOperation(t *testing.T) {
	tests := []struct {
		name, a, b string
	}{
		{"operation name", `query A { u { id } }`, `query B { u { id } }`},
		{"operation type", `query A { u { id } }`, `mutation A { u { id } }`},
		{"field", `{ u { id } }`, `{ u { x } }`},
		{"field named query", `{ a query { id } }`, `{ a { id } }`},
		{"first field named query", `{ query { id } }`, `{ id }`},
		{"operation named query", `query query { a }`, `query { a }`},
		{"alias", `{ u { a: id } }`, `{ u { a id } }`},
		{"argument value", `{ u(n: 1) { id } }`, `{ u(n: 2) { id } }`},
		{"string and enum", `{ u(n: "X") { id } }`, `{ u(n: X) { id } }`},
		{"directive", `{ u { id } }`, `{ u { id @include(if: true) } }`},
		{"variable type", `query A($n: Int) { u(n: $n) { id } }`, `query A($n: Int!) { u(n: $n) { id } }`},
		{"variable default", `query A($n: Int = 1) { u(n: $n) { id } }`, `query A($n: Int = 2) { u(n: $n) { id } }`},
		{"used fragment", `{ ...F } fragment F on Q { id }`, `{ ...F } fragment F on Q { x }`},
		{"spread order", `{ ...F ...G } fragment F on Q { id } fragment G on Q { x }`, `{ ...G ...F } fragment F on Q { id } fragment G on Q { x }`},
		{"nested fragment", `{ ...F } fragment F on Q { ...G } fragment G on Q { id }`, `{ ...F } fragment F on Q { ...G } fragment G on Q { x }`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if hashFor(t, tt.a, "") == hashFor(t, tt.b, "") {
				t.Fatalf("hashes match for\n%s\n%s", tt.a, tt.b)
			}
		})
	}
}

// graphql-go v0.8.1 misreads a name that directly follows a non-ASCII comment.
// The hash must describe the operation it parsed, which is the one that runs.
func TestOperationHash_FollowsParserAfterNonASCIIComment(t *testing.T) {
	plain := AnalyzeEnvelope(Envelope{Query: "{ u { id } }"}, DefaultLimits())
	commented := AnalyzeEnvelope(Envelope{Query: "{ u { # é\n id } }"}, DefaultLimits())
	if commented.ParseError != nil || commented.HashError != nil || commented.OperationHash == "" {
		t.Fatalf("ParseError = %v, HashError = %v, OperationHash = %q", commented.ParseError, commented.HashError, commented.OperationHash)
	}
	sameOperation := plain.FieldCount == commented.FieldCount
	sameHash := plain.OperationHash == commented.OperationHash
	if sameOperation != sameHash {
		t.Fatalf("same parsed operation = %v, same hash = %v", sameOperation, sameHash)
	}
}

func TestOperationHash_UndefinedFragment(t *testing.T) {
	for name, query := range map[string]string{
		"no fragments defined":     `{ u { ...Missing } }`,
		"another fragment defined": `{ u { ...Missing } } fragment F on U { id }`,
		"used through a fragment":  `{ u { ...F } } fragment F on U { ...Missing }`,
	} {
		t.Run(name, func(t *testing.T) {
			analysis := AnalyzeEnvelope(Envelope{Query: query}, DefaultLimits())
			if analysis.HashError == nil || analysis.OperationHash != "" {
				t.Fatalf("OperationHash = %q, HashError = %v, want no hash and an error", analysis.OperationHash, analysis.HashError)
			}
		})
	}
}

func TestAppendToken_KeepsBoundaries(t *testing.T) {
	encode := func(values ...string) string {
		var buf []byte
		for _, value := range values {
			buf = appendToken(buf, lexer.Token{Kind: lexer.NAME, Value: value})
		}
		return string(buf)
	}
	if encode("ab", "c") == encode("a", "bc") {
		t.Fatal("token boundaries are lost")
	}
}

// hashDocuments builds documents of about the given size in several shapes.
var hashDocuments = map[string]func(size int) string{
	"wide": func(size int) string {
		var b strings.Builder
		for i := 0; b.Len() < size; i++ {
			fmt.Fprintf(&b, "a%d: id ", i)
		}
		return "{ u { " + b.String() + "} }"
	},
	"nested": func(size int) string {
		levels := size / len("a { } ")
		return strings.Repeat("{ a ", levels) + "{ id " + strings.Repeat("} ", levels+1)
	},
	"fragments": func(size int) string {
		var b strings.Builder
		b.WriteString("{ ...F0 } ")
		i := 0
		for ; b.Len() < size; i++ {
			fmt.Fprintf(&b, "fragment F%d on U { a ...F%d } ", i, i+1)
		}
		fmt.Fprintf(&b, "fragment F%d on U { a }", i)
		return b.String()
	},
	"list argument": func(size int) string {
		return "mutation { c(i: [" + strings.Repeat("{a: 1} ", size/len("{a: 1} ")) + "]) { id } }"
	},
}

// hasher returns a function that hashes the query. Some of these documents are over the limits on a request, so it
// parses them directly.
func hasher(t testing.TB, query string) func() (string, error) {
	t.Helper()
	doc, err := parser.Parse(parser.ParseParams{Source: query, Options: parser.ParseOptions{NoSource: true}})
	if err != nil {
		t.Fatal(err)
	}
	op, err := selectOperation(doc, "")
	if err != nil {
		t.Fatal(err)
	}
	fragments := buildFragmentMap(doc)
	return func() (string, error) { return operationHash(query, doc, op, fragments) }
}

func timeHash(t testing.TB, query string) time.Duration {
	t.Helper()
	hash := hasher(t, query)
	best := time.Duration(0)
	for i := 0; i < 5; i++ {
		start := time.Now()
		got, err := hash()
		elapsed := time.Since(start)
		if err != nil || got == "" {
			t.Fatalf("operationHash() = %q, %v", got, err)
		}
		if i == 0 || elapsed < best {
			best = elapsed
		}
	}
	return best
}

func TestOperationHash_CostIsProportional(t *testing.T) {
	for name, build := range hashDocuments {
		t.Run(name, func(t *testing.T) {
			small := timeHash(t, build(10_000))
			large := timeHash(t, build(100_000))
			t.Logf("10 KB: %v, 100 KB: %v", small, large)
			if large > 20*small {
				t.Fatalf("a document 10 times larger took %.1f times as long, want at most 20", float64(large)/float64(small))
			}
		})
	}
}

func BenchmarkOperationHash(b *testing.B) {
	for name, build := range hashDocuments {
		for _, size := range []int{10_000, 100_000} {
			hash := hasher(b, build(size))
			b.Run(fmt.Sprintf("%s/%dKB", name, size/1000), func(b *testing.B) {
				for b.Loop() {
					_, _ = hash()
				}
			})
		}
	}
}
