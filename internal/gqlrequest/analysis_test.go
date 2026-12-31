package gqlrequest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/graphql-go/graphql/language/parser"
)

func TestAnalyzeEnvelope_Metadata(t *testing.T) {
	tests := []struct {
		name              string
		query             string
		operationName     string
		wantType          string
		wantFields        int
		wantDepth         int
		wantVars          int
		wantParseErr      bool
		wantSelectionErr  bool
		wantRejected      bool
		wantResolvedName  string
		wantOperationHash bool
	}{
		{
			name: "simple query",
			query: `query {
				user {
					id
					name
				}
			}`,
			wantType:          "query",
			wantFields:        3,
			wantDepth:         2,
			wantVars:          0,
			wantResolvedName:  "<anonymous>",
			wantOperationHash: true,
		},
		{
			name: "named operation with variables",
			query: `query GetUser($id: ID!, $includeEmail: Boolean) {
				user(id: $id) {
					id
					name
				}
			}`,
			operationName:     "GetUser",
			wantType:          "query",
			wantFields:        3,
			wantDepth:         2,
			wantVars:          2,
			wantResolvedName:  "GetUser",
			wantOperationHash: true,
		},
		{
			name: "mutation",
			query: `mutation CreateUser($name: String!) {
				createUser(name: $name) {
					id
					name
				}
			}`,
			operationName:     "CreateUser",
			wantType:          "mutation",
			wantFields:        3,
			wantDepth:         2,
			wantVars:          1,
			wantResolvedName:  "CreateUser",
			wantOperationHash: true,
		},
		{
			name: "multiple operations without name is unresolved",
			query: `
				query GetUser { user { id } }
				query GetPosts { posts { id title } }
			`,
			wantSelectionErr: true,
		},
		{
			name:         "malformed query",
			query:        `query { user { `,
			wantParseErr: true,
		},
		{
			name: "reject nested @asOf",
			query: `query {
				users {
					posts @asOf(offsetSeconds: -10) {
						id
					}
				}
			}`,
			wantRejected: true,
		},
		{
			name: "reject future @asOf",
			query: `query {
				users @asOf(time: "2999-01-01T00:00:00Z") {
					id
				}
			}`,
			wantRejected: true,
		},
		{
			name:         "empty query",
			query:        "",
			wantRejected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			analysis := AnalyzeEnvelope(Envelope{
				Query:         tt.query,
				OperationName: tt.operationName,
			}, DefaultLimits())
			if (analysis.ParseError != nil) != tt.wantParseErr {
				t.Fatalf("ParseError presence = %v, want %v (err=%v)", analysis.ParseError != nil, tt.wantParseErr, analysis.ParseError)
			}
			if (analysis.SelectionError != nil) != tt.wantSelectionErr {
				t.Fatalf("SelectionError presence = %v, want %v (err=%v)", analysis.SelectionError != nil, tt.wantSelectionErr, analysis.SelectionError)
			}
			if (analysis.Rejected != nil) != tt.wantRejected {
				t.Fatalf("Rejected presence = %v, want %v (err=%v)", analysis.Rejected != nil, tt.wantRejected, analysis.Rejected)
			}
			if tt.wantParseErr || tt.wantSelectionErr || tt.wantRejected {
				return
			}
			if analysis.OperationType != tt.wantType {
				t.Fatalf("OperationType = %q, want %q", analysis.OperationType, tt.wantType)
			}
			if analysis.FieldCount != tt.wantFields {
				t.Fatalf("FieldCount = %d, want %d", analysis.FieldCount, tt.wantFields)
			}
			if analysis.SelectionDepth != tt.wantDepth {
				t.Fatalf("SelectionDepth = %d, want %d", analysis.SelectionDepth, tt.wantDepth)
			}
			if analysis.VariableCount != tt.wantVars {
				t.Fatalf("VariableCount = %d, want %d", analysis.VariableCount, tt.wantVars)
			}
			if analysis.OperationName != tt.wantResolvedName {
				t.Fatalf("OperationName = %q, want %q", analysis.OperationName, tt.wantResolvedName)
			}
			if (analysis.OperationHash != "") != tt.wantOperationHash {
				t.Fatalf("OperationHash presence = %v, want %v", analysis.OperationHash != "", tt.wantOperationHash)
			}
		})
	}
}

func TestAnalyzeEnvelope_ValidatesAsOfVariables(t *testing.T) {
	analysis := AnalyzeEnvelope(Envelope{
		Query: `query Q($offset: Int!) {
			users @asOf(offsetSeconds: $offset) {
				id
			}
		}`,
		OperationName: "Q",
		VariablesRaw:  []byte(`{"offset":10}`),
	}, DefaultLimits())
	if analysis.Rejected == nil {
		t.Fatalf("expected validation error for positive offset variable")
	}
	if got, want := analysis.Rejected.Error(), "@asOf offsetSeconds must be less than or equal to 0"; got != want {
		t.Fatalf("Rejected = %q, want %q", got, want)
	}
}

func TestAnalyzeEnvelope_FragmentCycleSafe(t *testing.T) {
	query := `
		fragment A on User {
			id
			...B
		}
		fragment B on User {
			name
			...A
		}
		query {
			user {
				...A
			}
		}
	`
	analysis := AnalyzeEnvelope(Envelope{Query: query}, DefaultLimits())
	if analysis.ParseError != nil || analysis.SelectionError != nil {
		t.Fatalf("unexpected parse/selection errors: parse=%v selection=%v", analysis.ParseError, analysis.SelectionError)
	}
	if analysis.FieldCount != 3 {
		t.Fatalf("FieldCount = %d, want %d", analysis.FieldCount, 3)
	}
}

func TestOperationHash_WhitespaceAndCommentsInsensitive(t *testing.T) {
	query1 := `
		query GetUsers {
			users { id name }
		}
	`
	query2 := `
		# comment
		query GetUsers { users { id name } }
	`

	a := AnalyzeEnvelope(Envelope{Query: query1, OperationName: "GetUsers"}, DefaultLimits())
	b := AnalyzeEnvelope(Envelope{Query: query2, OperationName: "GetUsers"}, DefaultLimits())
	if a.OperationHash == "" || b.OperationHash == "" {
		t.Fatalf("expected non-empty operation hashes")
	}
	if a.OperationHash != b.OperationHash {
		t.Fatalf("hash mismatch for semantically equivalent queries: %q vs %q", a.OperationHash, b.OperationHash)
	}
}

func TestOperationHash_MultiOperationSelection(t *testing.T) {
	query := `
		query A { users { id } }
		query B { posts { id title } }
	`
	a := AnalyzeEnvelope(Envelope{Query: query, OperationName: "A"}, DefaultLimits())
	b := AnalyzeEnvelope(Envelope{Query: query, OperationName: "B"}, DefaultLimits())
	if a.OperationHash == "" || b.OperationHash == "" {
		t.Fatalf("expected non-empty hashes for selected operations")
	}
	if a.OperationHash == b.OperationHash {
		t.Fatalf("expected different hashes for different selected operations")
	}
}

func TestAnalyzeEnvelope_AsOfOffsetDefaults(t *testing.T) {
	const (
		invalidInt = "@asOf offsetSeconds must be an Int"
		positive   = "@asOf offsetSeconds must be less than or equal to 0"
	)
	for _, tc := range []struct{ literal, want string }{
		{"0", ""}, {"-2147483648", ""},
		{"5", positive}, {"2147483647", positive},
		{"-2147483649", invalidInt}, {"2147483648", invalidInt},
		{"-1.0", invalidInt}, {`"-5"`, invalidInt},
	} {
		t.Run(tc.literal, func(t *testing.T) {
			a := AnalyzeEnvelope(Envelope{
				Query: "query($s: Int = " + tc.literal + ") { users @asOf(offsetSeconds: $s) { totalCount } }",
			}, DefaultLimits())
			if a.Operation == nil {
				t.Fatalf("operation missing: %+v", a)
			}
			var got string
			if a.Rejected != nil {
				got = a.Rejected.Error()
			}
			if got != tc.want {
				t.Fatalf("rejection = %q, want %q", got, tc.want)
			}
		})
	}
}

// Two operations that differ only in the order of their selections have the same shape.
func TestShapeDoesNotDependOnOrder(t *testing.T) {
	const fragments = " fragment F on Q { x { y } } fragment G on Q { g { ...F } ...F }"
	for name, tt := range map[string]struct {
		selections    []string
		fields, depth int
	}{
		"used at two depths":         {[]string{"...F", "a { b { ...F } }"}, 4, 4},
		"used inside a fragment":     {[]string{"...F", "...G", "a { ...G }"}, 4, 4},
		"used in inline fragments":   {[]string{"... on Q { ...F }", "a { ... { b { ...F } } }", "c"}, 5, 4},
		"used twice at one depth":    {[]string{"a { ...F }", "b { ...F }"}, 4, 3},
		"a deeper field without it":  {[]string{"...F", "a { b { c { d { e } } } }"}, 7, 5},
		"a fragment that is missing": {[]string{"a { ...Missing }", "b"}, 2, 2},
	} {
		t.Run(name, func(t *testing.T) {
			permute(tt.selections, func(selections []string) {
				query := "{ " + strings.Join(selections, " ") + " }" + fragments
				a := AnalyzeEnvelope(Envelope{Query: query}, DefaultLimits())
				if a.Operation == nil {
					t.Fatalf("%s wasn't analysed: %+v", query, a)
				}
				if a.FieldCount != tt.fields || a.SelectionDepth != tt.depth {
					t.Errorf("%s has %d fields and a depth of %d, want %d and %d", query, a.FieldCount, a.SelectionDepth, tt.fields, tt.depth)
				}
			})
		})
	}
}

// The selection limit refuses a query like the first one before its shape is counted, so this calls the count directly.
func TestShapeWalksEachFragmentOnce(t *testing.T) {
	var doubling strings.Builder
	doubling.WriteString("{ ...F0 }")
	for i := range 40 {
		fmt.Fprintf(&doubling, " fragment F%d on T { a { ...F%d } b { ...F%d } }", i, i+1, i+1)
	}
	doubling.WriteString(" fragment F40 on T { a }")

	for name, tt := range map[string]struct {
		query         string
		fields, depth int // a depth of 0 isn't checked
	}{
		"each uses the next twice": {doubling.String(), 81, 41},
		// These are always invalid, so the walk only has to end.
		"uses itself":    {"{ ...F } fragment F on T { a { ...F } }", 1, 0},
		"use each other": {"{ ...F } fragment F on T { a { ...G } } fragment G on T { b { ...F ...G } }", 2, 0},
	} {
		t.Run(name, func(t *testing.T) {
			doc, err := parser.Parse(parser.ParseParams{Source: tt.query})
			if err != nil {
				t.Fatal(err)
			}
			op, err := selectOperation(doc, "")
			if err != nil {
				t.Fatal(err)
			}
			fields, depth := countFieldsAndDepth(op.SelectionSet, buildFragmentMap(doc))
			if fields != tt.fields || (tt.depth != 0 && depth != tt.depth) {
				t.Fatalf("%d fields and a depth of %d, want %d and %d", fields, depth, tt.fields, tt.depth)
			}
		})
	}
}

// permute calls f with every order of items.
func permute(items []string, f func([]string)) {
	var from func(int)
	from = func(i int) {
		if i == len(items) {
			f(items)
			return
		}
		for j := i; j < len(items); j++ {
			items[i], items[j] = items[j], items[i]
			from(i + 1)
			items[i], items[j] = items[j], items[i]
		}
	}
	from(0)
}
