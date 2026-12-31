package gqlrequest

import "testing"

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
