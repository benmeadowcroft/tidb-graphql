package gqlhandler

import (
	"bytes"
	"encoding/json"
	"flag"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var update = flag.Bool("update", false, "rewrite testdata/responses.json")

type recordedResponse struct {
	Name     string          `json:"name"`
	Status   int             `json:"status"`
	Database counts          `json:"database"`
	Body     json.RawMessage `json:"body"`
}

// TestResponses checks whole responses, so that a change to what clients see is deliberate. They were first recorded
// from the graphql-go/handler library, and compared with this handler's when it replaced the library. Statuses, and
// which responses have data, now follow the GraphQL over HTTP specification.
func TestResponses(t *testing.T) {
	const (
		byID     = "{ companies { nodes { databaseId } } }"
		first    = "query($n:Int){ companies(first:$n) { nodes { databaseId } } }"
		required = "query($n:NonNegativeInt!){ companies(first:$n) { nodes { databaseId } } }"
		asOf     = "query($o:Int!){ companies @asOf(offsetSeconds:$o) { nodes { databaseId } } }"
		twoAsOf  = "query A { companies @asOf(offsetSeconds:5) { nodes { databaseId } } }"
	)
	raw := func(body string) request { return request{contentType: "application/json", body: body} }
	get := func(values ...string) request {
		r := request{method: "GET", url: url.Values{}}
		for i := 0; i < len(values); i += 2 {
			r.url.Set(values[i], values[i+1])
		}
		return r
	}
	tests := []struct {
		name    string
		request request
	}{
		// Bodies
		{"empty body", raw("")},
		{"spaces", raw("   ")},
		{"null", raw("null")},
		{"array", raw("[]")},
		{"array of requests", raw("[" + jsonBody("{__typename}") + "]")},
		{"number", raw("1")},
		{"not JSON", raw("{query")},
		{"trailing text", raw(jsonBody("{__typename}") + " x")},
		{"two objects", raw(jsonBody("{__typename}") + jsonBody("{__typename}"))},
		{"query is null", raw(`{"query":null}`)},
		{"query is a number", raw(`{"query":1}`)},
		{"operationName is a number", raw(`{"query":"{__typename}","operationName":1}`)},
		{"operationName is null", raw(`{"query":"{__typename}","operationName":null}`)},
		{"variables is an array", asJSON("{__typename}", `"variables":[]`)},
		{"variables is a number", asJSON("{__typename}", `"variables":1`)},
		{"variables is a string", asJSON("{__typename}", `"variables":"{}"`)},
		{"variables is null", asJSON("{__typename}", `"variables":null`)},
		{"duplicate keys", raw(`{"query":"{a}","query":"{__typename}"}`)},
		{"odd key capitals", raw(`{"Query":"{__typename}","OPERATIONNAME":""}`)},
		{"extensions", asJSON("{__typename}", `"extensions":{"a":1}`)},
		{"byte order mark", raw("\ufeff" + jsonBody("{__typename}"))},
		{"invalid UTF-8", raw("{\"query\":\"{__typename} #\xff\"}")},
		{"application/graphql", request{contentType: "application/graphql", body: "{ __typename }"}},
		{"form", request{contentType: "application/x-www-form-urlencoded", body: url.Values{"query": {"{ __typename }"}}.Encode()}},
		{"no content type", request{body: jsonBody("{__typename}")}},

		// Documents
		{"blank query", asJSON("  ")},
		{"comment only", asJSON("# hi")},
		{"syntax error", asJSON("{ companies { nodes { ")},
		{"syntax error, two lines", asJSON("{ companies {\n nodes { databaseId ) } } }")},
		{"unexpected character", asJSON("{ companies ? }")},
		{"unterminated string", asJSON("{ company(id: \"abc) { databaseId } }")},
		{"fragments only", asJSON("fragment F on Companies { databaseId }")},
		{"subscription", asJSON("subscription { a }")},
		{"type definition", asJSON("type A { b: Int }")},
		{"type definition and query", asJSON("type A { b: Int } { __typename }")},
		{"query", asJSON("{ companies { nodes { databaseId size users { nodes { databaseId } } } } }")},
		{"introspection", asJSON("{ __schema { queryType { name } } }")},

		// Operations
		{"several operations, named", asJSON("query A { a:__typename } query B { b:__typename }", `"operationName":"B"`)},
		{"several operations, no name", asJSON("query A { a:__typename } query B { b:__typename }")},
		{"unknown operation", asJSON("query A { __typename }", `"operationName":"B"`)},
		{"unknown operation and field", asJSON("query A { nope }", `"operationName":"B"`)},
		{"same operation twice", asJSON("query A { __typename } query A { __typename }", `"operationName":"A"`)},
		{"anonymous and named", asJSON("{ __typename } query A { __typename }")},

		// Validation
		{"unknown field", asJSON("{ companys { nodes { databaseId } } }")},
		{"unknown nested fields", asJSON("{ companies { nodes { sise users { nodes { databaseID } } } } }")},
		{"unknown type", asJSON("{ ...F } fragment F on Querry { __typename }")},
		{"unknown argument", asJSON("{ companies(frst: 1) { nodes { databaseId } } }")},
		{"unknown directive", asJSON("{ companies @nope { nodes { databaseId } } }")},
		{"unknown fragment", asJSON("{ ...F }")},
		{"unused fragment", asJSON("{ __typename } fragment F on Companies { databaseId }")},
		{"fragment cycle", asJSON("{ ...A } fragment A on Query { ...B } fragment B on Query { ...A }")},
		{"same fragment twice", asJSON("{ ...A } fragment A on Query { __typename } fragment A on Query { __typename }")},
		{"wrong variable type", asJSON("query($n:Int!){ companies(first:$n) { nodes { databaseId } } }")},
		{"undefined variable", asJSON("{ companies(first:$n) { nodes { databaseId } } }")},
		{"unused variable", asJSON("query($n:Int){ __typename }")},
		{"wrong value", asJSON("{ companies(first:\"x\") { nodes { databaseId } } }")},
		{"no selection", asJSON("{ companies }")},
		{"selection on scalar", asJSON("{ companies { nodes { databaseId { a } } } }")},
		{"conflict", asJSON("{ a: companies { nodes { databaseId } } a: users { nodes { databaseId } } }")},
		{"conflict in arguments", asJSON("{ companies(first:1) { nodes { databaseId } } companies(first:2) { nodes { databaseId } } }")},
		{"conflict and unknown field", asJSON("{ a: companies { nodes { databaseId } } a: users { nodes { databaseId } } nope }")},
		{"same input object in another order", asJSON("mutation{ createUser(input:{companyId:1,databaseId:2}){__typename} createUser(input:{databaseId:2,companyId:1}){__typename} }")},

		// Variables
		{"missing required variable", asJSON(required)},
		{"invalid variable", asJSON(required, `"variables":{"n":"x"}`)},
		{"variable", asJSON(required, `"variables":{"n":2}`)},
		{"large number", asJSON(first, `"variables":{"n":9007199254740993}`)},
		{"large number for the right type", asJSON(required, `"variables":{"n":9007199254740993}`)},
		{"decimal number", asJSON(required, `"variables":{"n":1.5}`)},
		{"whole decimal", asJSON(required, `"variables":{"n":1.0}`)},
		{"exponent", asJSON(required, `"variables":{"n":1e1}`)},

		// Running
		{"resolver error", asJSON("{\n company(id:\"bad\") { databaseId } }")},
		{"mutation", asJSON("mutation { createCompany(input:{size:1}) { __typename } }")},
		{"mutation returns a failure", asJSON("mutation { deleteCompany(id:\"bad\") { __typename } }")},
		{"one of two mutations fails", asJSON("mutation { a: createCompany(input:{size:1}) { __typename } b: deleteCompany(id:\"bad\") { __typename } }")},

		// @asOf
		{"asOf", asJSON("{ companies @asOf(offsetSeconds:-1) { nodes { databaseId } } }")},
		{"asOf in the future", asJSON("{ companies @asOf(offsetSeconds:5) { nodes { databaseId } } }")},
		{"asOf in the future, and unknown field", asJSON("{ companies @asOf(offsetSeconds:5) { nodes { nope } } }")},
		{"asOf bad time", asJSON("{ companies @asOf(time:\"x\") { nodes { databaseId } } }")},
		{"asOf no arguments", asJSON("{ companies @asOf { nodes { databaseId } } }")},
		{"asOf both arguments", asJSON("{ companies @asOf(time:\"2020-01-01T00:00:00Z\",offsetSeconds:-1) { nodes { databaseId } } }")},
		{"asOf decimal", asJSON("{ companies @asOf(offsetSeconds:1.5) { nodes { databaseId } } }")},
		{"asOf nested", asJSON("{ companies { nodes { users @asOf(offsetSeconds:-1) { nodes { databaseId } } } } }")},
		{"asOf on a mutation", asJSON("mutation { createCompany(input:{size:1}) @asOf(offsetSeconds:-1) { __typename } }")},
		{"asOf variable", asJSON(asOf, `"variables":{"o":-1}`)},
		{"asOf variable, whole decimal", asJSON(asOf, `"variables":{"o":-1.0}`)},
		{"asOf variable missing", asJSON(asOf)},
		{"asOf error with unknown operation", asJSON(twoAsOf, `"operationName":"B"`)},
		{"asOf error in the other operation", asJSON(twoAsOf+" query B { __typename }", `"operationName":"B"`)},

		// URLs
		{"GET nothing", get()},
		{"GET query", get("query", "{ __typename }")},
		{"GET raw", request{method: "GET", accept: "text/html", url: url.Values{"query": {"{ __typename }"}, "raw": {""}}}},
		{"GET variables", get("query", required, "variables", `{"n":3}`)},
		{"GET broken variables", get("query", required, "variables", `{"n":`)},
		{"GET asOf variable", get("query", asOf, "variables", `{"o":-1}`)},
		{"GET asOf error", get("query", twoAsOf)},
		{"GET syntax error", get("query", "{ a")},
		{"POST with a query in the URL", request{url: url.Values{"query": {byID}}}},
		{"POST with an empty query in the URL", request{url: url.Values{"query": {""}}, contentType: "application/json", body: jsonBody(byID)}},
		{"POST with two queries", request{url: url.Values{"query": {byID}}, contentType: "application/json", body: jsonBody(byID)}},
		{"Accept JSON and HTML", request{accept: "text/html,application/json", contentType: "application/json", body: jsonBody(byID)}},
	}

	db := &fakeDB{}
	h := New(testConfig(companySchema(t, db), db))
	const file = "testdata/responses.json"
	want := map[string]recordedResponse{}
	if !*update {
		contents, err := os.ReadFile(file)
		require.NoError(t, err)
		var all []recordedResponse
		require.NoError(t, json.Unmarshal(contents, &all))
		for _, response := range all {
			want[response.Name] = response
		}
		assert.Len(t, all, len(tests))
	}

	var recorded []recordedResponse
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := send(h, tt.request)
			got := recordedResponse{Name: tt.name, Status: w.Code, Database: db.take(), Body: w.Body.Bytes()}
			recorded = append(recorded, got)

			contentType := "application/json; charset=utf-8"
			if got.Status != 200 {
				contentType = "application/graphql-response+json; charset=utf-8"
				assert.NotContains(t, string(got.Body), `"data"`)
				if strings.HasPrefix(tt.request.body, `{"query":"mutation`) {
					assert.LessOrEqual(t, got.Database.Begins, 1)
				}
				assert.Zero(t, got.Database.Reads+got.Database.Writes)
			}
			assert.Equal(t, contentType, w.Header().Get("Content-Type"))
			if !*update {
				assert.Equal(t, want[tt.name].Status, got.Status)
				assert.Equal(t, want[tt.name].Database, got.Database)
				assert.JSONEq(t, string(want[tt.name].Body), string(got.Body))
			}
		})
	}
	if *update {
		var out bytes.Buffer
		encoder := json.NewEncoder(&out)
		encoder.SetEscapeHTML(false)
		encoder.SetIndent("", "  ")
		require.NoError(t, encoder.Encode(recorded))
		require.NoError(t, os.WriteFile(file, out.Bytes(), 0o600))
	}
}

// The layout of a response is part of what clients have always received.
func TestResponseLayout(t *testing.T) {
	db := &fakeDB{}
	w := send(New(testConfig(companySchema(t, db), db)), asJSON("{ __typename }"))
	assert.Equal(t, "{\n\t\"data\": {\n\t\t\"__typename\": \"Query\"\n\t}\n}", w.Body.String())
}

// TestWhichMutationsRun sends a mutation in every way the endpoint accepts a query. A mutation may only run when both
// its method and its format allow it, and never outside a transaction.
func TestWhichMutationsRun(t *testing.T) {
	const (
		query    = "query Q { companies { nodes { databaseId } } }"
		mutation = "mutation M($n:Int) { createCompany(input:{size:$n}) { __typename } }"
	)
	documents := map[string]string{"none": "", "query": query, "mutation": mutation, "both": query + " " + mutation}
	names := []string{"none", "query", "mutation", "both"}
	// The formats that a mutation in the body can run in, for each content type.
	formats := map[string]string{
		"":                                      "",
		"application/json":                      "json",
		"application/json; charset=utf-8":       "json",
		"text/plain":                            "",
		"bad//type;;":                           "",
		"Application/X-WWW-Form-Urlencoded":     "",
		"application/graphql":                   "text",
		"application/graphql;charset=utf-8":     "text",
		"application/x-www-form-urlencoded":     "",
		"Application/GraphQL":                   "text",
		"application/graphql ; charset=utf-8":   "text",
		"application/graphql; charset=utf-8;;;": "",
	}

	db := &fakeDB{}
	h := New(testConfig(companySchema(t, db), db))
	ran := 0
	for _, method := range []string{"GET", "POST", "PUT", "HEAD", "DELETE", "PATCH"} {
		for contentType, mutationFormat := range formats {
			for _, inURL := range names {
				for _, inBody := range names {
					for _, operation := range []string{"", "Q", "M", "Unknown"} {
						for _, variables := range []string{"", `{"n":1}`, `{"n":"x"}`, "null", `{"n":`} {
							for _, format := range []string{"json", "text", "form"} {
								if inBody == "none" && format != "json" {
									continue
								}
								values := func(document string) url.Values {
									v := url.Values{"query": {document}}
									if operation != "" {
										v.Set("operationName", operation)
									}
									if variables != "" {
										v.Set("variables", variables)
									}
									return v
								}
								r := request{method: method, contentType: contentType}
								// The parts of a place without the query are ignored.
								r.url = url.Values{"operationName": {"Elsewhere"}, "variables": {"[", "["}}
								if inURL != "none" {
									r.url = values(documents[inURL])
								}
								if inBody != "none" {
									switch format {
									case "json":
										var rest []string
										if operation != "" {
											rest = append(rest, `"operationName":"`+operation+`"`)
										}
										if variables != "" {
											rest = append(rest, `"variables":`+variables)
										}
										r.body = jsonBody(documents[inBody], rest...)
									case "text":
										r.body = documents[inBody]
									case "form":
										r.body = values(documents[inBody]).Encode()
									}
								}

								// Which document runs, and whether it's understood.
								document, allowed := "none", false
								operationName, variablesOK := operation, variables != `{"n":"x"}`
								switch {
								case method == "POST" && inURL == "none":
									document, allowed = inBody, format == mutationFormat
									if format == "json" && variables == `{"n":` {
										allowed = false
									}
									if format == "text" {
										operationName, variablesOK = "", true
									}
								}
								picked := (document == "mutation" && (operationName == "" || operationName == "M")) ||
									(document == "both" && operationName == "M")
								want := allowed && picked && variablesOK

								w := send(h, r)
								did := db.take()
								if want && w.Code != 200 {
									t.Fatalf("a mutation that should run got %d: %s", w.Code, w.Body.String())
								}
								description := strings.Join([]string{method, contentType, inURL, inBody, format, operation, variables, w.Body.String()}, " | ")
								// Wrong variables are only found once the transaction has started. Nothing then runs in it.
								wantDid := counts{Reads: did.Reads}
								if allowed && picked {
									wantDid.Begins, wantDid.Rollbacks = 1, 1
								}
								if want {
									ran++
									wantDid.Writes = 1
									wantDid.Commits, wantDid.Rollbacks = 1, 0
								}
								if did != wantDid || (did.Reads > 0 && w.Code != 200) {
									t.Fatalf("did %+v, want %+v: %s", did, wantDid, description)
								}
							}
						}
					}
				}
			}
		}
	}
	assert.Positive(t, ran)
}

func TestMutationInTheWrongPlaceIsExplained(t *testing.T) {
	const mutation = "mutation { createCompany(input:{size:1}) { __typename } }"
	db := &fakeDB{}
	h := New(testConfig(companySchema(t, db), db))
	inURL := url.Values{"query": {mutation}}
	for name, tt := range map[string]struct {
		request     request
		status      int
		code, allow string
	}{
		"POST in the URL": {request{url: inURL}, 422, "BAD_REQUEST", ""},
		"form":            {request{contentType: "application/x-www-form-urlencoded", body: inURL.Encode()}, 422, "BAD_REQUEST", ""},
		"GET":             {request{method: "GET", url: inURL}, 405, "METHOD_NOT_ALLOWED", "POST"},
		"HEAD":            {request{method: "HEAD", url: inURL}, 405, "METHOD_NOT_ALLOWED", "POST"},
	} {
		t.Run(name, func(t *testing.T) {
			w := send(h, tt.request)
			assert.Equal(t, tt.allow, w.Header().Get("Allow"))
			assert.Contains(t, w.Body.String(), `"a mutation must be in the JSON or application/graphql body of a POST"`)
			assertRefused(t, db, w, tt.status, tt.code)
		})
	}
}
