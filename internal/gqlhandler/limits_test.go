package gqlhandler

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"

	"github.com/stretchr/testify/assert"
)

// formats are the ways to send one query.
var formats = map[string]func(query string) request{
	"JSON":                func(q string) request { return asJSON(q) },
	"application/graphql": func(q string) request { return request{contentType: "application/graphql", body: q} },
	"form": func(q string) request {
		return request{contentType: "application/x-www-form-urlencoded", body: url.Values{"query": {q}}.Encode()}
	},
	"URL":         func(q string) request { return request{method: "GET", url: url.Values{"query": {q}}} },
	"HEAD":        func(q string) request { return request{method: "HEAD", url: url.Values{"query": {q}}} },
	"POST in URL": func(q string) request { return request{url: url.Values{"query": {q}}} },
	"page": func(q string) request {
		return request{method: "GET", accept: "text/html", url: url.Values{"query": {q}}}
	},
}

func assertRefused(t *testing.T, db *fakeDB, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	assert.Equal(t, status, w.Code)
	assert.Equal(t, "application/graphql-response+json; charset=utf-8", w.Header().Get("Content-Type"))
	assert.NotContains(t, w.Body.String(), `"data"`, "data would mean that the query ran")
	assert.Equal(t, code, errorCode(t, w))
	assert.Zero(t, db.take(), "nothing should reach the database")
}

func TestQueryLimits(t *testing.T) {
	const selections = 40
	nested := func(depth int) string {
		// Every bracket counts: { users ( where : { OR : [ { ... , so mix them.
		open, shut := "", ""
		for i := range depth - 2 {
			if i%2 == 0 {
				open, shut = open+"{AND:", "}"+shut
			} else {
				open, shut = open+"[", "]"+shut
			}
		}
		if depth%2 == 1 {
			return "{users(where:" + open + "{}" + shut + "){nodes{databaseId}}}"
		}
		return "{users(where:" + open + "[]" + shut + "){nodes{databaseId}}}"
	}
	tests := []struct {
		name     string
		ok, over string
	}{
		{"text", "{__typename}" + strings.Repeat(" ", 988), "{__typename}" + strings.Repeat(" ", 989)},
		{"selections", "{" + strings.Repeat("__typename ", selections) + "}", "{" + strings.Repeat("__typename ", selections+1) + "}"},
		{
			"selections in fragments", // 1 + 3 × (1 + 9) + 9
			"{__typename " + strings.Repeat("...F ", 3) + "} fragment F on Query{" + strings.Repeat("__typename ", 9) + "}",
			"{__typename __typename " + strings.Repeat("...F ", 3) + "} fragment F on Query{" + strings.Repeat("__typename ", 9) + "}",
		},
		{
			"selections in another operation",
			"query A{" + strings.Repeat("__typename ", selections-1) + "} query B{__typename}",
			"query A{" + strings.Repeat("__typename ", selections) + "} query B{__typename}",
		},
		{"alias", "{" + strings.Repeat("a", 256) + ":__typename}", "{" + strings.Repeat("a", 257) + ":__typename}"},
		{"nesting", nested(99), nested(100)},
		{"nesting, never closed", strings.Repeat("{a", 100), strings.Repeat("{a", 101)},
		{"nesting in square brackets", "{a(b:" + strings.Repeat("[", 98), "{a(b:" + strings.Repeat("[", 99)},
		{"nesting in round brackets", strings.Repeat("(", 100), strings.Repeat("(", 101)},
	}
	for _, tt := range tests {
		for format, build := range formats {
			t.Run(tt.name+"/"+format, func(t *testing.T) {
				if format == "page" && (strings.HasPrefix(tt.name, "selections") || tt.name == "alias") {
					t.Skip("a page doesn't parse its query")
				}
				db := &fakeDB{}
				config := testConfig(companySchema(t, db), db)
				config.Limits = gqlrequest.Limits{MaxQueryBytes: 1000, MaxSelections: selections}
				h := New(config)

				// Some of these are within the limit but have another error, which must be the one reported.
				status, message := http.StatusOK, ""
				switch {
				case format == "page":
				case tt.name == "selections in another operation":
					status, message = http.StatusUnprocessableEntity, "Must provide operation name"
				case strings.HasPrefix(tt.name, "nesting") && tt.name != "nesting":
					status, message = http.StatusBadRequest, "Syntax Error"
				}
				w := send(h, build(tt.ok))
				assert.Equal(t, status, w.Code, w.Body.String())
				assert.Contains(t, w.Body.String(), message)
				if tt.name == "alias" {
					assert.JSONEq(t, `{"data":{"`+strings.Repeat("a", 256)+`":"Query"}}`, w.Body.String())
				}
				db.take()
				assertRefused(t, db, send(h, build(tt.over)), http.StatusUnprocessableEntity, "QUERY_TOO_LARGE")
			})
		}
	}
}

// A fragment that isn't used is checked too, but one within the limit still gets its usual error.
func TestAliasInUnusedFragment(t *testing.T) {
	db := &fakeDB{}
	h := New(testConfig(companySchema(t, db), db))
	query := func(length int) request {
		return asJSON("{__typename} fragment F on Query{" + strings.Repeat("a", length) + ":__typename}")
	}
	assert.Contains(t, send(h, query(256)).Body.String(), `Fragment \"F\" is never used.`)
	assertRefused(t, db, send(h, query(257)), http.StatusUnprocessableEntity, "QUERY_TOO_LARGE")
}

func TestLimitsApplyToMutations(t *testing.T) {
	db := &fakeDB{}
	config := testConfig(companySchema(t, db), db)
	config.Limits.MaxSelections = 2
	h := New(config)
	const create = "a%:createCompany(input:{size:1}){__typename} "
	assert.Equal(t, http.StatusOK, send(h, asJSON("mutation{"+create[:1]+create[2:]+"}")).Code)
	assert.Equal(t, counts{Begins: 1, Commits: 1, Reads: 1, Writes: 1}, db.take())
	over := "mutation{" + strings.ReplaceAll(create, "%", "1") + strings.ReplaceAll(create, "%", "2") + "}"
	assertRefused(t, db, send(h, asJSON(over)), http.StatusUnprocessableEntity, "QUERY_TOO_LARGE")
}

func TestBodyLimit(t *testing.T) {
	const limit = 500
	pad := func(r request, size int) request {
		r.body += strings.Repeat(" ", size-len(r.body))
		return r
	}
	for format, build := range formats {
		r := build("{__typename}")
		if r.body == "" {
			continue
		}
		t.Run(format, func(t *testing.T) {
			db := &fakeDB{}
			config := testConfig(companySchema(t, db), db)
			config.MaxBodyBytes = limit
			h := New(config)

			assert.Equal(t, http.StatusOK, send(h, pad(r, limit)).Code)
			assertRefused(t, db, send(h, pad(r, limit+1)), http.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE")

			// A client doesn't have to say how much it will send.
			unknownLength := pad(r, limit+1).build()
			unknownLength.ContentLength = -1
			w := httptest.NewRecorder()
			h.ServeHTTP(w, unknownLength)
			assertRefused(t, db, w, http.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE")

			// The body is still limited when the query is in the URL, or the client asks for HTML.
			inURL := pad(request{contentType: r.contentType, url: url.Values{"query": {"{__typename}"}}}, limit+1)
			assertRefused(t, db, send(h, inURL), http.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE")
			page := pad(r, limit+1)
			page.accept = "text/html"
			assertRefused(t, db, send(h, page), http.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE")
		})
	}
}

func TestOperationLimits(t *testing.T) {
	const list, mutation = "{companies(first:3){nodes{size}}}", "mutation{createCompany(input:{size:1}){...on CreateCompanySuccess{company{size}}}}"
	tests := []struct {
		name, query    string
		enough, tooLow gqlcost.Limits
		message        string
	}{
		{"depth", list, gqlcost.Limits{MaxDepth: 2}, gqlcost.Limits{MaxDepth: 1}, "the query has a depth of 2, over the limit of 1"},
		{"rows", list, gqlcost.Limits{MaxRows: 3}, gqlcost.Limits{MaxRows: 2}, "the query could return an estimated 3 rows, over the limit of 2"},
		{"complexity", list, gqlcost.Limits{MaxComplexity: 5}, gqlcost.Limits{MaxComplexity: 4}, "the query has an estimated complexity of 5, over the limit of 4"},
		{"mutation", mutation, gqlcost.Limits{MaxComplexity: 3}, gqlcost.Limits{MaxComplexity: 2}, "the query has an estimated complexity of 3, over the limit of 2"},
	}
	for _, tt := range tests {
		for format, build := range formats {
			t.Run(tt.name+"/"+format, func(t *testing.T) {
				if format == "page" {
					t.Skip("a page doesn't run its query")
				}
				// A mutation can't be sent in every format, but one over a limit is refused for that first.
				refusedStatus, refusedCode := 0, "BAD_REQUEST"
				if tt.name == "mutation" {
					switch format {
					case "form", "POST in URL":
						refusedStatus = http.StatusUnprocessableEntity
					case "URL", "HEAD":
						refusedStatus, refusedCode = http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED"
					}
				}
				db := &fakeDB{}
				config := testConfig(nil, db)
				config.Snapshots = companySnapshot(t, db)
				for _, limits := range []gqlcost.Limits{{}, tt.enough} {
					config.CostLimits = limits
					w := send(New(config), build(tt.query))
					if refusedStatus != 0 {
						assertRefused(t, db, w, refusedStatus, refusedCode)
						continue
					}
					assert.Equal(t, http.StatusOK, w.Code)
					assert.NotZero(t, db.take())
				}
				config.CostLimits = tt.tooLow
				w := send(New(config), build(tt.query))
				assertRefused(t, db, w, http.StatusUnprocessableEntity, "QUERY_LIMIT_EXCEEDED")
				assert.Contains(t, w.Body.String(), tt.message)
			})
		}
	}

	t.Run("after validation", func(t *testing.T) {
		db := &fakeDB{}
		config := testConfig(nil, db)
		config.Snapshots = companySnapshot(t, db)
		config.CostLimits = gqlcost.Limits{MaxRows: 1}
		w := send(New(config), asJSON("{companies{nodes{nope}}}"))
		assert.Equal(t, http.StatusUnprocessableEntity, w.Code)
		assert.Contains(t, w.Body.String(), "Cannot query field")
	})
}
