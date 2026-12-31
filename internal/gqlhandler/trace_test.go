package gqlhandler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"

	"github.com/go-sql-driver/mysql"
	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// lastExecution is the span of the latest request.
func lastExecution(t *testing.T, spans *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	ended := spans.Ended()
	for i := len(ended) - 1; i >= 0; i-- {
		if ended[i].Name() == "graphql.execute" {
			return ended[i]
		}
	}
	require.Fail(t, "no graphql.execute span")
	return nil
}

// assertOutcome checks how a span says that its request ended. errorType is empty if it worked.
func assertOutcome(t *testing.T, span sdktrace.ReadOnlySpan, errorType string, refused bool) {
	t.Helper()
	attributes := attribute.NewSet(span.Attributes()...)
	gotType, hasType := attributes.Value("error.type")
	gotRefused, hasRefused := attributes.Value("graphql.request.refused")

	assert.Equal(t, errorType != "", hasType, "has error.type")
	if hasType {
		assert.Equal(t, errorType, gotType.AsString())
	}
	assert.Equal(t, refused, hasRefused, "has graphql.request.refused")
	if hasRefused {
		assert.True(t, gotRefused.AsBool())
	}
	want := sdktrace.Status{Code: codes.Unset}
	if errorType != "" {
		want.Code = codes.Error
	}
	assert.Equal(t, want, span.Status())
	assert.Empty(t, span.Events())
}

func TestTracedOutcomes(t *testing.T) {
	const create = "mutation{createCompany(input:{size:1}){__typename}}"
	get := func(query string, rest ...string) request {
		values := url.Values{"query": {query}}
		for i := 0; i < len(rest); i += 2 {
			values.Set(rest[i], rest[i+1])
		}
		return request{method: http.MethodGet, url: values}
	}
	for _, tt := range []struct {
		name      string
		request   request
		db        *fakeDB
		status    int
		errorType string
	}{
		{name: "query", request: asJSON("{companies{totalCount}}"), status: 200},
		{name: "query by GET", request: get("{companies{totalCount}}"), status: 200},
		{name: "mutation", request: asJSON(create), status: 200},
		{name: "typed error", request: asJSON(create), db: &fakeDB{onWrite: failWrite(1, errDuplicate)}, status: 200},

		{name: "malformed JSON", request: request{contentType: "application/json", body: "{"}, status: 400, errorType: "BAD_REQUEST"},
		{name: "no query", request: request{method: http.MethodGet}, status: 422, errorType: "BAD_REQUEST"},
		{name: "bad @asOf", request: asJSON("{companies @asOf(offsetSeconds:5){totalCount}}"), status: 422, errorType: "BAD_REQUEST"},
		{name: "bad @asOf by GET", request: get("{companies @asOf(offsetSeconds:5){totalCount}}"), status: 422, errorType: "BAD_REQUEST"},
		{name: "method", request: request{method: http.MethodPut}, status: 405, errorType: "METHOD_NOT_ALLOWED"},
		{name: "mutation by GET", request: get(create), status: 405, errorType: "METHOD_NOT_ALLOWED"},
		{name: "content type", request: request{contentType: "text/plain", body: "{}"}, status: 415, errorType: "UNSUPPORTED_MEDIA_TYPE"},
		{name: "body too large", request: request{contentType: "application/json", body: strings.Repeat(" ", gqlrequest.DefaultMaxBodyBytes+1)}, status: 413, errorType: "REQUEST_TOO_LARGE"},
		{name: "too many selections", request: asJSON("{" + strings.Repeat("__typename ", 21) + "}"), status: 422, errorType: "QUERY_TOO_LARGE"},
		{name: "too many selections by GET", request: get("{" + strings.Repeat("__typename ", 21) + "}"), status: 422, errorType: "QUERY_TOO_LARGE"},
		{name: "too deep", request: asJSON("{companies{nodes{users{nodes{company{size}}}}}}"), status: 422, errorType: "QUERY_LIMIT_EXCEEDED"},
		{name: "syntax error", request: asJSON("{"), status: 400, errorType: "SYNTAX_ERROR"},
		{name: "syntax error by GET", request: get("{"), status: 400, errorType: "SYNTAX_ERROR"},
		{name: "unreadable character", request: asJSON("{\x01}"), status: 400, errorType: "SYNTAX_ERROR"},
		{name: "unknown field", request: asJSON("{nope}"), status: 422, errorType: "VALIDATION_FAILED"},
		{name: "unknown field by GET", request: get("{nope}"), status: 422, errorType: "VALIDATION_FAILED"},
		{name: "unknown operation", request: asJSON("query A{__typename}", `"operationName":"B"`), status: 422, errorType: "OPERATION_INVALID"},
		{name: "unknown operation by GET", request: get("query A{__typename}", "operationName", "B"), status: 422, errorType: "OPERATION_INVALID"},
		{name: "wrong variable", request: asJSON("query($v:Boolean!){__typename @include(if:$v)}"), status: 422, errorType: "OPERATION_INVALID"},
		{name: "wrong variable in a mutation", request: asJSON("mutation($v:Boolean!){createCompany(input:{size:1}){__typename @include(if:$v)}}"), status: 422, errorType: "OPERATION_INVALID"},

		{name: "field fails", request: asJSON(`{company(id:"bad"){databaseId}}`), status: 200, errorType: "_OTHER"},
		{name: "field fails by GET", request: get(`{company(id:"bad"){databaseId}}`), status: 200, errorType: "_OTHER"},
		{name: "commit refused", request: asJSON(create), db: &fakeDB{commitErr: errConflict}, status: 200, errorType: "COMMIT_FAILED"},
		{name: "commit unknown", request: asJSON(create), db: &fakeDB{commitErr: mysql.ErrInvalidConn}, status: 200, errorType: "COMMIT_OUTCOME_UNKNOWN"},
		{name: "no transaction", request: asJSON(create), db: &fakeDB{beginErr: errors.New("oops")}, status: 500, errorType: "INTERNAL_ERROR"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spans := recordSpans(t)
			db := tt.db
			if db == nil {
				db = &fakeDB{}
			}
			config := testConfig(companySchema(t, db), db)
			config.Snapshots = companySnapshot(t, db)
			config.Limits.MaxSelections = 20
			config.CostLimits = gqlcost.Limits{MaxDepth: 3}
			w := send(New(config), tt.request)
			require.Equal(t, tt.status, w.Code, w.Body.String())
			assertOutcome(t, lastExecution(t, spans), tt.errorType, tt.status/100 == 4)
		})
	}
}

// A URL that can't be read doesn't fit in the table, because its requests are encoded.
func TestTracedMalformedURL(t *testing.T) {
	spans := recordSpans(t)
	r := httptest.NewRequest(http.MethodGet, "/graphql", nil)
	r.URL.RawQuery = "query=%zz"
	w := httptest.NewRecorder()
	New(testConfig(companySchema(t, &fakeDB{}), &fakeDB{})).ServeHTTP(w, r)
	require.Equal(t, 400, w.Code)
	assertOutcome(t, lastExecution(t, spans), "BAD_REQUEST", true)
}

func TestTracedCancellation(t *testing.T) {
	timedOut, stop := context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), timeoutError{time.Second})
	defer stop()
	gone, leave := context.WithCancel(context.Background())
	leave()
	for name, tt := range map[string]struct {
		ctx  context.Context
		want string
	}{
		"timed out":   {timedOut, "REQUEST_TIMEOUT"},
		"client gone": {gone, "REQUEST_CANCELLED"},
	} {
		for _, query := range []string{"{companies{nodes{size}}}", "mutation{createCompany(input:{size:1}){__typename}}"} {
			t.Run(name+" "+query, func(t *testing.T) {
				spans := recordSpans(t)
				db, w := &fakeDB{}, httptest.NewRecorder()
				New(testConfig(companySchema(t, db), db)).ServeHTTP(w, asJSON(query).build().WithContext(tt.ctx))
				require.Equal(t, 200, w.Code)
				assertOutcome(t, lastExecution(t, spans), tt.want, false)
			})
		}
	}
}

func TestTracedServerFailures(t *testing.T) {
	scalar := func(serialize func() any) *graphql.Scalar {
		return graphql.NewScalar(graphql.ScalarConfig{Name: "Value", Serialize: func(any) any { return serialize() }})
	}
	succeed := func(graphql.ResolveParams) (any, error) { return "", nil }

	t.Run("result can't be encoded", func(t *testing.T) {
		spans := recordSpans(t)
		schema := mutationSchemaOf(t, scalar(func() any { return math.Inf(1) }), succeed)
		w := send(New(testConfig(schema, &fakeDB{})), asJSON("mutation{run}"))
		require.Equal(t, 500, w.Code)
		assertOutcome(t, lastExecution(t, spans), "INTERNAL_ERROR", false)
	})
	t.Run("panic before responding", func(t *testing.T) {
		spans := recordSpans(t)
		schema := mutationSchemaOf(t, scalar(func() any { return actsAsJSON(func() { panic("secret") }) }), succeed)
		assert.Panics(t, func() { send(New(testConfig(schema, &fakeDB{})), asJSON("mutation{run}")) })
		assertOutcome(t, lastExecution(t, spans), "INTERNAL_ERROR", false)
	})
	t.Run("panic while responding", func(t *testing.T) {
		spans := recordSpans(t)
		assert.Panics(t, func() {
			New(testConfig(mutationSchema(t, succeed), &fakeDB{})).ServeHTTP(brokenWriter{httptest.NewRecorder()}, asJSON("mutation{run}").build())
		})
		assertOutcome(t, lastExecution(t, spans), "INTERNAL_ERROR", false)
	})
}

// The first code is used, even if it isn't in the first error.
func TestTracedErrorCode(t *testing.T) {
	spans := recordSpans(t)
	failing := func(err error) *graphql.Field {
		return &graphql.Field{Type: graphql.String, Resolve: func(graphql.ResolveParams) (any, error) { return nil, err }}
	}
	schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: graphql.NewObject(graphql.ObjectConfig{Name: "Query", Fields: graphql.Fields{
		"plain": failing(errors.New("oops")),
		"busy":  failing(&mysql.MySQLError{Number: 8176, Message: "out of memory"}),
	}})})
	require.NoError(t, err)
	w := send(New(testConfig(&schema, &fakeDB{})), asJSON("{plain busy}"))
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), "DATABASE_BUSY")
	assertOutcome(t, lastExecution(t, spans), "DATABASE_BUSY", false)
}

// Error messages can repeat what the client sent, so nothing in the span may come from them.
func TestFailuresDoNotTraceValues(t *testing.T) {
	const marker = "SECRET"
	for name, r := range map[string]request{
		"field name":     asJSON("{" + marker + "}"),
		"argument value": asJSON(`{company(id:"` + marker + `"){databaseId}}`),
		"wrong literal":  asJSON(`{companies(first:"` + marker + `"){totalCount}}`),
		"syntax error":   asJSON("{a(b:" + marker),
		"bad character":  asJSON("{a \"" + marker),
		"variable":       asJSON("query($v:Int!){companies(first:$v){totalCount}}", `"variables":{"v":"`+marker+`"}`),
		"variable name":  asJSON("query($" + marker + ":Int!){companies(first:$" + marker + "){totalCount}}"),
		"malformed JSON": {contentType: "application/json", body: `{"query":` + marker},
		"content type":   {contentType: "text/" + marker, body: marker},
		"by GET":         {method: http.MethodGet, url: url.Values{"query": {"{" + marker + "}"}}},
	} {
		t.Run(name, func(t *testing.T) {
			spans := recordSpans(t)
			w := send(New(testConfig(companySchema(t, &fakeDB{}), &fakeDB{})), r)
			span := lastExecution(t, spans)
			require.Equal(t, codes.Error, span.Status().Code, w.Body.String())
			traced := fmt.Sprintf("%v %v %v", span.Attributes(), span.Events(), span.Status())
			assert.NotContains(t, strings.ToUpper(traced), marker)
		})
	}
}

func TestFirstCode(t *testing.T) {
	coded := func(code any) gqlerrors.FormattedError {
		return gqlerrors.FormattedError{Extensions: map[string]any{"code": code}}
	}
	plain := gqlerrors.FormattedError{}
	for want, errs := range map[string][]gqlerrors.FormattedError{
		"":       nil,
		"_OTHER": {plain, coded(1)},
		"A":      {plain, coded("A"), coded("B")},
		"B":      {coded("B"), plain, coded("A")},
	} {
		assert.Equal(t, want, firstCode(errs))
	}
}
