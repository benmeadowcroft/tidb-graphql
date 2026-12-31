package gqlhandler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/observability"
	"tidb-graphql/internal/schemarefresh"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type noSnapshot struct{ err error }

func (n noSnapshot) SelectSnapshot(context.Context) (schemarefresh.Selection, error) {
	return schemarefresh.Selection{}, n.err
}

func TestNoSnapshot(t *testing.T) {
	for _, tt := range []struct {
		err    error
		status int
		body   string
	}{
		{schemarefresh.ErrSchemaNotReady, 503, "schema not ready\n"},
		{schemarefresh.ErrRoleSchemaNotAvailable, 403, "role schema not available\n"},
	} {
		db := &fakeDB{}
		config := testConfig(nil, db)
		config.Snapshots = noSnapshot{tt.err}
		h := New(config)
		for _, r := range []request{asJSON("{__typename}"), asJSON("mutation{a}"), asJSON("{"), {method: "GET", accept: "text/html"}} {
			w := send(h, r)
			assert.Equal(t, tt.status, w.Code)
			assert.Equal(t, tt.body, w.Body.String())
			assert.Zero(t, db.take())
		}
	}
}

// refreshingSnapshots gives a different schema each time it is asked, as if a refresh had just finished.
type refreshingSnapshots struct {
	schemas []*graphql.Schema
	asked   int
}

func (r *refreshingSnapshots) SelectSnapshot(context.Context) (schemarefresh.Selection, error) {
	schema := r.schemas[r.asked]
	r.asked++
	name := schema.QueryType().Fields()["version"].Description
	return schemarefresh.Selection{Snapshot: &schemarefresh.Snapshot{Schema: schema, Costs: gqlcost.NewSchema(schema, nil)}, Role: "viewer", Fingerprint: name}, nil
}

func TestOneSnapshotForEachRequest(t *testing.T) {
	version := func(name string) *graphql.Schema {
		schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: graphql.NewObject(graphql.ObjectConfig{Name: "Query", Fields: graphql.Fields{
			"version": {Type: graphql.String, Description: name, Resolve: func(p graphql.ResolveParams) (any, error) {
				logging.FromContext(p.Context).Info("resolving")
				return name, nil
			}},
			"only" + name: {Type: graphql.String},
		}})})
		require.NoError(t, err)
		return &schema
	}
	config := testConfig(nil, &fakeDB{})
	snapshots := &refreshingSnapshots{schemas: []*graphql.Schema{version("Old"), version("New")}}
	config.Snapshots = snapshots
	h := New(config)

	for i, name := range []string{"Old", "New"} {
		var logs bytes.Buffer
		r := asJSON("{version only" + name + "}").build()
		r = r.WithContext(logging.WithLogger(r.Context(), &logging.Logger{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assert.JSONEq(t, `{"data":{"version":"`+name+`","only`+name+`":null}}`, w.Body.String())
		assert.Contains(t, logs.String(), `"schema_fingerprint":"`+name+`"`)
		assert.Equal(t, i+1, snapshots.asked)
	}
}

func TestPages(t *testing.T) {
	query := url.Values{"query": {`mutation{createCompany(input:{size:1}){__typename}} # </script>`}, "variables": {`{"a":"b"}`}, "operationName": {"Op"}}
	for _, tt := range []struct {
		name     string
		graphiQL bool
		contains []string
	}{
		{"Playground", false, []string{"GraphQLPlayground.init", `endpoint: "/graphql"`, `subscriptionEndpoint: "ws://example.com/subscriptions"`}},
		{"GraphiQL", true, []string{"React.createElement(GraphiQL", `query: "mutation{createCompany(input:{size:1}){__typename}} # \u003c/script\u003e"`, `variables: "{\n  \"a\": \"b\"\n}"`, `operationName: "Op"`}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db := &fakeDB{}
			config := testConfig(companySchema(t, db), db)
			config.GraphiQL = tt.graphiQL
			h := New(config)

			w := send(h, request{method: "GET", accept: "text/html,*/*", url: query})
			assert.Equal(t, 200, w.Code)
			assert.Equal(t, "text/html; charset=utf-8", w.Header().Get("Content-Type"))
			for _, part := range tt.contains {
				assert.Contains(t, w.Body.String(), part)
			}
			assert.Zero(t, db.take(), "opening a page must not run its query")

			empty := send(h, request{method: "GET", accept: "text/html"})
			assert.Equal(t, 200, empty.Code)
			assert.Contains(t, empty.Body.String(), "<!DOCTYPE html>")
		})
	}
}

// Every error must have the location graphql-go gives when it keeps the text of the query.
func TestErrorLocations(t *testing.T) {
	var item *graphql.Object
	item = graphql.NewObject(graphql.ObjectConfig{Name: "Item", Fields: graphql.FieldsThunk(func() graphql.Fields {
		fail := func(graphql.ResolveParams) (any, error) { return nil, errors.New("oops") }
		same := func(graphql.ResolveParams) (any, error) { return map[string]any{}, nil }
		return graphql.Fields{
			"fail":     {Type: graphql.String, Resolve: fail},
			"required": {Type: graphql.NewNonNull(graphql.String), Resolve: fail},
			"missing":  {Type: graphql.NewNonNull(graphql.String)},
			"item":     {Type: item, Resolve: same, Args: graphql.FieldConfigArgument{"n": {Type: graphql.Int}}},
			"must":     {Type: graphql.NewNonNull(item), Resolve: same},
		}
	})})
	schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: item})
	require.NoError(t, err)
	h := New(testConfig(&schema, &fakeDB{}))

	for name, query := range map[string]string{
		"resolver":                 "{ item { fail } }",
		"passed up by non-null":    "{ item { must { must { required } } } }",
		"missing non-null value":   "{ item { must { missing } } }",
		"in a fragment":            "{ ...F } fragment F on Item { item { fail } }",
		"variable":                 "query ( $n : Int ) { item ( n : $n ) { __typename } }",
		"required variable":        "query ( $m : Int = 1 , $n : Int! ) { item ( n : $n ) { a : item ( n : $m ) { __typename } } }",
		"two copies of one field":  "{ item { fail } item { fail } }",
		"validation":               "{ item { nope } }",
		"no location":              "query A { item { fail } } query B { item { fail } }",
		"no location, no document": "#",
	} {
		for breakName, lineBreak := range map[string]string{"spaces": " ", `\n`: "\n", `\r\n`: "\r\n", `\r`: "\r", "blank lines": "\n\n\r\n \r", "tabs": "\n\t"} {
			t.Run(name+"/"+breakName, func(t *testing.T) {
				text := strings.ReplaceAll(query, " ", lineBreak)
				variables := map[string]any{"n": "é"}
				want, err := json.Marshal(graphql.Do(graphql.Params{Schema: schema, RequestString: text, VariableValues: variables}))
				require.NoError(t, err)
				w := send(h, asJSON(text, `"variables":{"n":"é"}`))
				if w.Code != 200 { // graphql-go always has data, even when nothing ran
					want = bytes.Replace(want, []byte(`"data":null,`), nil, 1)
					assert.Contains(t, []string{"variable", "required variable", "validation", "no location", "no location, no document"}, name)
				}
				assert.JSONEq(t, string(want), w.Body.String())
			})
		}
	}
}

func TestLongMessagesAreCut(t *testing.T) {
	long := strings.Repeat("a", 5000)
	h := New(testConfig(companySchema(t, &fakeDB{}), &fakeDB{}))
	for name, r := range map[string]request{
		"validation":   asJSON("{" + long + "}"),
		"syntax error": asJSON("{" + long + " ?}"),
		"variable":     asJSON("query($n:NonNegativeInt!){companies(first:$n){nodes{databaseId}}}", `"variables":{"n":"`+long+`"}`),
	} {
		t.Run(name, func(t *testing.T) {
			var response struct{ Errors []struct{ Message string } }
			require.NoError(t, json.Unmarshal(send(h, r).Body.Bytes(), &response))
			require.Len(t, response.Errors, 1)
			assert.Len(t, []rune(response.Errors[0].Message), 2000)
		})
	}
}

// The conflict rule repeats work when a field of an interface has a selection below it. Ours never do.
func TestInterfaceFieldsAreLeaves(t *testing.T) {
	checked := 0
	for name, graphqlType := range companySchema(t, &fakeDB{}).TypeMap() {
		if iface, ok := graphqlType.(*graphql.Interface); ok {
			checked++
			for field, definition := range iface.Fields() {
				assert.True(t, graphql.IsLeafType(definition.Type), "%s.%s", name, field)
			}
		}
	}
	assert.Positive(t, checked)
}

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previous)
	})
	return recorder
}

func recordMetrics(t *testing.T) (*observability.GraphQLMetrics, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetMeterProvider(previous)
	})
	metrics, err := observability.InitGraphQLMetrics()
	require.NoError(t, err)
	return metrics, reader
}

// countRequests counts the requests in the metrics by type, and by whether they had errors.
func countRequests(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	got := map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			sum, ok := metric.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, point := range sum.DataPoints {
				switch metric.Name {
				case "graphql.requests.total":
					operationType, _ := point.Attributes.Value("operation_type")
					hasErrors, _ := point.Attributes.Value("has_errors")
					key := operationType.AsString()
					if hasErrors.AsBool() {
						key += " with errors"
					}
					got[key] += point.Value
				case "graphql.requests.active":
					assert.Zero(t, point.Value)
				}
			}
		}
	}
	return got
}

func TestObservability(t *testing.T) {
	spans := recordSpans(t)
	db := &fakeDB{}
	config := testConfig(companySchema(t, db), db)
	var reader *sdkmetric.ManualReader
	config.Metrics, reader = recordMetrics(t)
	config.Limits.MaxSelections = 20
	config.Snapshots = companySnapshot(t, db)
	config.CostLimits.MaxRows = 10_100
	h := New(config)

	named := asJSON("query Q { companies { nodes { databaseId users { nodes { databaseId } } } } }", `"operationName":"Q"`)
	tests := []struct {
		name          string
		request       request
		operationType string
		hasErrors     bool
	}{
		{"query", named, "query", false},
		{"mutation", asJSON("mutation { createCompany(input:{size:1}) { __typename } }"), "mutation", false},
		{"error in the result", asJSON("{ company(id:\"bad\") { databaseId } }"), "query", true},
		{"invalid", asJSON("{ nope }"), "query", true},
		{"unknown operation", asJSON("query A { __typename }", `"operationName":"B"`), "unknown", true},
		{"too many rows", asJSON("{ a: companies { totalCount } companies { nodes { users { totalCount } } } }"), "query", true},
		{"syntax error", asJSON("{"), "unknown", true},
		{"too many selections", asJSON("{" + strings.Repeat("__typename ", 21) + "}"), "unknown", true},
		{"body too large", request{contentType: "application/json", body: strings.Repeat(" ", gqlrequest.DefaultMaxBodyBytes+1)}, "unknown", true},
		{"bad @asOf", asJSON("{ companies @asOf(offsetSeconds:5) { nodes { databaseId } } }"), "query", true},
		{"mutation in the URL", request{url: url.Values{"query": {"mutation { createCompany(input:{size:1}) { __typename } }"}}}, "mutation", true},
	}
	want := map[string]int64{}
	for _, tt := range tests {
		send(h, tt.request)
		key := tt.operationType
		if tt.hasErrors {
			key += " with errors"
		}
		want[key]++
	}
	send(h, request{method: "GET", url: url.Values{"query": {"{__typename}"}}}) // not counted
	send(h, request{method: "GET", accept: "text/html"})                        // no metrics or span

	assert.Equal(t, want, countRequests(t, reader))

	var executions []sdktrace.ReadOnlySpan
	for _, span := range spans.Ended() {
		if span.Name() == "graphql.execute" {
			executions = append(executions, span)
		}
	}
	require.Len(t, executions, len(tests)+1)
	for i, tt := range tests {
		assert.Equal(t, tt.hasErrors, executions[i].Status().Code == codes.Error, "%s: the span must agree with the metrics", tt.name)
	}
	first := attribute.NewSet(executions[0].Attributes()...)
	for key, value := range map[attribute.Key]string{
		"graphql.operation.requested_name": "Q", "graphql.operation.name": "Q", "graphql.operation.type": "query",
		"auth.role": "viewer", "schema.fingerprint": "fp",
	} {
		attr, _ := first.Value(key)
		assert.Equal(t, value, attr.AsString(), key)
	}
	for _, key := range []attribute.Key{
		"graphql.operation.hash", "graphql.document.size_bytes", "graphql.query.field_count", "graphql.query.depth",
		"graphql.query.variable_count", "graphql.execution.cache_hits", "graphql.execution.cache_misses",
	} {
		assert.True(t, first.HasValue(key), key)
	}
}

func TestLogFields(t *testing.T) {
	recordSpans(t)
	var logs bytes.Buffer
	h := New(testConfig(mutationSchema(t, func(p graphql.ResolveParams) (any, error) {
		logging.FromContext(p.Context).Info("resolving")
		return "", nil
	}), &fakeDB{}))
	r := asJSON("mutation Q { run }", `"operationName":"Q"`).build()
	r = r.WithContext(logging.WithLogger(r.Context(), &logging.Logger{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}))
	h.ServeHTTP(httptest.NewRecorder(), r)

	var line map[string]any
	require.NoError(t, json.Unmarshal(logs.Bytes(), &line))
	for key, value := range map[string]string{
		"operation_requested_name": "Q", "operation_name": "Q", "operation_type": "mutation", "role": "viewer", "schema_fingerprint": "fp",
	} {
		assert.Equal(t, value, line[key], key)
	}
	for _, key := range []string{"operation_hash", "trace_id", "span_id"} {
		assert.NotEmpty(t, line[key], key)
	}
}
