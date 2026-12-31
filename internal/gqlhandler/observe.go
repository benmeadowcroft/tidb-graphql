package gqlhandler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/observability"
	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/schemarefresh"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// observation is the metrics and the trace span for one request, from decoding it to writing the response.
type observation struct {
	ctx           context.Context
	metrics       *observability.GraphQLMetrics // nil if the request isn't counted
	span          trace.Span
	start         time.Time
	operationType string
}

func (h *handler) observe(r *http.Request) (context.Context, *observation) {
	o := &observation{start: time.Now(), operationType: "unknown"}
	ctx := r.Context()
	// Only POST requests are counted.
	if h.Metrics != nil && r.Method == http.MethodPost {
		o.metrics = h.Metrics
		ctx = observability.ContextWithGraphQLMetrics(ctx, h.Metrics)
		h.Metrics.IncrementActiveRequests(ctx)
	}
	ctx, o.span = otel.Tracer("tidb-graphql/graphql").Start(ctx, "graphql.execute")
	o.ctx = ctx
	return ctx, o
}

// describe adds what is known about the request to its span and to the logger in the context.
func (o *observation) describe(ctx context.Context, request *gqlrequest.Analysis, selection schemarefresh.Selection) context.Context {
	if request.OperationType != "" {
		o.operationType = request.OperationType
	}
	meta := gqlrequest.ExecMeta{Role: selection.Role, Fingerprint: selection.Fingerprint}
	o.span.SetAttributes(observability.GraphQLSpanAttributes(request, meta)...)

	fields := observability.GraphQLLogFields(ctx, request, meta)
	if spanContext := o.span.SpanContext(); spanContext.IsValid() {
		fields = append(fields, slog.String("span_id", spanContext.SpanID().String()))
	}
	return logging.WithLogger(ctx, logging.FromContext(ctx).WithFields(fields...))
}

func (o *observation) finish(response *responseWriter) {
	if o.metrics != nil {
		o.metrics.RecordRequest(o.ctx, time.Since(o.start), response.hasErrors, o.operationType)
		o.metrics.DecrementActiveRequests(o.ctx)
	}
	if response.hasErrors {
		o.traceFailure(response.errorType, response.refused)
	}
	o.span.End()
}

// traceFailure records that the request failed, and why. It leaves out the error's message, which can have values that the
// client sent.
func (o *observation) traceFailure(errorType string, refused bool) {
	if errorType == otherError && errors.Is(o.ctx.Err(), context.Canceled) {
		errorType = requestCancelled
	}
	o.span.SetStatus(codes.Error, "")
	o.span.SetAttributes(semconv.ErrorTypeKey.String(errorType))
	if refused {
		o.span.SetAttributes(attribute.Bool("graphql.request.refused", true))
	}
}

// describeBatching records how often a batch had already loaded what a field needed.
func describeBatching(ctx context.Context) {
	span := trace.SpanFromContext(ctx)
	state, ok := resolver.GetBatchState(ctx)
	if !ok || !span.IsRecording() {
		return
	}
	hits, misses := state.GetCacheHits(), state.GetCacheMisses()
	span.SetAttributes(
		attribute.Int("graphql.execution.cache_hits", int(hits)),
		attribute.Int("graphql.execution.cache_misses", int(misses)),
	)
	if total := hits + misses; total > 0 {
		span.SetAttributes(attribute.Float64("graphql.execution.cache_hit_ratio", float64(hits)/float64(total)))
	}
}
