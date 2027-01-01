// Package gqlhandler serves GraphQL requests over HTTP. It reads, checks and runs each request once, in a fixed order,
// against one schema snapshot. See docs/explanation/middleware-architecture.md.
package gqlhandler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/gqlvalidate"
	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/observability"
	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/schemarefresh"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/ast"
)

// SnapshotSource chooses the schema for a request.
type SnapshotSource interface {
	SelectSnapshot(ctx context.Context) (schemarefresh.Selection, error)
}

// Config sets up the handler.
type Config struct {
	Snapshots SnapshotSource
	// Executor starts the transactions that mutations run in. Without one, mutations fail.
	Executor dbexec.QueryExecutor
	// Metrics may be nil.
	Metrics *observability.GraphQLMetrics

	MaxBodyBytes int64
	// Limits are on the size of a request, and CostLimits on what it asks for.
	Limits     gqlrequest.Limits
	CostLimits gqlcost.Limits
	// Timeout is how long a request can run once its body has been read, or 0 for no limit.
	Timeout time.Duration
	// MaxStatements is how many SQL statements a request can run, or 0 for no limit.
	MaxStatements int
	// ResponseTimeout is how long sending the answer can take after that, or 0 for no limit. If Timeout is 0, the server's
	// own deadline applies instead.
	ResponseTimeout time.Duration

	// GraphiQL shows GraphiQL in a browser, instead of Playground.
	GraphiQL bool
}

type handler struct {
	Config
	noDeadline sync.Once // for a warning
}

// New returns the handler for the GraphQL endpoint. Authentication must already have run.
func New(config Config) http.Handler {
	return &handler{Config: config}
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	selection, err := h.Snapshots.SelectSnapshot(r.Context())
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, schemarefresh.ErrRoleSchemaNotAvailable) {
			status = http.StatusForbidden
		}
		http.Error(w, err.Error(), status)
		return
	}

	w.Header().Add("Vary", "Accept")
	accepted := parseAccept(r.Header.Values("Accept"))
	response := &responseWriter{ResponseWriter: w}
	response.resultType, response.refusalType = accepted.responseTypes()
	if accepted.wantsPage(r) {
		h.servePage(response, r)
		return
	}

	ctx, observed := h.observe(r)
	finished := false
	defer func() {
		if !finished { // a panic
			response.hasErrors, response.errorType = true, internalError
		}
		observed.finish(response)
	}()

	env, refused := gqlrequest.Decode(w, r, h.MaxBodyBytes)
	ctx, cancel := withTimeout(ctx, h.Timeout)
	defer cancel()
	ctx, stopCounting := dbexec.WithStatementLimit(ctx, h.MaxStatements)
	defer stopCounting()
	if h.Timeout > 0 {
		if err := response.liftDeadline(h.ResponseTimeout); err != nil {
			h.noDeadline.Do(func() {
				logging.FromContext(ctx).Warn("can't change the write deadline, so slow requests can lose their answer", slog.String("error", err.Error()))
			})
		}
		defer response.startDeadline() // in case nothing was sent
	}
	analysis := &gqlrequest.Analysis{Rejected: refused}
	if refused == nil {
		analysis = gqlrequest.AnalyzeEnvelope(env, h.Limits)
	}
	ctx = observed.describe(ctx, analysis, selection)
	h.respond(ctx, response, selection.Snapshot, analysis)
	finished = true
}

// respond checks and runs a decoded request, stopping at the first step that finds a problem.
func (h *handler) respond(ctx context.Context, w *responseWriter, snapshot *schemarefresh.Snapshot, request *gqlrequest.Analysis) {
	if request.Rejected != nil {
		w.refuse(request.Rejected)
		return
	}
	if request.ParseError != nil {
		w.send(w.invalid(http.StatusBadRequest, syntaxError, gqlerrors.FormatErrors(request.ParseError)))
		return
	}

	locator := gqlvalidate.NewLocator(request.Envelope.Query)
	if errs := gqlvalidate.Validate(snapshot.Schema, request.Document); len(errs) > 0 {
		locator.Fix(errs)
		w.send(w.invalid(http.StatusUnprocessableEntity, validationFailed, errs))
		return
	}
	if err := snapshot.Costs.Check(request, h.CostLimits); err != nil {
		w.refuse(err)
		return
	}

	run := func(ctx context.Context) *graphql.Result {
		result := execute(ctx, snapshot.Schema, request)
		locator.Fix(result.Errors)
		explainLimits(ctx, result)
		return result
	}
	if request.OperationType != ast.OperationTypeMutation {
		if limitReached(ctx) != nil {
			w.send(w.cancelled(ctx))
			return
		}
		w.send(w.result(ctx, run(ctx)))
		return
	}
	if err := request.Envelope.RefuseMutation(); err != nil {
		w.refuse(err)
		return
	}
	h.mutate(ctx, w, run)
}

// execute runs the operation. If there isn't one to run, the result says why.
func execute(ctx context.Context, schema *graphql.Schema, request *gqlrequest.Analysis) *graphql.Result {
	ctx = resolver.NewBatchingContext(gqlrequest.WithAnalysis(ctx, request))
	if !resolver.MutationContextFromContext(ctx).IsUndone() {
		defer describeBatching(ctx)
	}
	return graphql.Execute(graphql.ExecuteParams{
		Schema:        *schema,
		AST:           request.Document,
		OperationName: request.Envelope.OperationName,
		Args:          request.Envelope.Variables,
		Context:       ctx,
	})
}
