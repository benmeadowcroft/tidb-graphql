package gqlhandler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/resolver"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/location"
)

const (
	undoneByAnother = "nothing was saved, because another mutation in the request failed"
	undoneByCommit  = "nothing was saved, because the changes could not be committed"
)

// runFunc runs the request's operation.
type runFunc func(context.Context) *graphql.Result

// mutate runs a mutation in one transaction, finishes the transaction, and only then answers. So the answer always
// agrees with the database:
//
//   - If it has errors, or a typed error for a mutation that failed, nothing was saved.
//   - Otherwise everything in it was saved.
//   - The exception is COMMIT_OUTCOME_UNKNOWN, when the server can't find out.
func (h *handler) mutate(ctx context.Context, w *responseWriter, run runFunc) {
	if h.Executor == nil {
		w.send(w.result(ctx, run(ctx)))
		return
	}
	logger := logging.FromContext(ctx)

	if limitReached(ctx) != nil {
		w.send(w.cancelled(ctx))
		return
	}
	tx, err := h.Executor.BeginTx(ctx)
	if err != nil && limitReached(ctx) != nil {
		w.send(w.cancelled(ctx))
		return
	}
	if err != nil {
		logger.Error("failed to start mutation transaction", slog.String("error", err.Error()))
		w.fail("failed to start transaction")
		return
	}

	mutation := resolver.NewMutationContext(dbexec.CountTx(ctx, tx))
	finished := false
	rollback := func() {
		finished = true
		logRollback(ctx, logger, mutation.Rollback())
	}
	defer func() {
		if !finished { // a panic
			rollback()
		}
	}()

	result := run(resolver.WithMutationContext(ctx, mutation))
	if undone := w.whyUndo(ctx, mutation, result, run); undone != nil {
		rollback()
		w.send(undone())
		return
	}

	// Encode first, because after the commit it is too late to undo anything.
	response := w.ran(result)
	body, err := response.encode()
	if err != nil {
		rollback()
		w.fail("failed to encode the response")
		return
	}
	if ctx.Err() != nil {
		rollback()
		w.send(w.cancelled(ctx))
		return
	}

	finished = true
	err, resetErr := dbexec.SplitCleanupError(mutation.Commit())
	if resetErr != nil {
		logger.Error("failed to reset the session after a mutation", slog.String("error", resetErr.Error()))
	}
	if err == nil {
		w.sendEncoded(response, body)
		return
	}

	nothingSaved := dbexec.NothingSaved(err)
	logger.Error("failed to commit mutation transaction", slog.String("error", err.Error()), slog.Bool("outcome_known", nothingSaved))
	switch {
	case !nothingSaved:
		w.send(w.unknownOutcome())
	case ctx.Err() != nil:
		w.send(w.cancelled(ctx))
	default:
		response := w.undone(ctx, mutation, run, undoneByCommit)
		response.hasErrors, response.errorType = true, commitFailed
		w.send(response)
	}
}

// whyUndo returns nil if at least one mutation ran and everything worked. If not, the transaction must be rolled back,
// and then the function it returns builds the answer.
func (w *responseWriter) whyUndo(ctx context.Context, mutation *resolver.MutationContext, result *graphql.Result, run runFunc) func() answer {
	// graphql-go stops waiting for resolvers when a request is cancelled, so one could still be running. In every other
	// case they have finished, and the outcome can't change.
	if ctx.Err() != nil {
		return func() answer { return w.cancelled(ctx) }
	}
	if neverRan(result) {
		return func() answer { return w.invalid(http.StatusUnprocessableEntity, operationInvalid, result.Errors) }
	}
	if result.HasErrors() {
		return func() answer { return w.withoutData(result.Errors) }
	}
	failed, hasResult := mutation.Outcome()
	if failed && hasResult {
		return func() answer { return w.undone(ctx, mutation, run, undoneByAnother) }
	}
	if !hasResult {
		// Either every mutation failed, and says so, or there were none to run.
		return func() answer { return w.ran(result) }
	}
	return nil
}

// undone is the answer to a mutation that worked but wasn't saved. Only graphql-go can build it, because the client
// chose which fields it wants from each type. So the operation runs again, but each mutation just returns an error.
func (w *responseWriter) undone(ctx context.Context, mutation *resolver.MutationContext, run runFunc, message string) answer {
	ctx = resolver.WithMutationContext(context.WithoutCancel(ctx), mutation.Undone(message))
	result := run(ctx)
	if result.HasErrors() {
		return w.withoutData(result.Errors)
	}
	return w.ran(result)
}

// withoutData is the answer to an operation that ran, but of which nothing was saved.
func (w *responseWriter) withoutData(errs []gqlerrors.FormattedError) answer {
	return w.ran(&graphql.Result{Errors: errs})
}

func (w *responseWriter) unknownOutcome() answer {
	return w.withoutData([]gqlerrors.FormattedError{{
		Message:    "the connection failed while saving, so the changes may or may not have been saved",
		Locations:  []location.SourceLocation{},
		Extensions: map[string]any{"code": "COMMIT_OUTCOME_UNKNOWN"},
	}})
}

// logRollback logs a rollback that failed. It doesn't change the answer, because nothing was committed.
func logRollback(ctx context.Context, logger *logging.Logger, err error) {
	err, resetErr := dbexec.SplitCleanupError(err)
	if resetErr != nil {
		logger.Error("failed to reset the session after a mutation", slog.String("error", resetErr.Error()))
	}
	// The driver closes the connection if a request is cancelled during a statement. TiDB then rolls back by itself.
	if err != nil && (ctx.Err() == nil || !errors.Is(err, ctx.Err())) {
		logger.Error("failed to roll back mutation transaction", slog.String("error", err.Error()))
	}
}
