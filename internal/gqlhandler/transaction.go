package gqlhandler

import (
	"context"
	"log/slog"
	"net/http"

	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/resolver"
)

// runInTransaction runs a mutation and writes its response inside one transaction. The transaction is always finished
// before this returns. It is rolled back if a resolver reported a failure, if the request was cancelled, or on a panic.
func (h *handler) runInTransaction(ctx context.Context, w *responseWriter, run func(context.Context)) {
	if h.Executor == nil {
		run(ctx)
		return
	}
	logger := logging.FromContext(ctx)

	tx, err := h.Executor.BeginTx(ctx)
	if err != nil {
		logger.Error("failed to start mutation transaction", slog.String("error", err.Error()))
		w.hasErrors = true
		http.Error(w, "failed to start transaction", http.StatusInternalServerError)
		return
	}

	mutation := resolver.NewMutationContext(tx)
	defer func() {
		panicked := recover()
		if panicked != nil || ctx.Err() != nil {
			mutation.MarkError()
		}
		if err := mutation.Finalize(); err != nil {
			logger.Error("failed to finalize mutation transaction", slog.String("error", err.Error()))
		}
		if panicked != nil {
			panic(panicked)
		}
	}()
	run(resolver.WithMutationContext(ctx, mutation))
}
