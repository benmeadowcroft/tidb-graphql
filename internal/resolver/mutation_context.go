package resolver

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"

	"tidb-graphql/internal/dbexec"

	"github.com/graphql-go/graphql"
)

type mutationContextKey struct{}

// MutationContext holds the transaction that a request's mutations share, and records how each of them went. It doesn't
// decide how the transaction ends. The caller does, with one call to Commit or Rollback.
type MutationContext struct {
	tx dbexec.TxExecutor

	mu        sync.Mutex
	failures  map[string]map[string]interface{} // the typed error of each failed mutation, by its path
	limits    []dbexec.LimitError
	hasResult bool

	undone string // if set, mutations only report that they were undone, with this message
}

func NewMutationContext(tx dbexec.TxExecutor) *MutationContext {
	return &MutationContext{tx: tx}
}

func (mc *MutationContext) Tx() dbexec.TxExecutor {
	return mc.tx
}

// RecordResult records that a mutation returned something other than a failure. A row that wasn't found is not a failure.
func (mc *MutationContext) RecordResult() {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.hasResult = true
}

func (mc *MutationContext) recordFailure(path *graphql.ResponsePath, payload map[string]interface{}, cause error) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if limit, ok := dbexec.AsLimitError(cause); ok {
		mc.limits = append(mc.limits, limit)
	}
	if mc.failures == nil {
		mc.failures = make(map[string]map[string]interface{})
	}
	mc.failures[mutationKey(path)] = payload
}

// LimitErrors returns the limits of the database that made a mutation fail. Its typed error doesn't say which it was.
func (mc *MutationContext) LimitErrors() []dbexec.LimitError {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	return slices.Clone(mc.limits)
}

// Outcome reports whether any mutation failed, and whether any returned a result. Neither is true if none ran. If the
// request was cancelled, a mutation could still be running, so this could change.
func (mc *MutationContext) Outcome() (failed, hasResult bool) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	return len(mc.failures) > 0, mc.hasResult
}

// Commit saves the transaction. See dbexec.SplitCleanupError and dbexec.NothingSaved for what an error means.
func (mc *MutationContext) Commit() error {
	return mc.tx.Commit()
}

func (mc *MutationContext) Rollback() error {
	return mc.tx.Rollback()
}

// Undone is a context for running the operation again after its transaction wasn't saved. Each mutation returns its own
// error if it failed, and otherwise an InternalError with this message. It has no transaction, so none can do any work.
func (mc *MutationContext) Undone(message string) *MutationContext {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	return &MutationContext{failures: maps.Clone(mc.failures), undone: message}
}

// IsUndone reports whether this context came from Undone.
func (mc *MutationContext) IsUndone() bool {
	return mc != nil && mc.undone != ""
}

func (mc *MutationContext) undoneResult(path *graphql.ResponsePath) map[string]interface{} {
	if payload, ok := mc.failures[mutationKey(path)]; ok {
		return payload
	}
	return mutationErrorPayload("InternalError", mc.undone, nil)
}

// mutationKey identifies a mutation in a request. A namespace adds a level to the path.
func mutationKey(path *graphql.ResponsePath) string {
	return fmt.Sprint(path.AsArray())
}

func WithMutationContext(ctx context.Context, mc *MutationContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, mutationContextKey{}, mc)
}

func MutationContextFromContext(ctx context.Context) *MutationContext {
	if ctx == nil {
		return nil
	}
	mc, _ := ctx.Value(mutationContextKey{}).(*MutationContext)
	return mc
}
