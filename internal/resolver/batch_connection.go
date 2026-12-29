package resolver

import (
	"context"
	"errors"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/observability"
	"tidb-graphql/internal/planner"

	"github.com/graphql-go/graphql"
	"go.opentelemetry.io/otel/attribute"
)

// batchConnectionPlan carries the per-relationship metadata that is constant
// across all chunks and parents in a batch connection execution.
type batchConnectionPlan struct {
	table         introspection.Table
	selection     []introspection.Column
	orderBy       *planner.OrderBy
	orderByKey    string
	cursorCols    []introspection.Column
	first         int
	parentAliases []string
	relation      string
}

// errBatchSkip is a sentinel error returned by runBatchConnectionChunks when
// ErrNoPrimaryKey is encountered; the caller should return (nil, false, nil).
var errBatchSkip = errors.New("batch skip")

// connectionFromBatch returns one parent's connection from the batch called key, which fetch runs the first time it is
// needed. A batch has one result for the whole request. If it fails, every parent gets its error. ok is false if the
// batch was skipped and the caller should query for this parent alone.
func (r *Resolver) connectionFromBatch(
	p graphql.ResolveParams,
	state *batchState,
	key string,
	relation string,
	parentID string,
	fetch func() (map[string]map[string]interface{}, error),
) (result map[string]interface{}, ok bool, err error) {
	metrics := graphQLMetricsFromContext(p.Context)

	connections := state.getConnectionRows(key)
	err = state.getBatchError(key)
	if connections != nil || err != nil {
		state.IncrementCacheHit()
		if metrics != nil {
			metrics.RecordBatchCacheHit(p.Context, relation)
		}
	} else {
		state.IncrementCacheMiss()
		if metrics != nil {
			metrics.RecordBatchCacheMiss(p.Context, relation)
		}
		connections, err = fetch()
		switch {
		case errors.Is(err, errBatchSkip):
			return nil, false, nil
		case err != nil:
			state.setBatchError(key, err)
		default:
			if connections == nil {
				connections = map[string]map[string]interface{}{}
			}
			seedBatchGroup(state, key, connections)
			state.setConnectionRows(key, connections)
		}
	}
	if err != nil {
		return nil, true, err
	}
	if result, ok := connections[parentID]; ok {
		return result, true, nil
	}
	return r.buildConnectionResult(p.Context, nil, nil, false, false), true, nil
}

// runBatchConnectionChunks executes the shared chunk→scan→group→build loop
// used by tryBatchOneToManyConnection, tryBatchManyToManyConnection, and
// tryBatchEdgeListConnection.
//
// chunkFn plans a single chunk into a SQLQuery.
// groupFn groups scanned rows by their parent-alias key string.
// perParentFn builds the Count and AggregateBase SQLQuery for one parent;
//
//	its argument is whatever value the caller stored in parentValueByKey.
//
// Returns errBatchSkip if ErrNoPrimaryKey is encountered (caller returns
// (nil, false, nil)); returns a non-nil map otherwise.
func runBatchConnectionChunks(
	ctx context.Context,
	r *Resolver,
	bp batchConnectionPlan,
	chunkCount int,
	metrics *observability.GraphQLMetrics,
	chunkFn func() (planner.SQLQuery, error),
	groupFn func(results []map[string]interface{}) map[string][]map[string]interface{},
	perParentFn func(parentID string) (planner.SQLQuery, planner.SQLQuery, error),
) (groupedConnections map[string]map[string]interface{}, err error) {
	outcome := ""
	ctx, span := startResolverSpan(ctx, "graphql.batch.connection",
		attribute.String("db.table", bp.table.Name),
		attribute.String("relation_type", bp.relation),
		attribute.Int("graphql.batch.parent_count", chunkCount),
	)
	defer func() {
		finishResolverSpan(span, err, outcome)
		span.End()
	}()

	groupedConnections = make(map[string]map[string]interface{})

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if metrics != nil {
		metrics.RecordBatchParentCount(ctx, int64(chunkCount), bp.relation)
	}
	planned, err := chunkFn()
	if err != nil {
		if errors.Is(err, planner.ErrNoPrimaryKey) {
			if metrics != nil {
				metrics.RecordBatchSkipped(ctx, bp.relation, "no_primary_key")
			}
			span.SetAttributes(attribute.String("graphql.batch.skip_reason", "no_primary_key"))
			outcome = "skipped"
			return nil, errBatchSkip
		}
		return nil, err
	}
	if planned.SQL == "" {
		return groupedConnections, nil
	}

	rows, err := r.queryExecutorForContext(ctx).QueryContext(ctx, planned.SQL, planned.Args...)
	if err != nil {
		return nil, normalizeQueryError(err)
	}
	results, err := scanRowsWithExtras(rows, bp.selection, bp.parentAliases)
	rows.Close()
	if err != nil {
		return nil, err
	}
	annotateRowsWithSnapshot(ctx, results)
	span.SetAttributes(attribute.Int("graphql.batch.result_rows", len(results)))
	if metrics != nil {
		metrics.RecordBatchResultRows(ctx, int64(len(results)), bp.relation)
	}

	grouped := groupFn(results)
	for parentID, parentRows := range grouped {
		hasNext := len(parentRows) > bp.first
		if hasNext {
			parentRows = parentRows[:bp.first]
		}

		countQuery, aggregateBase, err := perParentFn(parentID)
		if err != nil {
			return nil, err
		}

		plan := &planner.ConnectionPlan{
			Count:         countQuery,
			AggregateBase: aggregateBase,
			Table:         bp.table,
			Columns:       bp.selection,
			OrderBy:       bp.orderBy,
			OrderByKey:    bp.orderByKey,
			CursorColumns: bp.cursorCols,
			First:         bp.first,
			Mode:          planner.PaginationModeForward,
		}
		groupedConnections[parentID] = r.buildConnectionResult(ctx, parentRows, plan, hasNext, false)
	}

	return groupedConnections, nil
}
