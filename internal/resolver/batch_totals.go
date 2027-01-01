package resolver

import (
	"context"
	"errors"
	"strconv"
	"sync"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/planner"
)

// totalsPlan plans the totals of every parent in a chunk.
type totalsPlan func(planner.AggregateSelection) (planner.SQLQuery, error)

// batchTotals reads the totals of every parent in a chunk. Each selection is read once for all of them, when the first
// parent asks for it.
type batchTotals struct {
	ctx      context.Context
	executor queryContextExecutor
	table    introspection.Table
	chunk    []planner.ParentTuple
	plan     totalsPlan

	mu      sync.Mutex
	results map[string]totalsResult // by selection
}

type totalsResult struct {
	byParent map[string]map[string]interface{}
	err      error
}

func newBatchTotals(ctx context.Context, executor queryContextExecutor, table introspection.Table, chunk []planner.ParentTuple, plan totalsPlan) *batchTotals {
	return &batchTotals{ctx: ctx, executor: executor, table: table, chunk: chunk, plan: plan, results: make(map[string]totalsResult)}
}

func (bt *batchTotals) get(selection planner.AggregateSelection, parentID string) (map[string]interface{}, error) {
	columns := planner.BuildAggregateColumns(selection)
	key := aggregateColumnsKey(columns)

	bt.mu.Lock()
	defer bt.mu.Unlock()
	result, ok := bt.results[key]
	if !ok {
		result.byParent, result.err = bt.read(selection, columns)
		bt.results[key] = result
	}
	if result.err != nil {
		return nil, result.err
	}
	if values, ok := result.byParent[parentID]; ok {
		return values, nil
	}
	return emptyAggregate(columns, bt.table), nil // its rows have gone since the page was read
}

func (bt *batchTotals) read(selection planner.AggregateSelection, columns []planner.AggregateColumn) (map[string]map[string]interface{}, error) {
	query, err := bt.plan(selection)
	if err != nil {
		return nil, err
	}
	rows, err := bt.executor.QueryContext(bt.ctx, query.SQL, query.Args...)
	if err != nil {
		return nil, normalizeQueryError(err)
	}
	defer func() { _ = rows.Close() }()
	byPosition, err := scanAggregateRows(rows, columns, bt.table)
	if err != nil {
		return nil, err
	}
	byParent := make(map[string]map[string]interface{}, len(byPosition))
	for position, values := range byPosition {
		i, err := strconv.Atoi(position)
		if err != nil || i < 0 || i >= len(bt.chunk) {
			return nil, errors.New("invalid batch position")
		}
		if count, ok := aggregateCountAsInt(values["count"]); ok {
			values["count"] = count
		}
		byParent[tupleKeyFromValues(bt.chunk[i].Values)] = values
	}
	return byParent, nil
}
