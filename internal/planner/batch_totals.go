package planner

import (
	"fmt"
	"slices"
	"strings"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/sqlutil"
)

// PlanBatchTotals aggregates the rows of each parent in a one-to-many or edge-list relationship. The first column is the
// parent's position in the input. Parents without rows aren't in the result.
func PlanBatchTotals(target introspection.Table, remoteColumns []string, input BatchInput, selection AggregateSelection, where *WhereClause) (SQLQuery, error) {
	return buildBatchTotals(target, target, target.SQLFrom(), remoteColumns, input, selection, where)
}

// PlanManyToManyBatchTotals is PlanBatchTotals for a many-to-many relationship.
func PlanManyToManyBatchTotals(
	junction, target introspection.Table,
	junctionLocalColumns, junctionRemoteColumns, targetColumns []string,
	input BatchInput,
	selection AggregateSelection,
	where *WhereClause,
) (SQLQuery, error) {
	return buildBatchTotals(target, junction, junctionJoin(junction, target, junctionRemoteColumns, targetColumns), junctionLocalColumns, input, selection, where)
}

func buildBatchTotals(target, lookup introspection.Table, from string, remote []string, input BatchInput, selection AggregateSelection, where *WhereClause) (SQLQuery, error) {
	join, err := input.join(target, lookup, remote)
	if err != nil {
		return SQLQuery{}, err
	}
	aggregates := BuildAggregateColumns(selection)
	var names []string
	for _, aggregate := range aggregates {
		if aggregate.ColumnName != "" && !slices.Contains(names, aggregate.ColumnName) {
			names = append(names, aggregate.ColumnName)
		}
	}
	columns := append(qualifiedColumnNames(target.SQLFrom(), names), join.alias+"."+join.position)
	filter, args := "", join.args
	if where != nil && where.Condition != nil {
		condition, values, err := where.Condition.ToSql()
		if err != nil {
			return SQLQuery{}, err
		}
		filter = " WHERE " + condition
		args = append(args, values...)
	}
	return SQLQuery{
		SQL: fmt.Sprintf("SELECT %s, %s FROM (SELECT %s FROM %s%s%s) AS __agg GROUP BY %s",
			join.position, strings.Join(SQLClauses(aggregates), ", "), strings.Join(columns, ", "), from, join.sql, filter, join.position),
		Args: args,
	}, nil
}

// junctionJoin is the FROM clause for the rows of target that junction links to.
func junctionJoin(junction, target introspection.Table, junctionColumns, targetColumns []string) string {
	on := make([]string, len(junctionColumns))
	for i := range junctionColumns {
		on[i] = fmt.Sprintf("%s.%s = %s.%s",
			junction.SQLFrom(), sqlutil.QuoteIdentifier(junctionColumns[i]), target.SQLFrom(), sqlutil.QuoteIdentifier(targetColumns[i]))
	}
	return fmt.Sprintf("%s INNER JOIN %s ON %s", target.SQLFrom(), junction.SQLFrom(), strings.Join(on, " AND "))
}

// BatchPage returns the size and direction of a page without a cursor.
func BatchPage(args map[string]any, defaultLimit int) (int, PaginationMode, error) {
	window, err := parseConnectionWindowWithDefault(args, defaultLimit)
	return window.limit, window.mode, err
}

// ReadOrder is the order in which to read a page. The last page is read backwards.
func ReadOrder(orderBy *OrderBy, mode PaginationMode) *OrderBy {
	if mode == PaginationModeBackward {
		return reverseOrderBy(orderBy)
	}
	return orderBy
}
