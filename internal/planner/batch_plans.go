package planner

import (
	"fmt"
	"strings"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/sqlutil"

	sq "github.com/Masterminds/squirrel"
)

// PlanManyToOneBatch builds the SQL for a batched many-to-one lookup (FK -> parent table).
func PlanManyToOneBatch(relatedTable introspection.Table, columns []introspection.Column, remoteColumns []string, input BatchInput) (SQLQuery, error) {
	if len(input.Tuples) == 0 {
		return SQLQuery{}, nil
	}
	join, err := input.join(relatedTable, relatedTable, remoteColumns)
	if err != nil {
		return SQLQuery{}, err
	}
	if len(columns) == 0 {
		columns = relatedTable.Columns
	}
	projection := columnNamesQualified(relatedTable.Name, columns)
	return SQLQuery{SQL: "SELECT " + strings.Join(projection, ", ") + ", " + join.alias + "." + join.position + " FROM " + relatedTable.SQLFrom() + join.sql, Args: join.args}, nil
}

// PlanManyToManyBatch builds a batched SQL query for many-to-many relationships with per-parent limits.
func PlanManyToManyBatch(
	junctionTable introspection.Table,
	targetTable introspection.Table,
	junctionLocalFKColumns []string,
	junctionRemoteFKColumns []string,
	targetPKColumns []string,
	columns []introspection.Column,
	input BatchInput,
	limit, offset int,
	orderBy *OrderBy,
	where *WhereClause,
) (SQLQuery, error) {
	if len(junctionLocalFKColumns) == 0 || len(junctionRemoteFKColumns) == 0 || len(targetPKColumns) == 0 {
		return SQLQuery{}, fmt.Errorf("many-to-many batch requires key column mappings")
	}
	if len(junctionRemoteFKColumns) != len(targetPKColumns) {
		return SQLQuery{}, fmt.Errorf("many-to-many batch remote key mapping width mismatch")
	}

	quotedTarget := targetTable.SQLFrom()
	quotedJunction := junctionTable.SQLFrom()
	joinPredicates := make([]string, len(junctionRemoteFKColumns))
	for i := range junctionRemoteFKColumns {
		joinPredicates[i] = fmt.Sprintf(
			"%s.%s = %s.%s",
			quotedJunction, sqlutil.QuoteIdentifier(junctionRemoteFKColumns[i]),
			quotedTarget, sqlutil.QuoteIdentifier(targetPKColumns[i]),
		)
	}
	fromClause := fmt.Sprintf("%s INNER JOIN %s ON %s", quotedTarget, quotedJunction, strings.Join(joinPredicates, " AND "))
	return buildBatchWindowQuery(targetTable, junctionTable, fromClause, columns, junctionLocalFKColumns, input, limit, offset, orderBy, where)
}

// PlanEdgeListBatch builds a batched SQL query for edge list relationships with per-parent limits.
func PlanEdgeListBatch(
	junctionTable introspection.Table,
	junctionLocalFKColumns []string,
	columns []introspection.Column,
	input BatchInput,
	limit, offset int,
	orderBy *OrderBy,
	where *WhereClause,
) (SQLQuery, error) {
	if len(junctionLocalFKColumns) == 0 {
		return SQLQuery{}, fmt.Errorf("edge-list batch requires at least one local FK column")
	}

	return buildBatchWindowQuery(junctionTable, junctionTable, junctionTable.SQLFrom(), columns, junctionLocalFKColumns, input, limit, offset, orderBy, where)
}

// PlanOneToManyBatch builds a batched SQL query with per-parent limits.
func PlanOneToManyBatch(
	relatedTable introspection.Table,
	columns []introspection.Column,
	remoteColumn string,
	input BatchInput,
	limit, offset int,
	orderBy *OrderBy,
	where *WhereClause,
) (SQLQuery, error) {
	return buildBatchWindowQuery(relatedTable, relatedTable, relatedTable.SQLFrom(), columns, []string{remoteColumn}, input, limit, offset, orderBy, where)
}

// Rank by the input position, never by the spelling of the stored key.
func buildBatchWindowQuery(target, lookup introspection.Table, from string, columns []introspection.Column, remote []string, input BatchInput, limit, offset int, orderBy *OrderBy, where *WhereClause) (SQLQuery, error) {
	if len(input.Tuples) == 0 {
		return SQLQuery{}, nil
	}
	if err := validateLimitOffset(limit, offset); err != nil {
		return SQLQuery{}, err
	}
	join, err := input.join(target, lookup, remote)
	if err != nil {
		return SQLQuery{}, err
	}
	if len(columns) == 0 {
		columns = target.Columns
	}
	if orderBy == nil || len(orderBy.Columns) == 0 {
		orderBy = &OrderBy{}
		for _, pk := range introspection.PrimaryKeyColumns(target) {
			orderBy.Columns = append(orderBy.Columns, pk.Name)
		}
		if len(orderBy.Columns) == 0 {
			return SQLQuery{}, ErrNoPrimaryKey
		}
	}
	order := strings.Join(orderByClausesQualified(target.Name, orderBy), ", ")
	inner := strings.Join(columnNamesQualified(target.Name, columns), ", ")
	outer := strings.Join(columnNames(target, columns), ", ")
	filter := ""
	args := join.args
	if where != nil && where.Condition != nil {
		condition, values, err := where.Condition.ToSql()
		if err != nil {
			return SQLQuery{}, err
		}
		filter = " WHERE " + condition
		args = append(args, values...)
	}
	position := join.alias + "." + join.position
	query := fmt.Sprintf("SELECT %s, %s FROM (SELECT %s, %s, ROW_NUMBER() OVER (PARTITION BY %s ORDER BY %s) AS %s FROM %s%s%s) AS __batch WHERE %s > ? AND %s <= ? ORDER BY %s, %s",
		outer, join.position, inner, position, position, order, join.rank, from, join.sql, filter, join.rank, join.rank, join.position, join.rank)
	return SQLQuery{SQL: query, Args: append(args, offset, offset+limit)}, nil
}

// quotedColumnNames returns the backtick-quoted column identifiers with no table prefix.
func quotedColumnNames(columns []string) []string {
	quoted := make([]string, len(columns))
	for i, col := range columns {
		quoted[i] = sqlutil.QuoteIdentifier(col)
	}
	return quoted
}

// qualifiedColumnNames returns column identifiers prefixed with a pre-quoted table alias.
func qualifiedColumnNames(quotedAlias string, columns []string) []string {
	qualified := make([]string, len(columns))
	for i, col := range columns {
		qualified[i] = fmt.Sprintf("%s.%s", quotedAlias, sqlutil.QuoteIdentifier(col))
	}
	return qualified
}

func buildTupleInCondition(quotedColumns []string, tuples []ParentTuple) (string, []interface{}, error) {
	if len(tuples) == 0 {
		return "", nil, nil
	}
	width := len(quotedColumns)
	if width == 0 {
		return "", nil, fmt.Errorf("tuple IN requires at least one column")
	}

	if width == 1 {
		placeholders := sq.Placeholders(len(tuples))
		args := make([]interface{}, 0, len(tuples))
		for _, tuple := range tuples {
			if len(tuple.Values) != 1 {
				return "", nil, fmt.Errorf("tuple width mismatch: expected 1 value")
			}
			args = append(args, tuple.Values[0])
		}
		return fmt.Sprintf("%s IN (%s)", quotedColumns[0], placeholders), args, nil
	}

	args := make([]interface{}, 0, len(tuples)*width)
	rowPlaceholders := make([]string, 0, len(tuples))
	valuePlaceholders := "(" + strings.TrimSuffix(strings.Repeat("?,", width), ",") + ")"
	for _, tuple := range tuples {
		if len(tuple.Values) != width {
			return "", nil, fmt.Errorf("tuple width mismatch: expected %d values", width)
		}
		rowPlaceholders = append(rowPlaceholders, valuePlaceholders)
		args = append(args, tuple.Values...)
	}

	return fmt.Sprintf("(%s) IN (%s)", strings.Join(quotedColumns, ", "), strings.Join(rowPlaceholders, ", ")), args, nil
}

func columnNames(table introspection.Table, columns []introspection.Column) []string {
	cols := columns
	if len(cols) == 0 {
		cols = table.Columns
	}
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = sqlutil.QuoteIdentifier(col.Name)
	}
	return names
}

func orderByClauses(orderBy *OrderBy) []string {
	if orderBy == nil {
		return nil
	}
	clauses := make([]string, len(orderBy.Columns))
	for i, col := range orderBy.Columns {
		direction := "ASC"
		if i < len(orderBy.Directions) && strings.EqualFold(orderBy.Directions[i], "DESC") {
			direction = "DESC"
		}
		clauses[i] = fmt.Sprintf("%s %s", sqlutil.QuoteIdentifier(col), direction)
	}
	return clauses
}

func validateLimitOffset(limit, offset int) error {
	if limit < 0 {
		return fmt.Errorf("limit must be non-negative")
	}
	if offset < 0 {
		return fmt.Errorf("offset must be non-negative")
	}
	return nil
}
