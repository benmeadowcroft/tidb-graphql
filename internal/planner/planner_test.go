package planner

import (
	"fmt"
	"strings"
	"testing"

	sq "github.com/Masterminds/squirrel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/sqlutil"
)

func TestPlanTableByPK(t *testing.T) {
	table := introspection.Table{
		Name: "users",
		Columns: []introspection.Column{
			{Name: "id"},
			{Name: "username"},
		},
	}

	planned, err := PlanTableByPK(table, nil, &introspection.Column{Name: "id"}, 42)
	require.NoError(t, err)
	assertSQLMatches(t, planned.SQL, "SELECT `id`, `username` FROM `users` WHERE `id` = ?")
	assertArgsEqual(t, planned.Args, []interface{}{42})
}

func TestPlanTableByPKColumns(t *testing.T) {
	t.Run("two column composite key", func(t *testing.T) {
		table := introspection.Table{
			Name: "order_items",
			Columns: []introspection.Column{
				{Name: "order_id", IsPrimaryKey: true},
				{Name: "product_id", IsPrimaryKey: true},
				{Name: "quantity"},
			},
		}

		pkCols := []introspection.Column{
			{Name: "order_id"},
			{Name: "product_id"},
		}
		values := map[string]interface{}{
			"order_id":   100,
			"product_id": 5,
		}

		planned, err := PlanTableByPKColumns(table, nil, pkCols, values)
		require.NoError(t, err)
		// Note: squirrel may order WHERE clauses differently, so we check for both columns
		assert.Contains(t, planned.SQL, "FROM `order_items`")
		assert.Contains(t, planned.SQL, "`order_id` = ?")
		assert.Contains(t, planned.SQL, "`product_id` = ?")
		assert.Len(t, planned.Args, 2)
	})

	t.Run("three column composite key", func(t *testing.T) {
		table := introspection.Table{
			Name: "inventory_locations",
			Columns: []introspection.Column{
				{Name: "warehouse_id", IsPrimaryKey: true},
				{Name: "aisle", IsPrimaryKey: true},
				{Name: "shelf", IsPrimaryKey: true},
				{Name: "product_id"},
			},
		}

		pkCols := []introspection.Column{
			{Name: "warehouse_id"},
			{Name: "aisle"},
			{Name: "shelf"},
		}
		values := map[string]interface{}{
			"warehouse_id": 1,
			"aisle":        "A",
			"shelf":        3,
		}

		planned, err := PlanTableByPKColumns(table, nil, pkCols, values)
		require.NoError(t, err)
		assert.Contains(t, planned.SQL, "FROM `inventory_locations`")
		assert.Contains(t, planned.SQL, "`warehouse_id` = ?")
		assert.Contains(t, planned.SQL, "`aisle` = ?")
		assert.Contains(t, planned.SQL, "`shelf` = ?")
		assert.Len(t, planned.Args, 3)
	})

	t.Run("missing pk column value returns error", func(t *testing.T) {
		table := introspection.Table{
			Name: "order_items",
			Columns: []introspection.Column{
				{Name: "order_id", IsPrimaryKey: true},
				{Name: "product_id", IsPrimaryKey: true},
			},
		}

		pkCols := []introspection.Column{
			{Name: "order_id"},
			{Name: "product_id"},
		}
		values := map[string]interface{}{
			"order_id": 100,
			// Missing product_id
		}

		_, err := PlanTableByPKColumns(table, nil, pkCols, values)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing value for primary key column product_id")
	})
}

func TestPlanManyToOne(t *testing.T) {
	table := introspection.Table{
		Name: "accounts",
		Columns: []introspection.Column{
			{Name: "id"},
			{Name: "email"},
		},
	}

	planned, err := PlanManyToOne(table, nil, []string{"id"}, []interface{}{7})
	require.NoError(t, err)
	assertSQLMatches(t, planned.SQL, "SELECT `id`, `email` FROM `accounts` WHERE `id` = ?")
	assertArgsEqual(t, planned.Args, []interface{}{7})
}

func intBatch(keys ...int) BatchInput {
	input := BatchInput{Source: introspection.Table{Columns: []introspection.Column{{Name: "id", DataType: "int", ColumnType: "int"}}}, LocalColumns: []string{"id"}}
	for _, k := range keys {
		input.Tuples = append(input.Tuples, ParentTuple{Values: []any{k}})
	}
	return input
}

func TestPlanManyToOneBatch(t *testing.T) {
	table := introspection.Table{
		Name: "accounts",
		Columns: []introspection.Column{
			{Name: "id"},
			{Name: "email"},
		},
	}

	planned, err := PlanManyToOneBatch(table, nil, []string{"id"}, intBatch(7, 9))
	require.NoError(t, err)
	assertSQLMatches(t, planned.SQL, "SELECT `accounts`.`id`, `accounts`.`email`, __keys.__pos FROM `accounts` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `accounts` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `accounts`.`id` = __keys.__key0_")
	assertArgsEqual(t, planned.Args, []interface{}{7, 9})
}

func TestPlanManyToOneComposite(t *testing.T) {
	table := introspection.Table{
		Name: "accounts",
		Columns: []introspection.Column{
			{Name: "tenant_id"},
			{Name: "id"},
			{Name: "email"},
		},
	}

	planned, err := PlanManyToOne(table, nil, []string{"tenant_id", "id"}, []interface{}{9, 42})
	require.NoError(t, err)
	assert.Contains(t, planned.SQL, "FROM `accounts`")
	assert.Contains(t, planned.SQL, "`tenant_id` = ?")
	assert.Contains(t, planned.SQL, "`id` = ?")
	assert.ElementsMatch(t, []string{"9", "42"}, normalizeArgs(planned.Args))
}

func TestPlanManyToOneBatchComposite(t *testing.T) {
	table := introspection.Table{
		Name: "accounts",
		Columns: []introspection.Column{
			{Name: "tenant_id"},
			{Name: "id"},
			{Name: "email"},
		},
	}

	input := BatchInput{
		Source: introspection.Table{Columns: []introspection.Column{
			{Name: "tenant_id", DataType: "int", ColumnType: "int"},
			{Name: "id", DataType: "int", ColumnType: "int"},
		}},
		LocalColumns: []string{"tenant_id", "id"},
		Tuples:       []ParentTuple{{Values: []any{1, 10}}, {Values: []any{1, 11}}},
	}
	planned, err := PlanManyToOneBatch(table, nil, input.LocalColumns, input)
	require.NoError(t, err)
	assert.Contains(t, planned.SQL, "UNION ALL SELECT 0, CAST(? AS SIGNED), CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED), CAST(? AS SIGNED)")
	assert.Contains(t, planned.SQL, "`accounts`.`tenant_id` = __keys.__key0_")
	assert.Contains(t, planned.SQL, "`accounts`.`id` = __keys.__key1_")
	assertArgsEqual(t, planned.Args, []interface{}{1, 10, 1, 11})
}

func TestPlanOneToManyBatch(t *testing.T) {
	table := introspection.Table{
		Name: "posts",
		Columns: []introspection.Column{
			{Name: "id", IsPrimaryKey: true},
			{Name: "user_id"},
			{Name: "title"},
		},
	}

	planned, err := PlanOneToManyBatch(table, nil, "user_id", intBatch(1, 2), 10, 0, nil, nil)
	require.NoError(t, err)
	assertSQLMatches(t, planned.SQL,
		"SELECT `id`, `user_id`, `title`, __pos FROM (SELECT `posts`.`id`, `posts`.`user_id`, `posts`.`title`, __keys.__pos, ROW_NUMBER() OVER (PARTITION BY __keys.__pos ORDER BY `posts`.`id` ASC) AS __rn FROM `posts` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `posts` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `posts`.`user_id` = __keys.__key0_) AS __batch WHERE __rn > ? AND __rn <= ? ORDER BY __pos, __rn",
	)
	assertArgsEqual(t, planned.Args, []interface{}{1, 2, 0, 10})
}

func TestPlanOneToManyBatch_OrdersByBatchAliasWhenFKNotSelected(t *testing.T) {
	table := introspection.Table{
		Name: "posts",
		Columns: []introspection.Column{
			{Name: "id", IsPrimaryKey: true},
			{Name: "user_id"},
			{Name: "title"},
		},
	}

	selection := []introspection.Column{
		{Name: "id"},
		{Name: "title"},
	}

	planned, err := PlanOneToManyBatch(table, selection, "user_id", intBatch(1, 2), 5, 0, nil, nil)
	require.NoError(t, err)
	assertSQLMatches(t, planned.SQL,
		"SELECT `id`, `title`, __pos FROM (SELECT `posts`.`id`, `posts`.`title`, __keys.__pos, ROW_NUMBER() OVER (PARTITION BY __keys.__pos ORDER BY `posts`.`id` ASC) AS __rn FROM `posts` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `posts` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `posts`.`user_id` = __keys.__key0_) AS __batch WHERE __rn > ? AND __rn <= ? ORDER BY __pos, __rn",
	)
	assertArgsEqual(t, planned.Args, []interface{}{1, 2, 0, 5})
}

func TestPlanOneToManyBatch_WithWhere(t *testing.T) {
	table := introspection.Table{
		Name: "posts",
		Columns: []introspection.Column{
			{Name: "id", IsPrimaryKey: true},
			{Name: "user_id"},
			{Name: "title"},
		},
	}

	where := &WhereClause{
		Condition: sq.Eq{sqlutil.QuoteIdentifier("title"): "first"},
	}

	planned, err := PlanOneToManyBatch(table, nil, "user_id", intBatch(1, 2), 5, 0, nil, where)
	require.NoError(t, err)
	assertSQLMatches(t, planned.SQL,
		"SELECT `id`, `user_id`, `title`, __pos FROM (SELECT `posts`.`id`, `posts`.`user_id`, `posts`.`title`, __keys.__pos, ROW_NUMBER() OVER (PARTITION BY __keys.__pos ORDER BY `posts`.`id` ASC) AS __rn FROM `posts` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `posts` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `posts`.`user_id` = __keys.__key0_ WHERE `title` = ?) AS __batch WHERE __rn > ? AND __rn <= ? ORDER BY __pos, __rn",
	)
	assertArgsEqual(t, planned.Args, []interface{}{1, 2, "first", 0, 5})
}

func TestPlanManyToManyBatch(t *testing.T) {
	table := introspection.Table{
		Name: "tags",
		Columns: []introspection.Column{
			{Name: "id", IsPrimaryKey: true},
		},
	}

	planned, err := PlanManyToManyBatch(
		introspection.Table{Name: "user_tags"},
		table,
		[]string{"user_id"},
		[]string{"tag_id"},
		[]string{"id"},
		[]introspection.Column{{Name: "id"}},
		intBatch(1, 2),
		10,
		0,
		nil,
		nil,
	)
	require.NoError(t, err)
	assertSQLMatches(t, planned.SQL,
		"SELECT `id`, __pos FROM (SELECT `tags`.`id`, __keys.__pos, ROW_NUMBER() OVER (PARTITION BY __keys.__pos ORDER BY `tags`.`id` ASC) AS __rn FROM `tags` INNER JOIN `user_tags` ON `user_tags`.`tag_id` = `tags`.`id` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `user_tags` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `user_tags`.`user_id` = __keys.__key0_) AS __batch WHERE __rn > ? AND __rn <= ? ORDER BY __pos, __rn",
	)
	assertArgsEqual(t, planned.Args, []interface{}{1, 2, 0, 10})
}

func TestPlanEdgeListBatch_CompositePKOrder(t *testing.T) {
	table := introspection.Table{
		Name: "user_tags",
		Columns: []introspection.Column{
			{Name: "user_id", IsPrimaryKey: true},
			{Name: "tag_id", IsPrimaryKey: true},
		},
	}

	planned, err := PlanEdgeListBatch(table, []string{"user_id"}, nil, intBatch(1, 2), 10, 0, nil, nil)
	require.NoError(t, err)
	assertSQLMatches(t, planned.SQL,
		"SELECT `user_id`, `tag_id`, __pos FROM (SELECT `user_tags`.`user_id`, `user_tags`.`tag_id`, __keys.__pos, ROW_NUMBER() OVER (PARTITION BY __keys.__pos ORDER BY `user_tags`.`user_id` ASC, `user_tags`.`tag_id` ASC) AS __rn FROM `user_tags` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `user_tags` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `user_tags`.`user_id` = __keys.__key0_) AS __batch WHERE __rn > ? AND __rn <= ? ORDER BY __pos, __rn",
	)
	assertArgsEqual(t, planned.Args, []interface{}{1, 2, 0, 10})
}

func assertSQLMatches(t *testing.T, got string, candidates ...string) {
	t.Helper()

	gotNorm := normalizeSQL(got)
	for _, candidate := range candidates {
		if gotNorm == normalizeSQL(candidate) {
			return
		}
	}

	assert.Fail(t, "SQL did not match any expected form", "got: %q candidates: %v", gotNorm, candidates)
}

// Compare args by string form to avoid int vs int64 differences.
func assertArgsEqual(t *testing.T, got []interface{}, expected []interface{}) {
	t.Helper()

	if len(got) != len(expected) {
		assert.Equal(t, len(expected), len(got))
		return
	}

	gotNorm := normalizeArgs(got)
	expectedNorm := normalizeArgs(expected)
	assert.Equal(t, expectedNorm, gotNorm)
}

// Normalize args to strings so numeric types compare consistently.
func normalizeArgs(args []interface{}) []string {
	normalized := make([]string, len(args))
	for i, arg := range args {
		normalized[i] = fmt.Sprintf("%v", arg)
	}
	return normalized
}

// Normalize SQL for stable comparisons across whitespace differences.
func normalizeSQL(sql string) string {
	return strings.Join(strings.Fields(sql), " ")
}
