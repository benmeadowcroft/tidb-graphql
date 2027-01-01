package planner

import (
	"testing"

	"tidb-graphql/internal/introspection"

	sq "github.com/Masterminds/squirrel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPlanBatchTotals(t *testing.T) {
	id := introspection.Column{Name: "id", DataType: "int", ColumnType: "int", IsPrimaryKey: true}
	posts := introspection.Table{Name: "posts", Columns: []introspection.Column{id, {Name: "user_id", DataType: "int", ColumnType: "int"}, {Name: "score"}}}

	t.Run("only a count", func(t *testing.T) {
		query, err := PlanBatchTotals(posts, []string{"user_id"}, intBatch(7, 8), AggregateSelection{}, nil)
		require.NoError(t, err)
		assertSQLMatches(t, query.SQL, "SELECT __pos, COUNT(*) AS __count FROM (SELECT __keys.__pos FROM `posts` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `posts` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `posts`.`user_id` = __keys.__key0_) AS __agg GROUP BY __pos")
		assert.Equal(t, []any{7, 8}, query.Args)
	})

	t.Run("each column once, and a filter", func(t *testing.T) {
		where := &WhereClause{Condition: sq.Eq{"`posts`.`score`": 3}}
		query, err := PlanBatchTotals(posts, []string{"user_id"}, intBatch(7, 8), AggregateSelection{SumColumns: []string{"score"}, MaxColumns: []string{"score", "id"}}, where)
		require.NoError(t, err)
		assertSQLMatches(t, query.SQL, "SELECT __pos, COUNT(*) AS __count, SUM(`score`) AS `__sum_score`, MAX(`score`) AS `__max_score`, MAX(`id`) AS `__max_id` FROM (SELECT `posts`.`score`, `posts`.`id`, __keys.__pos FROM `posts` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `posts` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `posts`.`user_id` = __keys.__key0_ WHERE `posts`.`score` = ?) AS __agg GROUP BY __pos")
		assert.Equal(t, []any{7, 8, 3}, query.Args)
	})

	t.Run("many to many", func(t *testing.T) {
		tags := introspection.Table{Name: "tags", Columns: []introspection.Column{id}}
		links := introspection.Table{Name: "post_tags", Columns: []introspection.Column{{Name: "post_id", DataType: "int", ColumnType: "int"}, {Name: "tag_id", DataType: "int", ColumnType: "int"}}}
		query, err := PlanManyToManyBatchTotals(links, tags, []string{"post_id"}, []string{"tag_id"}, []string{"id"}, intBatch(7, 8), AggregateSelection{}, nil)
		require.NoError(t, err)
		assertSQLMatches(t, query.SQL, "SELECT __pos, COUNT(*) AS __count FROM (SELECT __keys.__pos FROM `tags` INNER JOIN `post_tags` ON `post_tags`.`tag_id` = `tags`.`id` INNER JOIN (SELECT -1 AS __pos, CAST(NULL AS SIGNED) AS __key0_ FROM `post_tags` WHERE FALSE UNION ALL SELECT 0, CAST(? AS SIGNED) UNION ALL SELECT 1, CAST(? AS SIGNED)) AS __keys ON `post_tags`.`post_id` = __keys.__key0_) AS __agg GROUP BY __pos")
	})
}

// A statement for one parent must not need more parameters than a query for it alone, or the filter that fits in one
// wouldn't fit in the other.
func TestOneParentNeedsNoMoreParameters(t *testing.T) {
	posts := introspection.Table{Name: "posts", Columns: []introspection.Column{
		{Name: "id", DataType: "int", ColumnType: "int", IsPrimaryKey: true}, {Name: "user_id", DataType: "int", ColumnType: "int"},
	}}
	where := &WhereClause{Condition: sq.Eq{"`posts`.`id`": []int{1, 2, 3}}}
	page, err := PlanOneToManyConnectionBatch(posts, "user_id", posts.Columns, intBatch(7), 10, nil, where)
	require.NoError(t, err)
	totals, err := PlanBatchTotals(posts, []string{"user_id"}, intBatch(7), AggregateSelection{}, where)
	require.NoError(t, err)
	alone, err := BuildOneToManyCountSQL(posts, "user_id", 7, where)
	require.NoError(t, err)
	assert.Len(t, page.Args, len(alone.Args))
	assert.Len(t, totals.Args, len(alone.Args))
}
