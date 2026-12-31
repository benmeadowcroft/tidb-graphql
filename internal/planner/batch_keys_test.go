package planner

import (
	"strings"
	"testing"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/tablekey"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatchKeyCasts(t *testing.T) {
	for _, tc := range []struct{ typ, decl, want string }{
		{"int", "INT(11)", "SIGNED"}, {"tinyint", "tinyint(1)", "SIGNED"}, {"bigint", "bigint(20) unsigned", "UNSIGNED"},
		{"mediumint", "mediumint(8) zerofill", "UNSIGNED"}, {"smallint", "smallint signed", "SIGNED"},
		{"decimal", "decimal(65,30) unsigned", "DECIMAL(65,30)"}, {"decimal", "decimal(65,0)", "DECIMAL(65,0)"},
		{"bit", "bit(8)", "UNSIGNED"}, {"varchar", "varchar(255)", ""},
	} {
		got, err := keyCast(introspection.Column{DataType: tc.typ, ColumnType: tc.decl})
		require.NoError(t, err, tc.decl)
		assert.Equal(t, tc.want, got, tc.decl)
	}
}

func TestBatchInvalidInput(t *testing.T) {
	table := introspection.Table{Name: "pets", Columns: []introspection.Column{{Name: "id"}}}
	for _, decl := range []string{"", "int(0)", "int(256)", "int signed zerofill", "int unsigned extra", "bigint unsigned", "int) AS leaked", "decimal(0,0)", "decimal(66,0)", "decimal(2,3)", "decimal(65,31)", "decimal(4,1) /*"} {
		input := intBatch(7)
		col := &input.Source.Columns[0]
		if strings.HasPrefix(decl, "decimal") {
			col.DataType = "decimal"
		}
		col.ColumnType = decl
		q, err := PlanManyToOneBatch(table, nil, []string{"id"}, input)
		require.EqualError(t, err, "invalid relationship key metadata", decl)
		assert.Empty(t, q)
	}
	for _, decl := range []string{"bigint unsigned", "decimal(30,3)"} {
		col := introspection.Column{DataType: "varchar", ColumnType: decl}
		_, err := keyCast(col)
		require.ErrorIs(t, err, errKeyType)
	}
	input := intBatch(1)
	input.Tuples[0].Values = []any{1, 2}
	_, err := PlanManyToOneBatch(table, nil, []string{"id"}, input)
	require.ErrorContains(t, err, "width")
	input.LocalColumns = []string{"absent"}
	_, err = PlanManyToOneBatch(table, nil, []string{"id"}, input)
	require.ErrorIs(t, err, errKeyType)
}

func TestPositionJoinCompositeAndCollisions(t *testing.T) {
	table := introspection.Table{Name: "__keys", Key: tablekey.TableKey{Database: "my`db", Table: "__keys"},
		Columns: []introspection.Column{{Name: "__POS", IsPrimaryKey: true}, {Name: "__rn"}, {Name: "__key0_"}, {Name: "ow`ner"}}}
	source := introspection.Table{Columns: []introspection.Column{{Name: "number", DataType: "decimal", ColumnType: "decimal(30,3)"}, {Name: "text", DataType: "varchar"}}}
	input := BatchInput{Source: source, LocalColumns: []string{"text", "number"}, Tuples: []ParentTuple{
		{Values: []any{"a'?", "999999999999999999999.101"}},
		{Values: []any{"A'?", "999999999999999999999.102"}},
	}}
	join, err := input.join(table, table, []string{"ow`ner", "__rn"})
	require.NoError(t, err)
	assert.Contains(t, join.sql, "`my``db`.`__keys`.`ow``ner` AS __key0_1, CAST(NULL AS DECIMAL(30,3))")
	assert.Contains(t, join.sql, "UNION ALL SELECT 0, ?, CAST(? AS DECIMAL(30,3)) UNION ALL SELECT 1, ?, CAST(? AS DECIMAL(30,3))")
	assert.NotContains(t, join.sql, "a'?")
	assert.Equal(t, []any{"a'?", "999999999999999999999.101", "A'?", "999999999999999999999.102"}, join.args)
	assert.Equal(t, "__keys1", join.alias)
	assert.Equal(t, "__rn1", join.rank)
	assert.Equal(t, "__pos1", join.position)
}

func TestBatchQualifiedFilters(t *testing.T) {
	table := introspection.Table{Name: "posts", Key: tablekey.TableKey{Database: "blog", Table: "posts"}, Columns: []introspection.Column{
		{Name: "id", IsPrimaryKey: true}, {Name: "owner_id"}, {Name: "region"}, {Name: "title", DataType: "varchar"},
	}}
	where, err := BuildWhereClauseQualified(table, table.Name, map[string]any{"title": map[string]any{"eq": "first"}})
	require.NoError(t, err)
	const filter = "`posts`.`title` = ?"

	t.Run("one to many", func(t *testing.T) {
		query, err := PlanOneToManyBatch(table, nil, "owner_id", intBatch(17, 21), 5, 0, nil, where)
		require.NoError(t, err)
		assert.Contains(t, query.SQL, "INNER JOIN (SELECT -1 AS __pos")
		assert.Contains(t, query.SQL, "FROM `blog`.`posts`")
		assert.Contains(t, query.SQL, filter)
		assert.Equal(t, []any{17, 21, "first", 0, 5}, query.Args)

		count, err := BuildOneToManyCountSQL(table, "owner_id", 17, where)
		require.NoError(t, err)
		assert.Contains(t, count.SQL, "FROM `blog`.`posts`")
		assert.Contains(t, count.SQL, filter)
		assert.Equal(t, []any{17, "first"}, count.Args)
	})

	t.Run("composite edge list", func(t *testing.T) {
		input := BatchInput{
			Source: introspection.Table{Columns: []introspection.Column{
				{Name: "code", DataType: "varchar"}, {Name: "region", DataType: "int", ColumnType: "int"},
			}},
			LocalColumns: []string{"code", "region"},
			Tuples:       []ParentTuple{{Values: []any{"ann", 7}}, {Values: []any{"ANN", 9}}},
		}
		keys := []string{"owner_id", "region"}
		query, err := PlanEdgeListBatch(table, keys, nil, input, 5, 2, nil, where)
		require.NoError(t, err)
		assert.Contains(t, query.SQL, "UNION ALL SELECT 0, ?, CAST(? AS SIGNED) UNION ALL SELECT 1, ?, CAST(? AS SIGNED)")
		assert.Contains(t, query.SQL, "FROM `blog`.`posts`")
		assert.Contains(t, query.SQL, filter)
		assert.Equal(t, []any{"ann", 7, "ANN", 9, "first", 2, 7}, query.Args)

		base, err := BuildEdgeListAggregateBaseSQL(table, keys, input.Tuples[1].Values, where)
		require.NoError(t, err)
		assert.Contains(t, base.SQL, "FROM `blog`.`posts`")
		assert.Contains(t, base.SQL, filter)
		assert.Equal(t, []any{"ANN", 9, "first"}, base.Args)
	})
}

func TestManyToManyTotalsSelectOnlyTarget(t *testing.T) {
	target := introspection.Table{Name: "tags", Key: tablekey.TableKey{Database: "blog", Table: "tags"}}
	junction := introspection.Table{Name: "post_tags", Key: tablekey.TableKey{Database: "blog", Table: "post_tags"}}
	local, remote := []string{"post_id"}, []string{"tag_id"}
	base, err := BuildManyToManyAggregateBaseSQL(target, junction, local, remote, remote, []any{41}, nil)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(base.SQL, "SELECT `blog`.`tags`.* FROM `blog`.`tags` JOIN `blog`.`post_tags` ON "), base.SQL)
	assert.Contains(t, base.SQL, "`blog`.`post_tags`.`tag_id` = `blog`.`tags`.`tag_id`")
	assert.Equal(t, []any{41}, base.Args)
	count, err := BuildManyToManyCountSQL(target, junction, local, remote, remote, []any{41}, nil)
	require.NoError(t, err)
	assert.Contains(t, count.SQL, "SELECT COUNT(*) FROM ("+base.SQL+")")
	assert.Equal(t, base.Args, count.Args)
}
