package planner

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"tidb-graphql/internal/cursor"
	"tidb-graphql/internal/introspection"

	"github.com/graphql-go/graphql/language/ast"
)

func vectorConnectionTestField() *ast.Field {
	return &ast.Field{
		Name: &ast.Name{Value: "searchDocsByEmbeddingVector"},
		SelectionSet: &ast.SelectionSet{Selections: []ast.Selection{
			&ast.Field{
				Name: &ast.Name{Value: "edges"},
				SelectionSet: &ast.SelectionSet{Selections: []ast.Selection{
					&ast.Field{Name: &ast.Name{Value: "distance"}},
					&ast.Field{
						Name: &ast.Name{Value: "node"},
						SelectionSet: &ast.SelectionSet{Selections: []ast.Selection{
							&ast.Field{Name: &ast.Name{Value: "databaseId"}},
						}},
					},
				}},
			},
		}},
	}
}

func vectorConnectionTestTable() introspection.Table {
	return introspection.Table{
		Name: "docs",
		Columns: []introspection.Column{
			{Name: "id", DataType: "bigint", IsPrimaryKey: true},
			{Name: "embedding", DataType: "vector", ColumnType: "vector(3)", VectorDimension: 3},
			{Name: "title", DataType: "varchar"},
		},
	}
}

func vectorConnectionAutoEmbeddingTestTable() introspection.Table {
	return introspection.Table{
		Name: "docs",
		Columns: []introspection.Column{
			{Name: "id", DataType: "bigint", IsPrimaryKey: true},
			{
				Name:                 "embedding",
				DataType:             "vector",
				ColumnType:           "vector(3)",
				VectorDimension:      3,
				GenerationExpression: `EMBED_TEXT("tidbcloud_free/amazon/titan-embed-text-v2", title, '{"dimensions":3}')`,
			},
			{Name: "title", DataType: "varchar"},
		},
	}
}

func TestPlanVectorSearchConnection_Basic(t *testing.T) {
	table := vectorConnectionTestTable()
	field := vectorConnectionTestField()
	vectorCol := table.Columns[1]

	plan, err := PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		field,
		map[string]interface{}{
			"vector": []interface{}{0.1, 0.2, 0.3},
			"first":  2,
		},
		100,
		20,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(plan.Root.SQL, "VEC_COSINE_DISTANCE") {
		t.Fatalf("expected cosine distance SQL, got: %s", plan.Root.SQL)
	}
	if !strings.Contains(plan.Root.SQL, "ORDER BY `__vector_distance` ASC, `id` ASC") {
		t.Fatalf("expected deterministic order by distance + pk, got: %s", plan.Root.SQL)
	}
	if !strings.Contains(plan.Root.SQL, "LIMIT 3") {
		t.Fatalf("expected first+1 limit (3), got: %s", plan.Root.SQL)
	}
	if got := plan.First; got != 2 {
		t.Fatalf("plan.First = %d, want 2", got)
	}
	if got := len(plan.Root.Args); got == 0 {
		t.Fatalf("expected query args, got none")
	}
	if got, ok := plan.Root.Args[0].(string); !ok || got != "[0.1,0.2,0.3]" {
		t.Fatalf("expected first arg to be normalized vector literal, got %#v", plan.Root.Args[0])
	}
}

func TestPlanVectorSearchConnection_AfterCursorSeek(t *testing.T) {
	table := vectorConnectionTestTable()
	vectorCol := table.Columns[1]
	pkCols := introspection.PrimaryKeyColumns(table)
	orderByKey := vectorOrderByKey(table, vectorCol, VectorDistanceMetricCosine, vectorSearchInputModeVector, pkCols)
	after := cursor.EncodeCursor(introspection.GraphQLTypeName(table), orderByKey, []string{"ASC", "ASC"}, 0.5, 10)

	plan, err := PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"vector": []interface{}{0.1, 0.2, 0.3},
			"first":  2,
			"after":  after,
		},
		100,
		20,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !strings.Contains(plan.Root.SQL, "`__vector_distance` > ?") {
		t.Fatalf("expected seek predicate for distance, got: %s", plan.Root.SQL)
	}
	if !strings.Contains(plan.Root.SQL, "`id` > ?") {
		t.Fatalf("expected seek predicate for PK tie-break, got: %s", plan.Root.SQL)
	}
}

func TestPlanVectorSearchConnection_Validation(t *testing.T) {
	table := vectorConnectionTestTable()
	vectorCol := table.Columns[1]

	_, err := PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"vector": []interface{}{0.1, 0.2, 0.3},
			"last":   1,
		},
		100,
		20,
	)
	if err == nil || !strings.Contains(err.Error(), "last is not supported") {
		t.Fatalf("expected last unsupported error, got %v", err)
	}

	_, err = PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"vector": []interface{}{0.1, 0.2, 0.3},
			"metric": "INNER_PRODUCT",
		},
		100,
		20,
	)
	if err == nil || !strings.Contains(err.Error(), "metric must be COSINE or L2") {
		t.Fatalf("expected metric validation error, got %v", err)
	}

	_, err = PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"vector": []interface{}{0.1, 0.2},
		},
		100,
		20,
	)
	if err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("expected vector dimension mismatch error, got %v", err)
	}

	autoTable := vectorConnectionAutoEmbeddingTestTable()
	autoVectorCol := autoTable.Columns[1]

	_, err = PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{autoTable}},
		autoTable,
		autoVectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{},
		100,
		20,
	)
	if err == nil || !strings.Contains(err.Error(), "exactly one of vector or queryText") {
		t.Fatalf("expected missing vector/queryText validation error, got %v", err)
	}

	_, err = PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{autoTable}},
		autoTable,
		autoVectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"vector":    []interface{}{0.1, 0.2, 0.3},
			"queryText": "hello world",
		},
		100,
		20,
	)
	if err == nil || !strings.Contains(err.Error(), "exactly one of vector or queryText") {
		t.Fatalf("expected vector/queryText mutual exclusivity validation error, got %v", err)
	}

	_, err = PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{autoTable}},
		autoTable,
		autoVectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"queryText": "   ",
		},
		100,
		20,
	)
	if err == nil || !strings.Contains(err.Error(), "queryText must be non-empty") {
		t.Fatalf("expected queryText non-empty validation error, got %v", err)
	}

	_, err = PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"queryText": "hello world",
		},
		100,
		20,
	)
	if err == nil || !strings.Contains(err.Error(), "queryText is not supported") {
		t.Fatalf("expected queryText unsupported validation error, got %v", err)
	}
}

func TestPlanVectorSearchConnection_FirstCap(t *testing.T) {
	table := vectorConnectionTestTable()
	vectorCol := table.Columns[1]

	plan, err := PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"vector": []interface{}{0.1, 0.2, 0.3},
			"first":  500,
		},
		75,
		20,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if plan.First != 75 {
		t.Fatalf("expected first to be capped at 75, got %d", plan.First)
	}
	if !strings.Contains(plan.Root.SQL, "LIMIT 76") {
		t.Fatalf("expected limit 76, got %s", plan.Root.SQL)
	}
}

func TestPlanVectorSearchConnection_TextModeSQL(t *testing.T) {
	table := vectorConnectionAutoEmbeddingTestTable()
	field := vectorConnectionTestField()
	vectorCol := table.Columns[1]

	plan, err := PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		field,
		map[string]interface{}{
			"queryText": "great battery life",
			"metric":    "COSINE",
			"first":     2,
		},
		100,
		20,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(plan.Root.SQL, "VEC_EMBED_COSINE_DISTANCE") {
		t.Fatalf("expected embed cosine distance SQL, got: %s", plan.Root.SQL)
	}
	if got, ok := plan.Root.Args[0].(string); !ok || got != "great battery life" {
		t.Fatalf("expected first arg to be queryText, got %#v", plan.Root.Args[0])
	}

	plan, err = PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		field,
		map[string]interface{}{
			"queryText": "great battery life",
			"metric":    "L2",
			"first":     2,
		},
		100,
		20,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(plan.Root.SQL, "VEC_EMBED_L2_DISTANCE") {
		t.Fatalf("expected embed L2 distance SQL, got: %s", plan.Root.SQL)
	}
}

func TestPlanVectorSearchConnection_AfterCursorRejectsModeMismatch(t *testing.T) {
	table := vectorConnectionAutoEmbeddingTestTable()
	vectorCol := table.Columns[1]
	pkCols := introspection.PrimaryKeyColumns(table)
	vectorOrderKey := vectorOrderByKey(table, vectorCol, VectorDistanceMetricCosine, vectorSearchInputModeVector, pkCols)
	after := cursor.EncodeCursor(introspection.GraphQLTypeName(table), vectorOrderKey, []string{"ASC", "ASC"}, 0.5, 10)

	_, err := PlanVectorSearchConnection(
		&introspection.Schema{Tables: []introspection.Table{table}},
		table,
		vectorCol,
		vectorConnectionTestField(),
		map[string]interface{}{
			"queryText": "desk setup",
			"metric":    "COSINE",
			"first":     2,
			"after":     after,
		},
		100,
		20,
	)
	if err == nil || !strings.Contains(err.Error(), "invalid after cursor") {
		t.Fatalf("expected after cursor mismatch error, got %v", err)
	}
}

func TestPlanVectorSearchConnection_LeavesOutRowsWithoutDistance(t *testing.T) {
	const norm = "VEC_L2_NORM(`embedding`) > 0"
	table := vectorConnectionAutoEmbeddingTestTable()
	table.Indexes = []introspection.Index{{Name: "title", Columns: []string{"title"}}}
	vectorCol, pkCols := table.Columns[1], introspection.PrimaryKeyColumns(table)
	vector := []interface{}{0.1, 0.2, 0.3}
	zeros := []interface{}{0, 0, 1e-46} // 1e-46 is zero as a 32-bit float

	for _, tc := range []struct {
		metric     VectorDistanceMetric
		mode       vectorSearchInputMode
		input      interface{}
		function   string
		arg        string
		conditions []string
	}{
		{VectorDistanceMetricCosine, vectorSearchInputModeVector, vector, "VEC_COSINE_DISTANCE", "[0.1,0.2,0.3]", []string{norm}},
		{VectorDistanceMetricCosine, vectorSearchInputModeVector, zeros, "VEC_COSINE_DISTANCE", "[0,0,1e-46]", []string{norm, "FALSE"}},
		{VectorDistanceMetricCosine, vectorSearchInputModeText, "zeros", "VEC_EMBED_COSINE_DISTANCE", "zeros", []string{norm}},
		{VectorDistanceMetricL2, vectorSearchInputModeVector, vector, "VEC_L2_DISTANCE", "[0.1,0.2,0.3]", nil},
		{VectorDistanceMetricL2, vectorSearchInputModeVector, zeros, "VEC_L2_DISTANCE", "[0,0,1e-46]", nil},
		{VectorDistanceMetricL2, vectorSearchInputModeText, "zeros", "VEC_EMBED_L2_DISTANCE", "zeros", nil},
	} {
		for _, where := range []bool{false, true} {
			for _, after := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s(%s) where=%t after=%t", tc.function, tc.arg, where, after), func(t *testing.T) {
					args := map[string]interface{}{"metric": string(tc.metric), string(tc.mode): tc.input, "first": 2}
					wantArgs := []interface{}{tc.arg}
					var conditions []string
					if where {
						args["where"] = map[string]interface{}{"OR": []interface{}{
							map[string]interface{}{"title": map[string]interface{}{"eq": "a"}}, map[string]interface{}{"title": map[string]interface{}{"eq": "b"}},
						}}
						wantArgs = append(wantArgs, "a", "b")
						conditions = append(conditions, "(`title` = ? OR `title` = ?)")
					}
					conditions = append(conditions, tc.conditions...)

					want := "SELECT `vector_ranked`.`id`, `vector_ranked`.`__vector_distance` AS `__vector_distance` FROM (SELECT `id`, " +
						tc.function + "(`embedding`, ?) AS `__vector_distance` FROM `docs`"
					if len(conditions) > 0 {
						want += " WHERE " + strings.Join(conditions, " AND ")
					}
					want += ") AS vector_ranked WHERE `__vector_distance` < 1e308"
					if after {
						key := vectorOrderByKey(table, vectorCol, tc.metric, tc.mode, pkCols)
						args["after"] = cursor.EncodeCursor(introspection.GraphQLTypeName(table), key, []string{"ASC", "ASC"}, 0.5, 10)
						wantArgs = append(wantArgs, 0.5, 0.5, int64(10))
						want += " AND ((`__vector_distance` > ?) OR (`__vector_distance` = ? AND `id` > ?))"
					}
					want += " ORDER BY `__vector_distance` ASC, `id` ASC LIMIT 3"

					plan, err := PlanVectorSearchConnection(
						&introspection.Schema{Tables: []introspection.Table{table}}, table, vectorCol, vectorConnectionTestField(), args, 100, 20)
					if err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					if plan.Root.SQL != want {
						t.Errorf("SQL =\n%s\nwant\n%s", plan.Root.SQL, want)
					}
					if !reflect.DeepEqual(plan.Root.Args, wantArgs) {
						t.Errorf("args = %#v, want %#v", plan.Root.Args, wantArgs)
					}
				})
			}
		}
	}
}

func TestIsZeroVector(t *testing.T) {
	for _, tc := range []struct {
		vector []float64
		want   bool
	}{
		{[]float64{0, 0}, true},
		{[]float64{math.Copysign(0, -1), 1e-46}, true},
		{[]float64{0, 1e-45}, false}, // the smallest 32-bit float is about 1.4e-45
		{[]float64{0, -1}, false},
		{nil, false},
	} {
		if got := isZeroVector(tc.vector); got != tc.want {
			t.Errorf("isZeroVector(%v) = %v, want %v", tc.vector, got, tc.want)
		}
	}
}
