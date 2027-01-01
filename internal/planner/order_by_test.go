package planner

import (
	"strings"
	"testing"

	"tidb-graphql/internal/introspection"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testOrderByTable() introspection.Table {
	return introspection.Table{
		Name: "posts",
		Columns: []introspection.Column{
			{Name: "id", IsPrimaryKey: true, GraphQLFieldName: "databaseId"},
			{Name: "user_id", GraphQLFieldName: "userId"},
			{Name: "created_at", GraphQLFieldName: "createdAt"},
			{Name: "title", GraphQLFieldName: "title"},
		},
		Indexes: []introspection.Index{
			{Name: "PRIMARY", Unique: true, Columns: []string{"id"}},
			{Name: "idx_user_created", Unique: false, Columns: []string{"user_id", "created_at"}},
		},
	}
}

func TestParseOrderByV2_MultiClause_MixedDirection(t *testing.T) {
	table := testOrderByTable()
	args := map[string]interface{}{
		"orderBy": []interface{}{
			map[string]interface{}{"userId": "ASC"},
			map[string]interface{}{"createdAt": "DESC"},
		},
	}

	orderBy, err := ParseOrderBy(table, args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(orderBy.Columns) != 3 {
		t.Fatalf("expected 3 columns, got %d", len(orderBy.Columns))
	}
	expectedColumns := []string{"user_id", "created_at", "id"}
	expectedDirections := []string{"ASC", "DESC", "ASC"}
	for i := range expectedColumns {
		if orderBy.Columns[i] != expectedColumns[i] {
			t.Fatalf("column %d mismatch: got %s want %s", i, orderBy.Columns[i], expectedColumns[i])
		}
		if orderBy.Directions[i] != expectedDirections[i] {
			t.Fatalf("direction %d mismatch: got %s want %s", i, orderBy.Directions[i], expectedDirections[i])
		}
	}
}

func TestParseOrderByV2_RejectsEmptyList(t *testing.T) {
	table := testOrderByTable()
	_, err := ParseOrderBy(table, map[string]interface{}{
		"orderBy": []interface{}{},
	})
	if err == nil {
		t.Fatal("expected error for empty orderBy list")
	}
}

func TestParseOrderByV2_RejectsDuplicateField(t *testing.T) {
	table := testOrderByTable()
	_, err := ParseOrderBy(table, map[string]interface{}{
		"orderBy": []interface{}{
			map[string]interface{}{"userId": "ASC"},
			map[string]interface{}{"userId": "DESC"},
		},
	})
	if err == nil {
		t.Fatal("expected duplicate field error")
	}
}

func TestParseOrderByV2_RejectsUnknownField(t *testing.T) {
	table := testOrderByTable()
	_, err := ParseOrderBy(table, map[string]interface{}{
		"orderBy": []interface{}{
			map[string]interface{}{"title": "ASC"},
		},
	})
	if err == nil {
		t.Fatal("expected unknown/non-indexed field error")
	}
}

func TestParseOrderByV2_RejectsNonLeftPrefix(t *testing.T) {
	table := testOrderByTable()
	_, err := ParseOrderBy(table, map[string]interface{}{
		"orderBy": []interface{}{
			map[string]interface{}{"createdAt": "ASC"},
		},
	})
	if err == nil {
		t.Fatal("expected non-left-prefix error")
	}
}

func TestParseOrderByV2_AllowsNonLeftPrefixWithPolicy(t *testing.T) {
	table := testOrderByTable()
	orderBy, err := ParseOrderBy(table, map[string]interface{}{
		"orderByPolicy": "ALLOW_NON_PREFIX",
		"orderBy": []interface{}{
			map[string]interface{}{"createdAt": "ASC"},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expectedColumns := []string{"created_at", "id"}
	expectedDirections := []string{"ASC", "ASC"}
	for i := range expectedColumns {
		if orderBy.Columns[i] != expectedColumns[i] {
			t.Fatalf("column %d mismatch: got %s want %s", i, orderBy.Columns[i], expectedColumns[i])
		}
		if orderBy.Directions[i] != expectedDirections[i] {
			t.Fatalf("direction %d mismatch: got %s want %s", i, orderBy.Directions[i], expectedDirections[i])
		}
	}
}

func TestParseOrderByV2_RejectsInvalidPolicy(t *testing.T) {
	table := testOrderByTable()
	_, err := ParseOrderBy(table, map[string]interface{}{
		"orderByPolicy": "UNSAFE",
		"orderBy": []interface{}{
			map[string]interface{}{"userId": "ASC"},
		},
	})
	if err == nil {
		t.Fatal("expected invalid orderByPolicy error")
	}
}

func TestParseOrderByV2_RejectsClauseWithMultipleFields(t *testing.T) {
	table := testOrderByTable()
	_, err := ParseOrderBy(table, map[string]interface{}{
		"orderBy": []interface{}{
			map[string]interface{}{"userId": "ASC", "createdAt": "DESC"},
		},
	})
	if err == nil {
		t.Fatal("expected multiple fields in a clause to be rejected")
	}
}

func TestOrderByIndexedFields_IncludesNonLeftmostIndexedColumns(t *testing.T) {
	table := testOrderByTable()
	fields := OrderByIndexedFields(table)
	if fields["createdAt"] != "created_at" {
		t.Fatalf("expected createdAt to be exposed as indexed field, got %q", fields["createdAt"])
	}
}

// TestParseOrderByAddedKeyDirection covers the direction of the key columns that a request doesn't name. They only follow the clauses if all
// of those are DESC, because then TiDB can read an index backwards.
func TestParseOrderByAddedKeyDirection(t *testing.T) {
	single := introspection.Table{
		Name: "things",
		Columns: []introspection.Column{
			{Name: "id", IsPrimaryKey: true, GraphQLFieldName: "databaseId"}, {Name: "a", GraphQLFieldName: "a"}, {Name: "b", GraphQLFieldName: "b"},
		},
		Indexes: []introspection.Index{{Name: "PRIMARY", Unique: true, Columns: []string{"id"}}, {Name: "a_b", Columns: []string{"a", "b"}}},
	}
	multi := introspection.Table{
		Name: "parts",
		Columns: []introspection.Column{
			{Name: "k1", IsPrimaryKey: true, GraphQLFieldName: "k1"}, {Name: "k2", IsPrimaryKey: true, GraphQLFieldName: "k2"},
			{Name: "k3", IsPrimaryKey: true, GraphQLFieldName: "k3"}, {Name: "a", GraphQLFieldName: "a"},
		},
		Indexes: []introspection.Index{{Name: "PRIMARY", Unique: true, Columns: []string{"k1", "k2", "k3"}}, {Name: "a", Columns: []string{"a"}}},
	}
	for _, tc := range []struct {
		table          introspection.Table
		clauses, order string
	}{
		{single, "a ASC", "a ASC, id ASC"},
		{single, "a DESC", "a DESC, id DESC"},
		{single, "a desc", "a DESC, id DESC"},
		{single, "a ASC, b ASC", "a ASC, b ASC, id ASC"},
		{single, "a DESC, b DESC", "a DESC, b DESC, id DESC"},
		{single, "a ASC, b DESC", "a ASC, b DESC, id ASC"},
		{single, "a DESC, b ASC", "a DESC, b ASC, id ASC"},
		{single, "a DESC, databaseId ASC", "a DESC, id ASC"},
		{single, "a DESC, databaseId DESC", "a DESC, id DESC"},
		{single, "databaseId DESC", "id DESC"},
		{multi, "a ASC", "a ASC, k1 ASC, k2 ASC, k3 ASC"},
		{multi, "a DESC", "a DESC, k1 DESC, k2 DESC, k3 DESC"},
		{multi, "k1 DESC", "k1 DESC, k2 DESC, k3 DESC"},
		{multi, "a DESC, k2 DESC", "a DESC, k2 DESC, k1 DESC, k3 DESC"},
		{multi, "a DESC, k1 ASC", "a DESC, k1 ASC, k2 ASC, k3 ASC"},
		{multi, "a DESC, k1 ASC, k2 ASC, k3 ASC", "a DESC, k1 ASC, k2 ASC, k3 ASC"},
	} {
		var clauses []interface{}
		for _, clause := range strings.Split(tc.clauses, ", ") {
			name, direction, _ := strings.Cut(clause, " ")
			clauses = append(clauses, map[string]interface{}{name: direction})
		}
		orderBy, err := ParseOrderBy(tc.table, map[string]interface{}{"orderBy": clauses, "orderByPolicy": "ALLOW_NON_PREFIX"})
		require.NoError(t, err, tc.clauses)
		require.Len(t, orderBy.Directions, len(orderBy.Columns), tc.clauses)
		var order []string
		for i, column := range orderBy.Columns {
			order = append(order, column+" "+orderBy.Directions[i])
		}
		assert.Equal(t, tc.order, strings.Join(order, ", "), tc.clauses)
	}
}
