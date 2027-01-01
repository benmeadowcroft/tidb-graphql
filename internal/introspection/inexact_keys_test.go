package introspection

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMarkInexactKeys(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	schema := &Schema{Tables: []Table{
		{
			Name:    "prices",
			Columns: []Column{{Name: "code", DataType: "DOUBLE", IsPrimaryKey: true}, {Name: "f", DataType: "float"}, {Name: "n", DataType: "int"}, {Name: "d", DataType: "decimal"}},
			Indexes: []Index{
				{Name: "PRIMARY", Unique: true, Columns: []string{"code"}}, {Name: "nf", Unique: true, Columns: []string{"n", "f", "code"}},
				{Name: "n", Unique: true, Columns: []string{"n", "d"}}, {Name: "plain", Columns: []string{"f"}},
			},
			ForeignKeys: []ForeignKey{
				{ConstraintName: "pair", ColumnName: "n"}, {ConstraintName: "pair", ColumnName: "f"}, {ConstraintName: "other", ColumnName: "n"},
				{ColumnName: "n"}, {ColumnName: "f"}, {ConstraintName: "hidden", ColumnName: "f", UnusableKey: true},
			},
		},
		{Name: "hidden", UnusableKey: true, Columns: []Column{{Name: "code", DataType: "float", IsPrimaryKey: true}}},
		{Name: "exact", Columns: []Column{{Name: "code", DataType: "decimal", IsPrimaryKey: true}, {Name: "f", DataType: "float"}}},
	}}
	for i := range schema.Tables {
		schema.Tables[i].Key.Database = "shop"
	}
	MarkInexactKeys(context.Background(), schema)

	prices := schema.Tables[0]
	assert.True(t, prices.UnusableKey)
	assert.False(t, schema.Tables[2].UnusableKey)
	var lookups []string
	for _, idx := range prices.Indexes {
		if idx.IsLookupKey() {
			lookups = append(lookups, idx.Name)
		}
	}
	assert.Equal(t, []string{"n"}, lookups)
	var marked []bool
	for _, fk := range prices.ForeignKeys {
		marked = append(marked, fk.UnusableKey)
	}
	assert.Equal(t, []bool{true, true, false, false, true, true}, marked)

	// Each key has one warning, and none if the filters already warned about it.
	var keys []string
	for line := range strings.Lines(logs.String()) {
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		assert.Equal(t, "WARN", entry["level"])
		assert.Equal(t, "shop", entry["database"])
		assert.Equal(t, "prices", entry["table"])
		keys = append(keys, entry["key"].(string))
	}
	assert.Equal(t, []string{"PRIMARY", "nf", "pair", ""}, keys)
}
