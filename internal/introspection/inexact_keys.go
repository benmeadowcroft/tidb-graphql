package introspection

import (
	"context"
	"log/slog"
	"strings"
)

// MarkInexactKeys marks the keys that have a FLOAT or DOUBLE column as unusable, because those don't identify a row. TiDB can send two
// FLOAT values as the same text, and can store both 0 and -0. Call it after the filters, which take care of keys with a hidden column, and
// before junction tables are classified and relationships are built.
func MarkInexactKeys(ctx context.Context, schema *Schema) {
	for i := range schema.Tables {
		markInexactKeys(ctx, &schema.Tables[i])
	}
}

func markInexactKeys(ctx context.Context, table *Table) {
	warn := func(key string) {
		slog.Default().WarnContext(ctx, "key is not used because it has a FLOAT or DOUBLE column",
			slog.String("database", table.Key.Database), slog.String("table", table.Name), slog.String("key", key))
	}

	inexact, primaryKey := make(map[string]bool), false
	for _, col := range table.Columns {
		if strings.EqualFold(col.DataType, "float") || strings.EqualFold(col.DataType, "double") {
			inexact[col.Name] = true
			primaryKey = primaryKey || col.IsPrimaryKey
		}
	}
	if primaryKey && !table.UnusableKey {
		table.UnusableKey = true
		warn("PRIMARY")
	}

	for i := range table.Indexes {
		idx := &table.Indexes[i]
		for _, name := range idx.Columns {
			if idx.IsLookupKey() && inexact[name] {
				idx.UnusableKey = true
				warn(idx.Name)
			}
		}
	}

	marked := make(map[string]bool)
	for i := range table.ForeignKeys {
		fk := &table.ForeignKeys[i]
		if !inexact[fk.ColumnName] || fk.UnusableKey || marked[fk.ConstraintName] {
			continue
		}
		fk.UnusableKey = true
		// Without a name, every column is a constraint of its own. See ForeignKeyConstraints.
		marked[fk.ConstraintName] = fk.ConstraintName != ""
		warn(fk.ConstraintName)
	}
	for i := range table.ForeignKeys {
		fk := &table.ForeignKeys[i]
		fk.UnusableKey = fk.UnusableKey || marked[fk.ConstraintName]
	}
}
