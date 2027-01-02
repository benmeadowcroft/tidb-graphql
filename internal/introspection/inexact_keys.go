package introspection

import (
	"context"
	"log/slog"
	"slices"
	"strings"
)

// MarkInexactKeys marks the keys that have a FLOAT or DOUBLE column, or a SET column with an empty label, as unusable, because those don't
// identify a row. TiDB can send two FLOAT values as the same text, and can store both 0 and -0. A SET with only its empty label, and one
// without any label, are different values with the same text. Call it after the filters, which take care of keys with a hidden column, and
// before junction tables are classified and relationships are built.
func MarkInexactKeys(ctx context.Context, schema *Schema) {
	for i := range schema.Tables {
		markInexactKeys(ctx, &schema.Tables[i])
	}
}

func markInexactKeys(ctx context.Context, table *Table) {
	warn := func(key, reason string) {
		slog.Default().WarnContext(ctx, "key is not used because it has "+reason,
			slog.String("database", table.Key.Database), slog.String("table", table.Name), slog.String("key", key))
	}

	inexact := make(map[string]string) // column name to reason
	primaryKey := ""
	for _, col := range table.Columns {
		switch {
		case strings.EqualFold(col.DataType, "float") || strings.EqualFold(col.DataType, "double"):
			inexact[col.Name] = "a FLOAT or DOUBLE column"
		case hasEmptySetLabel(col):
			inexact[col.Name] = "a SET column with an empty label"
		default:
			continue
		}
		if col.IsPrimaryKey && primaryKey == "" {
			primaryKey = inexact[col.Name]
		}
	}
	if primaryKey != "" && !table.UnusableKey {
		table.UnusableKey = true
		warn("PRIMARY", primaryKey)
	}

	for i := range table.Indexes {
		idx := &table.Indexes[i]
		for _, name := range idx.Columns {
			if reason := inexact[name]; reason != "" && idx.IsLookupKey() {
				idx.UnusableKey = true
				warn(idx.Name, reason)
			}
		}
	}

	marked := make(map[string]bool)
	for i := range table.ForeignKeys {
		fk := &table.ForeignKeys[i]
		reason := inexact[fk.ColumnName]
		if reason == "" || fk.UnusableKey || marked[fk.ConstraintName] {
			continue
		}
		fk.UnusableKey = true
		// Without a name, every column is a constraint of its own. See ForeignKeyConstraints.
		marked[fk.ConstraintName] = fk.ConstraintName != ""
		warn(fk.ConstraintName, reason)
	}
	for i := range table.ForeignKeys {
		fk := &table.ForeignKeys[i]
		fk.UnusableKey = fk.UnusableKey || marked[fk.ConstraintName]
	}
}

// MarkInexactRelationships marks the relationships that use a SET with an empty label on either side. A foreign key can have such a label
// only in the column that it refers to, which MarkInexactKeys doesn't look at. Call it with the tables of all databases, because that
// column can be in another one, and before the relationships are named.
func MarkInexactRelationships(ctx context.Context, schema *Schema) {
	type column struct{ table, name string }
	inexact := make(map[column]bool)
	for _, table := range schema.Tables {
		for _, col := range table.Columns {
			if hasEmptySetLabel(col) {
				inexact[column{table.MapKey(), col.Name}] = true
			}
		}
	}
	uses := func(table string, columns []string) bool {
		return slices.ContainsFunc(columns, func(name string) bool { return inexact[column{table, name}] })
	}
	for i := range schema.Tables {
		table := &schema.Tables[i]
		for j := range table.Relationships {
			rel := &table.Relationships[j]
			if rel.UnusableKey || !uses(table.MapKey(), rel.EffectiveLocalColumns()) && !uses(rel.RemoteTableKey.MapKey(), rel.EffectiveRemoteColumns()) {
				continue
			}
			rel.UnusableKey = true
			slog.Default().WarnContext(ctx, "relationship is left out because its key has a SET column with an empty label",
				slog.String("database", table.Key.Database), slog.String("table", table.Name),
				slog.String("remote_database", rel.RemoteTableKey.Database), slog.String("remote_table", rel.RemoteTable))
		}
	}
}

func hasEmptySetLabel(col Column) bool {
	return strings.EqualFold(col.DataType, "set") && slices.Contains(col.EnumValues, "")
}
