package introspection

// PrimaryKeyColumn returns the first primary key column for a table, if present.
// For tables with composite primary keys, use PrimaryKeyColumns instead.
func PrimaryKeyColumn(table Table) *Column {
	if table.UnusableKey {
		return nil
	}
	for i := range table.Columns {
		if table.Columns[i].IsPrimaryKey {
			return &table.Columns[i]
		}
	}
	return nil
}

// PrimaryKeyColumns returns all primary key columns for a table in column order.
// Returns an empty slice if the table has no primary key, or one with a hidden column.
func PrimaryKeyColumns(table Table) []Column {
	if table.UnusableKey {
		return nil
	}
	return visiblePrimaryKeyColumns(table)
}

// visiblePrimaryKeyColumns also returns the columns that are left of a key with a hidden column. Use it only for naming.
func visiblePrimaryKeyColumns(table Table) []Column {
	var cols []Column
	for _, col := range table.Columns {
		if col.IsPrimaryKey {
			cols = append(cols, col)
		}
	}
	return cols
}
