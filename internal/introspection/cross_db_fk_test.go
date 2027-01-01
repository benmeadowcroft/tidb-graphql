package introspection

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/tablekey"
)

func TestExtractCrossDBForeignKeysFromCreateSQL(t *testing.T) {
	// Typical SHOW CREATE TABLE output for tidb_graphql_shipping.shipments.
	shipmentsCreateSQL := "CREATE TABLE `shipments` (\n" +
		"  `id` bigint NOT NULL /*T![auto_rand] AUTO_RANDOM(5) */,\n" +
		"  `order_id` bigint NOT NULL COMMENT 'References tidb_graphql_tutorial.orders.id.',\n" +
		"  `carrier_id` bigint NOT NULL,\n" +
		"  `tracking_number` varchar(128) DEFAULT NULL,\n" +
		"  `status` enum('pending','in_transit','delivered','returned','exception') NOT NULL DEFAULT 'pending',\n" +
		"  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
		"  UNIQUE KEY `uq_shipments_tracking` (`carrier_id`,`tracking_number`),\n" +
		"  KEY `idx_shipments_order` (`order_id`),\n" +
		"  KEY `idx_shipments_status` (`status`),\n" +
		"  CONSTRAINT `fk_shipments_carrier` FOREIGN KEY (`carrier_id`) REFERENCES `carriers` (`id`),\n" +
		"  CONSTRAINT `fk_shipments_order` FOREIGN KEY (`order_id`) REFERENCES `tidb_graphql_tutorial`.`orders` (`id`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"

	fks := extractCrossDBForeignKeysFromCreateSQL(shipmentsCreateSQL, "tidb_graphql_shipping")

	// Should only return the cross-db FK (fk_shipments_order), not fk_shipments_carrier.
	if len(fks) != 1 {
		t.Fatalf("expected 1 cross-db FK, got %d: %+v", len(fks), fks)
	}

	fk := fks[0]
	if fk.ConstraintName != "fk_shipments_order" {
		t.Errorf("expected constraint name %q, got %q", "fk_shipments_order", fk.ConstraintName)
	}
	if fk.ColumnName != "order_id" {
		t.Errorf("expected column name %q, got %q", "order_id", fk.ColumnName)
	}
	if fk.ReferencedDatabase != "tidb_graphql_tutorial" {
		t.Errorf("expected referenced database %q, got %q", "tidb_graphql_tutorial", fk.ReferencedDatabase)
	}
	if fk.ReferencedTable != "orders" {
		t.Errorf("expected referenced table %q, got %q", "orders", fk.ReferencedTable)
	}
	if fk.ReferencedColumn != "id" {
		t.Errorf("expected referenced column %q, got %q", "id", fk.ReferencedColumn)
	}
	if fk.OrdinalPosition != 1 {
		t.Errorf("expected ordinal position 1, got %d", fk.OrdinalPosition)
	}
}

func TestExtractCrossDBForeignKeysFromCreateSQL_NoFK(t *testing.T) {
	createSQL := "CREATE TABLE `carriers` (\n" +
		"  `id` bigint NOT NULL,\n" +
		"  `code` varchar(16) NOT NULL,\n" +
		"  PRIMARY KEY (`id`)\n" +
		") ENGINE=InnoDB"

	fks := extractCrossDBForeignKeysFromCreateSQL(createSQL, "tidb_graphql_shipping")
	if len(fks) != 0 {
		t.Errorf("expected 0 cross-db FKs, got %d", len(fks))
	}
}

func TestExtractCrossDBForeignKeysFromCreateSQL_IntraDBOnly(t *testing.T) {
	// Intra-db FK only — should not be returned.
	createSQL := "CREATE TABLE `shipment_tracking` (\n" +
		"  `id` bigint NOT NULL,\n" +
		"  `shipment_id` bigint NOT NULL,\n" +
		"  PRIMARY KEY (`id`),\n" +
		"  CONSTRAINT `fk_tracking_shipment` FOREIGN KEY (`shipment_id`) REFERENCES `shipments` (`id`)\n" +
		") ENGINE=InnoDB"

	fks := extractCrossDBForeignKeysFromCreateSQL(createSQL, "tidb_graphql_shipping")
	if len(fks) != 0 {
		t.Errorf("expected 0 cross-db FKs for intra-db constraint, got %d: %+v", len(fks), fks)
	}
}

func TestExtractCrossDBForeignKeysFromCreateSQL_CompositeCrossDBFK(t *testing.T) {
	createSQL := "CREATE TABLE `t` (\n" +
		"  `a` bigint NOT NULL,\n" +
		"  `b` bigint NOT NULL,\n" +
		"  PRIMARY KEY (`a`, `b`),\n" +
		"  CONSTRAINT `fk_composite` FOREIGN KEY (`a`, `b`) REFERENCES `other_db`.`parent` (`x`, `y`)\n" +
		") ENGINE=InnoDB"

	fks := extractCrossDBForeignKeysFromCreateSQL(createSQL, "mydb")

	if len(fks) != 2 {
		t.Fatalf("expected 2 FK rows (one per column), got %d: %+v", len(fks), fks)
	}

	if fks[0].ConstraintName != "fk_composite" || fks[1].ConstraintName != "fk_composite" {
		t.Errorf("unexpected constraint names: %q, %q", fks[0].ConstraintName, fks[1].ConstraintName)
	}
	if fks[0].ColumnName != "a" || fks[1].ColumnName != "b" {
		t.Errorf("unexpected column names: %q, %q", fks[0].ColumnName, fks[1].ColumnName)
	}
	if fks[0].ReferencedColumn != "x" || fks[1].ReferencedColumn != "y" {
		t.Errorf("unexpected referenced columns: %q, %q", fks[0].ReferencedColumn, fks[1].ReferencedColumn)
	}
	if fks[0].OrdinalPosition != 1 || fks[1].OrdinalPosition != 2 {
		t.Errorf("unexpected ordinal positions: %d, %d", fks[0].OrdinalPosition, fks[1].OrdinalPosition)
	}
}

// TestSupplementCrossDBForeignKeys checks that a key with several columns is added as a whole, and only if it isn't listed already.
func TestSupplementCrossDBForeignKeys(t *testing.T) {
	const createSQL = "CREATE TABLE `kids` (\n" +
		"  `id` int NOT NULL,\n" +
		"  CONSTRAINT `kids_1` FOREIGN KEY (`org_id`,`code`) REFERENCES `store`.`parts` (`org`,`part_code`),\n" +
		"  CONSTRAINT `kids_2` FOREIGN KEY (`tag_id`) REFERENCES `store`.`tags` (`id`)\n" +
		")"
	whole := []ForeignKey{
		{ColumnName: "org_id", ReferencedDatabase: "store", ReferencedTable: "parts", ReferencedColumn: "org", ConstraintName: "kids_1", OrdinalPosition: 1},
		{ColumnName: "code", ReferencedDatabase: "store", ReferencedTable: "parts", ReferencedColumn: "part_code", ConstraintName: "kids_1", OrdinalPosition: 2},
	}
	tag := ForeignKey{ColumnName: "tag_id", ReferencedDatabase: "store", ReferencedTable: "tags", ReferencedColumn: "id", ConstraintName: "kids_2", OrdinalPosition: 1}

	for _, tc := range []struct {
		name           string
		existing, want []ForeignKey
	}{
		{"nothing listed", nil, append(append([]ForeignKey(nil), whole...), tag)},
		{"key with several columns listed", whole, append(append([]ForeignKey(nil), whole...), tag)},
		{"other key listed", []ForeignKey{tag}, append([]ForeignKey{tag}, whole...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery("SHOW CREATE TABLE").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("kids", createSQL))
			got := supplementCrossDBForeignKeys(context.Background(), db, "other", "kids", tc.existing)
			assert.Equal(t, tc.want, got)

			kids := Table{Key: tablekey.TableKey{Database: "other", Table: "kids"}, Name: "kids", ForeignKeys: got}
			parts := Table{Key: tablekey.TableKey{Database: "store", Table: "parts"}, Name: "parts"}
			tags := Table{Key: tablekey.TableKey{Database: "store", Table: "tags"}, Name: "tags"}
			schema := &Schema{Tables: []Table{kids, parts, tags}}
			require.NoError(t, RebuildRelationships(t.Context(), schema))
			require.NoError(t, ResolveCrossDatabaseRelationships(schema, naming.Default()))
			require.Len(t, schema.Tables[0].Relationships, 2)
			assert.Equal(t, []string{"org_id", "code"}, schema.Tables[0].Relationships[0].LocalColumns)
			assert.Equal(t, []string{"org", "part_code"}, schema.Tables[0].Relationships[0].RemoteColumns)
			assert.Empty(t, schema.Tables[1].Relationships, "to-many relationships don't support several columns")
			assert.Len(t, schema.Tables[2].Relationships, 1)
		})
	}
}
