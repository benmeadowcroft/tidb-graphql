package introspection

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/tablekey"
)

// TestJunctionRelationshipKeys checks which columns the relationships of a junction table use, and which of them are left out.
func TestJunctionRelationshipKeys(t *testing.T) {
	table := func(name string, columns ...string) Table {
		out := Table{Name: name, Key: tablekey.TableKey{Database: "shop", Table: name}}
		for _, column := range columns {
			out.Columns = append(out.Columns, Column{Name: column, IsPrimaryKey: column == "id"})
		}
		return out
	}
	for _, tc := range []struct {
		name, database, column string
		marked                 bool // the foreign key can't be used for another reason
		usable                 bool
		reason                 string
	}{
		{"other unique column", "shop", "code", false, true, ""},
		{"no database", "", "code", false, true, ""},
		{"database in another case", "SHOP", "code", false, true, ""},
		{"hidden column", "SHOP", "secret", false, false, "referenced_column_hidden"},
		{"marked key", "store", "code", true, false, ""},
		{"other database", "store", "code", false, false, "referenced_table_in_other_database"},
	} {
		for _, typ := range []JunctionType{JunctionTypePure, JunctionTypeAttribute} {
			t.Run(tc.name+map[JunctionType]string{JunctionTypePure: ", pure", JunctionTypeAttribute: ", attribute"}[typ], func(t *testing.T) {
				var logs bytes.Buffer
				previous := slog.Default()
				slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
				t.Cleanup(func() { slog.SetDefault(previous) })

				schema := &Schema{Tables: []Table{table("items", "id", "code"), table("tags", "id"), table("item_tags", "v", "tag_id")}}
				junctions := JunctionMap{"shop.item_tags": {
					Table: "item_tags", Type: typ,
					LeftFK:  JunctionFKInfo{ConstraintName: "fk_items", ColumnNames: []string{"v"}, ReferencedDatabase: tc.database, ReferencedTable: "items", ReferencedColumns: []string{tc.column}, UnusableKey: tc.marked},
					RightFK: JunctionFKInfo{ConstraintName: "fk_tags", ColumnNames: []string{"tag_id"}, ReferencedDatabase: "shop", ReferencedTable: "tags", ReferencedColumns: []string{"id"}},
				}}
				require.NoError(t, RebuildRelationshipsWithJunctions(t.Context(), schema, naming.Default(), junctions))
				items, tags := schema.Tables[0].Relationships, schema.Tables[1].Relationships
				require.Len(t, items, 1)
				require.Len(t, tags, 1)
				assert.Equal(t, []string{tc.column}, items[0].LocalColumns)
				assert.Equal(t, []string{"id"}, tags[0].LocalColumns)
				assert.Equal(t, !tc.usable, items[0].UnusableKey)
				// An edge list only needs the key on its own side.
				assert.Equal(t, !tc.usable && typ == JunctionTypePure, tags[0].UnusableKey)
				if typ == JunctionTypePure {
					assert.Equal(t, []string{tc.column}, tags[0].RemoteColumns)
				}
				if tc.reason == "" {
					assert.Empty(t, logs.String())
				} else {
					assert.Equal(t, 1, strings.Count(logs.String(), "\n"), logs.String())
					assert.Contains(t, logs.String(), `"level":"WARN","msg":"junction table relationship left out"`)
					assert.Contains(t, logs.String(), `"database":"shop","table":"item_tags","constraint":"fk_items","reason":"`+tc.reason+`"`)
				}
			})
		}
	}
}
