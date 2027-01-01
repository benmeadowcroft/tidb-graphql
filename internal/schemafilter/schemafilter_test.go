package schemafilter

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/planner"
	"tidb-graphql/internal/tablekey"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestApply_AllowsAllByDefault(t *testing.T) {
	schema := &introspection.Schema{
		Tables: []introspection.Table{
			{Name: "users", Columns: []introspection.Column{{Name: "id"}}},
			{Name: "orders", Columns: []introspection.Column{{Name: "id"}}},
		},
	}

	Apply(t.Context(), schema, Config{})

	if len(schema.Tables) != 2 {
		t.Fatalf("expected all tables to remain, got %d", len(schema.Tables))
	}
}

func TestApply_TableAndColumnFilters(t *testing.T) {
	schema := &introspection.Schema{
		Tables: []introspection.Table{
			{
				Name: "users",
				Columns: []introspection.Column{
					{Name: "id", IsPrimaryKey: true},
					{Name: "email"},
					{Name: "password_hash"},
				},
				Indexes: []introspection.Index{
					{Name: "idx_email", Columns: []string{"email"}, Unique: false},
					{Name: "idx_password", Columns: []string{"password_hash"}, Unique: false},
				},
			},
			{
				Name: "audit_intern",
				Columns: []introspection.Column{
					{Name: "id", IsPrimaryKey: true},
					{Name: "payload"},
				},
			},
		},
	}

	cfg := Config{
		AllowTables: []string{"*"},
		DenyTables:  []string{"*_intern"},
		AllowColumns: map[string][]string{
			"*": {"*"},
		},
		DenyColumns: map[string][]string{
			"users": {"password_*"},
		},
	}

	Apply(t.Context(), schema, cfg)

	if len(schema.Tables) != 1 || schema.Tables[0].Name != "users" {
		t.Fatalf("expected only users table to remain, got %+v", schema.Tables)
	}

	if len(schema.Tables[0].Columns) != 2 {
		t.Fatalf("expected password_hash to be filtered, got %+v", schema.Tables[0].Columns)
	}

	if len(schema.Tables[0].Indexes) != 1 || schema.Tables[0].Indexes[0].Name != "idx_email" {
		t.Fatalf("expected only idx_email to remain, got %+v", schema.Tables[0].Indexes)
	}
}

func TestApply_RemovesForeignKeysAndRelationshipsForFilteredColumns(t *testing.T) {
	schema := &introspection.Schema{
		Tables: []introspection.Table{
			{
				Name: "users",
				Columns: []introspection.Column{
					{Name: "id", IsPrimaryKey: true},
				},
			},
			{
				Name: "posts",
				Columns: []introspection.Column{
					{Name: "id", IsPrimaryKey: true},
					{Name: "user_id"},
				},
				ForeignKeys: []introspection.ForeignKey{
					{
						ColumnName:       "user_id",
						ReferencedTable:  "users",
						ReferencedColumn: "id",
						ConstraintName:   "posts_user_fk",
					},
				},
			},
		},
	}

	cfg := Config{
		AllowTables: []string{"*"},
		AllowColumns: map[string][]string{
			"*": {"*"},
		},
		DenyColumns: map[string][]string{
			"posts": {"user_id"},
		},
	}

	Apply(t.Context(), schema, cfg)

	posts := findTable(schema, "posts")
	if posts == nil {
		t.Fatalf("expected posts table to remain")
	} else {
		if len(posts.ForeignKeys) != 0 {
			t.Fatalf("expected foreign keys removed, got %+v", posts.ForeignKeys)
		}
		if len(posts.Relationships) != 0 {
			t.Fatalf("expected relationships removed, got %+v", posts.Relationships)
		}
	}
}

func TestApply_FiltersOrderByOptionsWithIndexes(t *testing.T) {
	schema := &introspection.Schema{
		Tables: []introspection.Table{
			{
				Name: "users",
				Columns: []introspection.Column{
					{Name: "id", IsPrimaryKey: true},
					{Name: "email"},
					{Name: "password_hash"},
				},
				Indexes: []introspection.Index{
					{Name: "idx_email", Columns: []string{"email"}, Unique: false},
					{Name: "idx_password", Columns: []string{"password_hash"}, Unique: false},
				},
			},
		},
	}

	cfg := Config{
		AllowTables: []string{"*"},
		AllowColumns: map[string][]string{
			"*": {"*"},
		},
		DenyColumns: map[string][]string{
			"users": {"password_*"},
		},
	}

	Apply(t.Context(), schema, cfg)

	table := schema.Tables[0]
	orderBy := planner.OrderByOptions(table)
	if _, ok := orderBy["email"]; !ok {
		t.Fatalf("expected email to remain in orderBy options, got %+v", orderBy)
	}
	if _, ok := orderBy["passwordHash"]; ok {
		t.Fatalf("expected password_hash to be removed from orderBy options")
	}
}

func TestApply_ScanViewsEnabled(t *testing.T) {
	schema := &introspection.Schema{
		Tables: []introspection.Table{
			{Name: "users", Columns: []introspection.Column{{Name: "id"}}},
			{Name: "active_users", IsView: true, Columns: []introspection.Column{{Name: "id"}}},
		},
	}

	Apply(t.Context(), schema, Config{})
	if len(schema.Tables) != 1 || schema.Tables[0].Name != "users" {
		t.Fatalf("expected views to be skipped by default, got %+v", schema.Tables)
	}

	schema = &introspection.Schema{
		Tables: []introspection.Table{
			{Name: "users", Columns: []introspection.Column{{Name: "id"}}},
			{Name: "active_users", IsView: true, Columns: []introspection.Column{{Name: "id"}}},
		},
	}

	Apply(t.Context(), schema, Config{ScanViewsEnabled: true, AllowTables: []string{"*"}})
	if len(schema.Tables) != 2 {
		t.Fatalf("expected views to be included when scan_views_enabled is true, got %+v", schema.Tables)
	}
}

// TestApply_KeysWithHiddenColumns checks that a key counts as a whole: it can't be used once a filter hides some of its columns.
func TestApply_KeysWithHiddenColumns(t *testing.T) {
	fk := func(name, column, table, referenced string, position int) introspection.ForeignKey {
		return introspection.ForeignKey{ConstraintName: name, ColumnName: column, ReferencedTable: table, ReferencedColumn: referenced, OrdinalPosition: position}
	}
	build := func() *introspection.Schema {
		far := fk("kids_far", "far_org", "parts", "org", 1)
		far2 := fk("kids_far", "far_code", "parts", "code", 2)
		far.ReferencedDatabase, far2.ReferencedDatabase = "other", "other"
		return &introspection.Schema{Tables: []introspection.Table{
			{
				Key: tablekey.TableKey{Database: "shop", Table: "parts"}, Name: "parts",
				Columns: []introspection.Column{{Name: "org", IsPrimaryKey: true}, {Name: "code", IsPrimaryKey: true}, {Name: "label"}},
			},
			{
				Key: tablekey.TableKey{Database: "shop", Table: "kids"}, Name: "kids",
				Columns: []introspection.Column{{Name: "id", IsPrimaryKey: true}, {Name: "org"}, {Name: "code"}, {Name: "far_org"}, {Name: "far_code"}},
				ForeignKeys: []introspection.ForeignKey{
					fk("kids_part", "org", "parts", "org", 1), fk("kids_part", "code", "parts", "code", 2), far, far2,
				},
			},
			{
				Key: tablekey.TableKey{Database: "shop", Table: "trios"}, Name: "trios",
				Columns:     []introspection.Column{{Name: "a", IsPrimaryKey: true}, {Name: "b", IsPrimaryKey: true}, {Name: "c", IsPrimaryKey: true}},
				ForeignKeys: []introspection.ForeignKey{fk("trios_self", "a", "trios", "a", 1), fk("trios_self", "b", "trios", "b", 2), fk("trios_self", "c", "trios", "c", 3)},
			},
		}}
	}
	deny := func(table string, columns ...string) Config {
		return Config{DenyColumns: map[string][]string{table: columns}}
	}

	for _, tc := range []struct {
		name     string
		cfg      Config
		partsKey int      // usable primary key columns of parts
		usable   []string // foreign keys of kids
		warnings []string
	}{
		{"no filter", Config{}, 2, []string{"kids_far", "kids_part"}, nil},
		{"other column hidden", deny("parts", "label"), 2, []string{"kids_far", "kids_part"}, nil},
		{"first key column denied", deny("parts", "org"), 0, []string{"kids_far"}, []string{"parts PRIMARY", "kids kids_part"}},
		{"last key column denied", deny("parts", "code"), 0, []string{"kids_far"}, []string{"parts PRIMARY", "kids kids_part"}},
		{
			"last key column not allowed", Config{AllowColumns: map[string][]string{"parts": {"org", "label"}}}, 0,
			[]string{"kids_far"}, []string{"parts PRIMARY", "kids kids_part"},
		},
		{
			"first key column not allowed", Config{AllowColumns: map[string][]string{"parts": {"code", "label"}}}, 0,
			[]string{"kids_far"}, []string{"parts PRIMARY", "kids kids_part"},
		},
		{"first referring column not allowed", Config{AllowColumns: map[string][]string{"kids": {"id", "code", "far_*"}}}, 2, []string{"kids_far"}, []string{"kids kids_part"}},
		{"last referring column not allowed", Config{AllowColumns: map[string][]string{"kids": {"id", "org", "far_*"}}}, 2, []string{"kids_far"}, []string{"kids kids_part"}},
		{"key with three columns", deny("trios", "b"), 2, []string{"kids_far", "kids_part"}, []string{"trios PRIMARY", "trios trios_self"}},
		{"whole key hidden", deny("parts", "org", "code"), 0, []string{"kids_far"}, nil},
		{"first referring column hidden", deny("kids", "org"), 2, []string{"kids_far"}, []string{"kids kids_part"}},
		{"last referring column hidden", deny("kids", "code"), 2, []string{"kids_far"}, []string{"kids kids_part"}},
		{"referring column of another database hidden", deny("kids", "far_code"), 2, []string{"kids_part"}, []string{"kids kids_far"}},
		{"key with one column hidden", deny("kids", "id"), 2, []string{"kids_far", "kids_part"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			defer slog.SetDefault(previous)

			schema := build()
			Apply(t.Context(), schema, tc.cfg)

			assert.Len(t, introspection.PrimaryKeyColumns(*findTable(schema, "parts")), tc.partsKey)
			assert.Equal(t, tc.partsKey > 0, introspection.PrimaryKeyColumn(*findTable(schema, "parts")) != nil)
			var usable []string
			for _, constraint := range introspection.ForeignKeyConstraints(*findTable(schema, "kids")) {
				if !constraint.UnusableKey {
					assert.Len(t, constraint.ColumnNames, 2)
					usable = append(usable, constraint.ConstraintName)
				}
			}
			assert.Equal(t, tc.usable, usable)

			var warnings []string
			for decoder := json.NewDecoder(&logs); decoder.More(); {
				var line map[string]any
				require.NoError(t, decoder.Decode(&line))
				if key, ok := line["key"]; ok {
					assert.Equal(t, "WARN", line["level"])
					assert.Equal(t, "shop", line["database"])
					assert.Len(t, line, 6, "time, level, msg, database, table and key")
					warnings = append(warnings, line["table"].(string)+" "+key.(string))
				}
			}
			assert.Equal(t, tc.warnings, warnings)
		})
	}
}

func findTable(schema *introspection.Schema, name string) *introspection.Table {
	for i := range schema.Tables {
		if schema.Tables[i].Name == name {
			return &schema.Tables[i]
		}
	}
	return nil
}
