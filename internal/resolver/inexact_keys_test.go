package resolver

import (
	"context"
	"errors"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/nodeid"
	"tidb-graphql/internal/schemafilter"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingTx struct {
	dbexec.TxExecutor
	query string
	args  []any
}

func (tx *recordingTx) QueryContext(_ context.Context, query string, args ...any) (dbexec.Rows, error) {
	tx.query, tx.args = query, args
	return nil, errors.New("stop here")
}

// TestConnectSelectorOfUnusableIndex has two unique indexes that want the name byTaxRate. Only the one that can be used gets it, in the schema
// and when the connect runs, whatever their order is.
func TestConnectSelectorOfUnusableIndex(t *testing.T) {
	unusable := introspection.Index{Name: "a", Unique: true, UnusableKey: true, Columns: []string{"tax", "rate"}}
	usable := introspection.Index{Name: "b", Unique: true, Columns: []string{"tax_rate"}}
	for _, indexes := range [][]introspection.Index{{unusable, usable}, {usable, unusable}} {
		rates := introspection.Table{
			Name: "rates", Indexes: indexes,
			Columns: []introspection.Column{
				{Name: "id", DataType: "int", IsPrimaryKey: true}, {Name: "tax", DataType: "float"}, {Name: "rate", DataType: "int"}, {Name: "tax_rate", DataType: "int"},
			},
		}
		r := NewResolver(nil, &introspection.Schema{Tables: []introspection.Table{rates}}, 0, schemafilter.Config{}, naming.DefaultConfig())

		input := r.connectInputForRel(introspection.Relationship{IsManyToOne: true, RemoteTable: "rates"})
		require.NotNil(t, input)
		require.Contains(t, input.Fields(), "byTaxRate")
		assert.Equal(t, "ConnectRateByTaxRateInput", input.Fields()["byTaxRate"].Type.Name())
		assert.Contains(t, r.connectByUniqueInput(rates, usable).Fields(), "taxRate")

		tx := &recordingTx{}
		_, err := r.resolveConnectField(t.Context(), tx, rates, []string{"rate_id"}, []string{"id"}, map[string]any{"byTaxRate": map[string]any{"taxRate": 3}}, false)
		require.Error(t, err)
		assert.Equal(t, []any{3}, tx.args, "it should look for a tax_rate of 3: %v", err)
	}
}

// TestConnectByIDReads checks when a connect by ID reads the row, and that it reads only the columns of the foreign key.
func TestConnectByIDReads(t *testing.T) {
	set := func(name string, labels ...string) introspection.Column {
		return introspection.Column{Name: name, DataType: "set", ColumnType: "set", EnumValues: labels, IsPrimaryKey: true}
	}
	parts := introspection.Table{Name: "parts", Columns: []introspection.Column{set("code", "a", "b"), {Name: "n", DataType: "int", IsPrimaryKey: true}, {Name: "photo", DataType: "longblob"}, {Name: "serial", DataType: "int"}}}
	r := NewResolver(nil, &introspection.Schema{Tables: []introspection.Table{parts}}, 0, schemafilter.Config{}, naming.DefaultConfig())
	id := nodeid.Encode("Parts", "a,b", 7)
	for _, tc := range []struct {
		name          string
		local         introspection.Column
		localCols     []string
		remoteCols    []string
		expectedQuery string
	}{
		{"same labels", set("part_code", "a", "b"), []string{"part_code", "part_n"}, []string{"code", "n"}, ""},
		{"other order", set("part_code", "b", "a"), []string{"part_code", "part_n"}, []string{"code", "n"}, "SELECT `code`, `n` FROM `parts` WHERE"},
		{"more labels", set("part_code", "a", "b", "c"), []string{"part_code", "part_n"}, []string{"code", "n"}, "SELECT `code`, `n` FROM `parts` WHERE"},
		{"another column", set("part_code", "a", "b"), []string{"part_serial"}, []string{"serial"}, "SELECT `serial` FROM `parts` WHERE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kids := introspection.Table{Name: "kids", Columns: []introspection.Column{tc.local, {Name: "part_n", DataType: "int"}, {Name: "part_serial", DataType: "int"}}}
			tx := &recordingTx{}
			values, err := r.resolveConnectField(t.Context(), tx, parts, tc.localCols, tc.remoteCols, map[string]any{"id": id}, declaresOtherLabels(kids, tc.localCols, parts, tc.remoteCols))
			if tc.expectedQuery == "" {
				require.NoError(t, err)
				assert.Empty(t, tx.query)
				assert.Equal(t, "a,b", values["part_code"])
				return
			}
			require.Error(t, err)
			assert.Contains(t, tx.query, tc.expectedQuery)
			assert.Len(t, tx.args, 2)
		})
	}
}
