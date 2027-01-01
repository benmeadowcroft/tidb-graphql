package resolver

import (
	"context"
	"errors"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/schemafilter"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingTx struct {
	dbexec.TxExecutor
	args []any
}

func (tx *recordingTx) QueryContext(_ context.Context, _ string, args ...any) (dbexec.Rows, error) {
	tx.args = args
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
		_, err := r.resolveConnectField(t.Context(), tx, rates, []string{"rate_id"}, []string{"id"}, map[string]any{"byTaxRate": map[string]any{"taxRate": 3}})
		require.Error(t, err)
		assert.Equal(t, []any{3}, tx.args, "it should look for a tax_rate of 3: %v", err)
	}
}
