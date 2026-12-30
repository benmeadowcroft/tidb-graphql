package resolver

import (
	"context"
	"testing"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
)

// finishMutation ends a transaction the way the GraphQL handler does if there are no other errors.
func finishMutation(mc *MutationContext) error {
	if failed, _ := mc.Outcome(); failed {
		return mc.Rollback()
	}
	return mc.Commit()
}

func TestMutationContextOutcome(t *testing.T) {
	path := func(key string) *graphql.ResponsePath { return (&graphql.ResponsePath{Key: "shop"}).WithKey(key) }
	conflict := mutationErrorPayload("ConflictError", "taken", nil)

	mc := NewMutationContext(nil)
	failed, hasResult := mc.Outcome()
	assert.False(t, failed)
	assert.False(t, hasResult)
	assert.False(t, mc.IsUndone())

	mc.RecordResult()
	mc.recordFailure(path("b"), conflict, nil)
	failed, hasResult = mc.Outcome()
	assert.True(t, failed)
	assert.True(t, hasResult)

	undone := mc.Undone("undone")
	mc.recordFailure(path("a"), conflict, nil) // too late to matter
	assert.True(t, undone.IsUndone())
	assert.Nil(t, undone.Tx())

	called := false
	resolve := withMutationContextUnion(func(graphql.ResolveParams, *MutationContext) (interface{}, error) {
		called = true
		return nil, nil
	})
	for key, want := range map[string]map[string]interface{}{"a": mutationErrorPayload("InternalError", "undone", nil), "b": conflict} {
		got, err := resolve(graphql.ResolveParams{Context: WithMutationContext(context.Background(), undone), Info: graphql.ResolveInfo{Path: path(key)}})
		assert.NoError(t, err)
		assert.Equal(t, want, got)
	}
	assert.False(t, called)
}
