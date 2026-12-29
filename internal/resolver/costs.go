package resolver

import (
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/planner"

	"github.com/graphql-go/graphql"
)

// Every field added to the schema is recorded with one of these functions, next to where it is added, so that limits
// count it correctly. TestEveryFieldHasACost fails if one is missed.

func (r *Resolver) countAs(kind gqlcost.Kind, typeName string, fieldNames ...string) {
	for _, name := range fieldNames {
		r.recordCost(typeName, name, gqlcost.Field{Kind: kind})
	}
}

func (r *Resolver) countAllAs(kind gqlcost.Kind, typeName string, fields graphql.Fields) {
	for name := range fields {
		r.countAs(kind, typeName, name)
	}
}

func (r *Resolver) countAsList(typeName, fieldName string) {
	r.recordCost(typeName, fieldName, gqlcost.Field{
		Kind:        gqlcost.List,
		PageSize:    func(args map[string]any) (int, error) { return planner.ConnectionPageSize(args, r.defaultLimit) },
		MaxPageSize: planner.MaxConnectionLimit,
	})
}

func (r *Resolver) countAsVectorList(typeName, fieldName string, cfg VectorSearchConfig) {
	r.recordCost(typeName, fieldName, gqlcost.Field{
		Kind: gqlcost.List,
		PageSize: func(args map[string]any) (int, error) {
			return planner.VectorPageSize(args, cfg.DefaultFirst, cfg.MaxTopK)
		},
		MaxPageSize: cfg.MaxTopK,
	})
}

func (r *Resolver) recordCost(typeName, fieldName string, field gqlcost.Field) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.costs[typeName] == nil {
		r.costs[typeName] = map[string]gqlcost.Field{}
	}
	r.costs[typeName][fieldName] = field
}

// Costs says how to count each field of the schema, which this resolver must have built.
func (r *Resolver) Costs(schema *graphql.Schema) *gqlcost.Schema {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return gqlcost.NewSchema(schema, r.costs)
}
