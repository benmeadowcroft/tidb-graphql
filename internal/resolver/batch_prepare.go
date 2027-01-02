package resolver

import (
	"fmt"
	"strings"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/planner"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

// maxParameters is the most parameters that TiDB accepts in one statement.
const maxParameters = 65535

// preparedConnection is what a list needs from its arguments and selection. It is the same for every parent in a group.
type preparedConnection struct {
	first      int
	mode       planner.PaginationMode
	orderBy    *planner.OrderBy
	where      *planner.WhereClause
	selection  []introspection.Column
	orderByKey string
	cursorCols []introspection.Column
	key        string
}

type preparedResult struct {
	preparedConnection
	err error
}

// prepare runs fn once for each list and group of parents. A list is known by where it is in the query, because its
// arguments there are the same for every parent. If several fields were merged into it, all of them count: a fragment can
// be merged with different fields in different places.
func (s *batchState) prepare(p graphql.ResolveParams, parentGroup string, fn func() (preparedConnection, error)) (preparedConnection, error) {
	var b strings.Builder
	b.WriteString(parentGroup)
	for _, field := range p.Info.FieldASTs {
		fmt.Fprintf(&b, "|%p", field)
	}
	key := b.String()
	s.mu.Lock()
	result, ok := s.prepared[key]
	s.mu.Unlock()
	if !ok {
		result.preparedConnection, result.err = fn()
		s.mu.Lock()
		s.prepared[key] = result
		s.mu.Unlock()
	}
	return result.preparedConnection, result.err
}

func (r *Resolver) prepareConnection(p graphql.ResolveParams, parentGroup string, table introspection.Table, pkCols []introspection.Column, field *ast.Field) (c preparedConnection, err error) {
	if c.first, c.mode, err = planner.BatchPage(p.Args, r.defaultLimit); err != nil {
		return c, err
	}
	if c.orderBy, err = planner.ParseOrderBy(table, p.Args); err != nil {
		return c, err
	}
	if c.orderBy == nil {
		c.orderBy = &planner.OrderBy{}
		for _, col := range pkCols {
			c.orderBy.Columns = append(c.orderBy.Columns, col.Name)
			c.orderBy.Directions = append(c.orderBy.Directions, "ASC")
		}
	}
	if where, ok := p.Args["where"].(map[string]interface{}); ok {
		if c.where, err = planner.BuildWhereClauseQualifiedWithSchema(r.dbSchema, table, table.Name, where); err != nil {
			return c, err
		}
		if c.where != nil {
			if err = planner.ValidateWhereClauseIndexes(r.dbSchema, table, c.where); err != nil {
				return c, err
			}
		}
	}
	c.selection = planner.SelectedColumnsForConnection(table, field, p.Info.Fragments, c.orderBy)
	c.orderByKey = planner.OrderByKey(table, c.orderBy.Columns)
	c.cursorCols = planner.CursorColumns(table, c.orderBy)
	c.key = batchKey(p, parentGroup, c.selection)
	return c, nil
}

// batchSize is how many parents fit in one statement with the filter. A statement for one parent has no more parameters
// than a query for it alone, so batching never makes a filter too large.
func batchSize(where *planner.WhereClause, keyColumns int) int {
	used := 0 // by the filter
	if where != nil && where.Condition != nil {
		if _, args, err := where.Condition.ToSql(); err == nil {
			used = len(args)
		}
	}
	return max(1, min(batchChunkSize, (maxParameters-used)/max(1, keyColumns)))
}
