// Package gqlcost limits what a whole GraphQL operation can ask for, before anything runs. See
// docs/explanation/performance-constraints.md for how cost is counted.
package gqlcost

import (
	"fmt"
	"maps"
	"math"
	"math/bits"
	"net/http"
	"sync"

	"tidb-graphql/internal/gqlrequest"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

// Kind says how a field counts. Every field also adds one to the complexity, for each object it is resolved on.
type Kind int

const (
	// Plain fields, such as pageInfo or a namespace, add nothing else. What they select is resolved once.
	Plain Kind = iota
	// Value is a column or something like it. It adds one to the depth.
	Value
	// Row is a single row. It adds one to the depth and one row.
	Row
	// List is a page of rows. It adds one to the depth. Its rows are counted wherever they appear in the response.
	List
	// Nodes is the rows of a list. What it selects is resolved for each row.
	Nodes
	// Edges is one edge for each row of a list. What it selects is resolved for each edge.
	Edges
	// EdgeNode is the row of an edge.
	EdgeNode
)

// Field is how one field of the schema counts.
type Field struct {
	Kind Kind
	// PageSize is the most rows a List will fetch with these arguments, which only include first and last.
	PageSize func(args map[string]any) (int, error)
	// MaxPageSize is used if the arguments are wrong. The request then fails anyway.
	MaxPageSize int
}

// Schema knows how every field of a GraphQL schema counts.
type Schema struct {
	schema *graphql.Schema
	fields map[string]map[string]Field
	budget func() int
	// longestName is the length of the longest type name.
	longestName int
}

// NewSchema takes the fields by type name and then field name. It copies them, so a schema in use never changes.
func NewSchema(schema *graphql.Schema, fields map[string]map[string]Field) *Schema {
	s := &Schema{schema: schema, fields: make(map[string]map[string]Field, len(fields))}
	for typeName, byName := range fields {
		s.fields[typeName] = maps.Clone(byName)
	}
	for name := range schema.TypeMap() {
		s.longestName = max(s.longestName, len(name))
	}
	s.budget = sync.OnceValue(func() int { return introspectionBudget(schema) })
	return s
}

// Field returns how a field counts, and whether it was recorded.
func (s *Schema) Field(typeName, fieldName string) (Field, bool) {
	field, ok := s.fields[typeName][fieldName]
	return field, ok
}

// The default limits. See docs/reference/configuration.md.
const (
	DefaultMaxDepth      = 5
	DefaultMaxRows       = 100_000
	DefaultMaxComplexity = 250_000
)

// DefaultLimits returns the limits used when none are configured.
func DefaultLimits() Limits { return Limits{DefaultMaxDepth, DefaultMaxRows, DefaultMaxComplexity} }

// Limits are the most an operation can cost. Zero means no limit.
type Limits struct {
	MaxDepth      int
	MaxRows       int
	MaxComplexity int
}

// Cost is an estimate made from page sizes. It is never less than what a request returns.
type Cost struct {
	Depth      int
	Rows       Count
	Complexity Count
}

// Count is a total that stops at the largest number instead of overflowing. Limits are ints, so that is over any limit.
type Count uint64

func (a Count) plus(b Count) Count {
	sum, carry := bits.Add64(uint64(a), uint64(b), 0)
	if carry != 0 {
		return math.MaxUint64
	}
	return Count(sum)
}

func (a Count) times(b Count) Count {
	high, low := bits.Mul64(uint64(a), uint64(b))
	if high != 0 {
		return math.MaxUint64
	}
	return Count(low)
}

func (a Count) over(limit int) bool { return limit > 0 && a > Count(limit) }

// Check returns an error if the operation costs more than the limits, or its introspection returns more than the
// schema's budget. The document must already be valid.
func (s *Schema) Check(request *gqlrequest.Analysis, limits Limits) *gqlrequest.Error {
	if request.Operation == nil {
		return nil // which is reported when the request runs
	}
	c := s.newCounter(request)
	data, introspection := c.rootFields()
	switch cost := c.fieldsCost(data, 0); {
	case limits.MaxDepth > 0 && cost.Depth > limits.MaxDepth:
		return tooCostly("the query has a depth of %d, over the limit of %d", cost.Depth, limits.MaxDepth)
	case cost.Rows.over(limits.MaxRows):
		return tooCostly("the query could return an estimated %d rows, over the limit of %d", cost.Rows, limits.MaxRows)
	case cost.Complexity.over(limits.MaxComplexity):
		return tooCostly("the query has an estimated complexity of %d, over the limit of %d", cost.Complexity, limits.MaxComplexity)
	}
	if len(introspection) == 0 {
		return nil
	}
	if budget := s.budget(); c.countIntrospection(introspection, budget) > budget {
		return tooCostly("the query would return more than %d fields about the schema, which is the limit", budget)
	}
	return nil
}

// Cost is the cost of an operation, without its introspection.
func (s *Schema) Cost(request *gqlrequest.Analysis) Cost {
	c := s.newCounter(request)
	data, _ := c.rootFields()
	return c.fieldsCost(data, 0)
}

// CountIntrospection returns how many fields about the schema an operation would return. It stops counting once that is
// over the limit.
func (s *Schema) CountIntrospection(request *gqlrequest.Analysis, limit int) int {
	c := s.newCounter(request)
	_, introspection := c.rootFields()
	return c.countIntrospection(introspection, limit)
}

func (c *counter) countIntrospection(fields []*mergedField, limit int) int {
	walk := introspectionWalk{schema: c.schema, limit: limit}
	walk.object(nil, c.introspectionFields(fields))
	return walk.count
}

func tooCostly(format string, args ...any) *gqlrequest.Error {
	return &gqlrequest.Error{Status: http.StatusUnprocessableEntity, Code: "QUERY_LIMIT_EXCEEDED", Message: fmt.Sprintf(format, args...)}
}

// counter works out the cost of one request.
type counter struct {
	*Schema
	operationNode *ast.OperationDefinition
	fragments     map[string]*ast.FragmentDefinition
	variables     map[string]any
	defaults      map[string]ast.Value // the defaults of the variables that have one
	converted     map[string]any       // the values of the variables, once they have been used
}

func (s *Schema) newCounter(request *gqlrequest.Analysis) *counter {
	defaults := map[string]ast.Value{}
	for _, definition := range request.Operation.VariableDefinitions {
		if definition.DefaultValue != nil {
			defaults[definition.Variable.Name.Value] = definition.DefaultValue
		}
	}
	return &counter{s, request.Operation, request.Fragments, request.Envelope.Variables, defaults, map[string]any{}}
}

// rootFields returns the operation's fields, with those for introspection apart.
func (c *counter) rootFields() (data, introspection []*mergedField) {
	root := c.schema.QueryType()
	if c.operationNode.Operation == ast.OperationTypeMutation {
		root = c.schema.MutationType()
	}
	if root == nil {
		return nil, nil
	}
	for _, field := range c.merge(root, []*ast.SelectionSet{c.operationNode.SelectionSet}) {
		if field.definition == graphql.SchemaMetaFieldDef || field.definition == graphql.TypeMetaFieldDef {
			introspection = append(introspection, field)
		} else {
			data = append(data, field)
		}
	}
	return data, introspection
}

// fieldsCost is the cost of resolving the fields on one object. If the object is a list, page is its size.
func (c *counter) fieldsCost(fields []*mergedField, page Count) Cost {
	var total Cost
	for _, field := range fields {
		cost := c.fieldCost(field, page)
		total.Depth = max(total.Depth, cost.Depth)
		total.Rows = total.Rows.plus(cost.Rows)
		total.Complexity = total.Complexity.plus(cost.Complexity)
	}
	return total
}

func (c *counter) fieldCost(field *mergedField, page Count) Cost {
	how := c.howToCount(field)
	below := func(page Count) Cost { return c.fieldsCost(c.below(field), page) }

	var cost Cost
	switch how.Kind {
	case Plain:
		cost = below(0)
	case Value:
		cost.Depth = 1
	case Row:
		cost = below(0)
		cost.Depth++
		cost.Rows = cost.Rows.plus(1)
	case List:
		size := c.pageSize(field, how)
		cost = below(size)
		cost.Depth++
		cost.Rows = max(cost.Rows, size) // because the rows are fetched even if none are returned
	case Nodes, Edges:
		cost = below(0)
		if how.Kind == Nodes {
			cost.Rows = cost.Rows.plus(1)
		}
		cost.Rows = cost.Rows.times(page)
		cost.Complexity = cost.Complexity.times(page)
	case EdgeNode:
		cost = below(0)
		cost.Rows = cost.Rows.plus(1)
	}
	cost.Complexity = cost.Complexity.plus(1)
	return cost
}

func (c *counter) howToCount(field *mergedField) Field {
	if field.definition == graphql.TypeNameMetaFieldDef {
		return Field{Kind: Plain}
	}
	how, ok := c.Field(field.parent.Name(), field.definition.Name)
	if !ok {
		// Every field has a kind, and a test checks that. If one were missed, this counts it as a large list.
		return Field{Kind: List, MaxPageSize: math.MaxInt}
	}
	return how
}

func (c *counter) pageSize(field *mergedField, how Field) Count {
	if how.PageSize != nil {
		if args, ok := c.arguments(field, "first", "last"); ok {
			if size, err := how.PageSize(args); err == nil {
				return Count(max(size, 0))
			}
		}
	}
	return Count(max(how.MaxPageSize, 0))
}
