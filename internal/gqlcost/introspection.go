package gqlcost

import (
	_ "embed"
	"fmt"
	"math"

	"tidb-graphql/internal/gqlrequest"

	"github.com/graphql-go/graphql"
)

// standardQuery is what graphql-js 16.11.0 sends to read a whole schema, from getIntrospectionQuery() with its default
// options. Its cost sets the budget for introspection.
//
//go:embed introspection.graphql
var standardQuery string

// introspectionBudget is twice the cost of reading the whole schema once.
func introspectionBudget(schema *graphql.Schema) int {
	request := gqlrequest.AnalyzeEnvelope(gqlrequest.Envelope{Query: standardQuery}, gqlrequest.DefaultLimits())
	if request.Operation == nil {
		panic(fmt.Sprintf("the standard introspection query is wrong: %v", request.ParseError))
	}
	return 2 * NewSchema(schema, nil).CountIntrospection(request, math.MaxInt-1)
}

// introspectionField is a field about the schema, with the copies of what it selects joined once for every object.
type introspectionField struct {
	name              string
	includeDeprecated bool
	named             graphql.Type // what __type finds, or nil
	below             []introspectionField
}

func (c *counter) introspectionFields(fields []*mergedField) []introspectionField {
	result := make([]introspectionField, len(fields))
	for i, field := range fields {
		result[i] = introspectionField{name: field.definition.Name, below: c.introspectionFields(c.below(field))}
		switch result[i].name {
		case "fields", "enumValues":
			args, ok := c.arguments(field, "includeDeprecated")
			result[i].includeDeprecated = !ok || args["includeDeprecated"] == true
		case "__type":
			args, _ := c.arguments(field, "name")
			// Looking up a name takes as long as the name, and a variable can hold a very long one.
			if name, _ := args["name"].(string); len(name) <= c.longestName {
				result[i].named = c.schema.Type(name)
			}
		}
	}
	return result
}

// introspectionWalk goes through the schema as a query about it would, and adds one for every field on every object that
// would be returned. It stops once it is over the limit.
type introspectionWalk struct {
	schema *graphql.Schema
	limit  int
	count  int
}

func (w *introspectionWalk) over() bool { return w.count > w.limit }

// object counts the fields of one object. It goes through the schema directly, and makes no lists.
func (w *introspectionWalk) object(object any, fields []introspectionField) {
	for i := range fields {
		if w.over() {
			return
		}
		w.count++
		if len(fields[i].below) > 0 {
			w.field(object, &fields[i])
		}
	}
}

// field counts what is below one field. It matches graphql-go's resolvers for the introspection types.
func (w *introspectionWalk) field(object any, field *introspectionField) {
	switch object := object.(type) {
	case nil:
		if field.name == "__schema" {
			w.object(w.schema, field.below)
		} else if field.named != nil {
			w.object(field.named, field.below)
		}
	case *graphql.Schema:
		w.schemaField(field)
	case *graphql.Directive:
		w.arguments(object.Args, field)
	case *graphql.FieldDefinition:
		if field.name == "args" {
			w.arguments(object.Args, field)
		} else {
			w.object(object.Type, field.below)
		}
	case *graphql.Argument:
		w.object(object.Type, field.below)
	case *graphql.InputObjectField:
		w.object(object.Type, field.below)
	case graphql.Type:
		w.typeField(object, field)
	}
}

func (w *introspectionWalk) arguments(arguments []*graphql.Argument, field *introspectionField) {
	for _, argument := range arguments {
		if w.over() {
			return
		}
		w.object(argument, field.below)
	}
}

func (w *introspectionWalk) schemaField(field *introspectionField) {
	switch field.name {
	case "types":
		for _, named := range w.schema.TypeMap() {
			if w.over() {
				return
			}
			w.object(named, field.below)
		}
	case "queryType":
		w.root(w.schema.QueryType(), field)
	case "mutationType":
		w.root(w.schema.MutationType(), field)
	case "subscriptionType":
		w.root(w.schema.SubscriptionType(), field)
	case "directives":
		for _, directive := range w.schema.Directives() {
			if w.over() {
				return
			}
			w.object(directive, field.below)
		}
	}
}

func (w *introspectionWalk) root(root *graphql.Object, field *introspectionField) {
	if root != nil {
		w.object(root, field.below)
	}
}

func (w *introspectionWalk) typeField(object graphql.Type, field *introspectionField) {
	switch field.name {
	case "ofType":
		switch object := object.(type) {
		case *graphql.List:
			w.object(object.OfType, field.below)
		case *graphql.NonNull:
			w.object(object.OfType, field.below)
		}
	case "fields":
		var definitions graphql.FieldDefinitionMap
		switch object := object.(type) {
		case *graphql.Object:
			definitions = object.Fields()
		case *graphql.Interface:
			definitions = object.Fields()
		}
		for _, definition := range definitions {
			if w.over() {
				return
			}
			if field.includeDeprecated || definition.DeprecationReason == "" {
				w.object(definition, field.below)
			}
		}
	case "inputFields":
		if object, ok := object.(*graphql.InputObject); ok {
			for _, input := range object.Fields() {
				if w.over() {
					return
				}
				w.object(input, field.below)
			}
		}
	case "enumValues":
		if object, ok := object.(*graphql.Enum); ok {
			for _, value := range object.Values() {
				if w.over() {
					return
				}
				if field.includeDeprecated || value.DeprecationReason == "" {
					w.object(value, field.below)
				}
			}
		}
	case "interfaces":
		if object, ok := object.(*graphql.Object); ok {
			for _, implemented := range object.Interfaces() {
				if w.over() {
					return
				}
				w.object(implemented, field.below)
			}
		}
	case "possibleTypes":
		if abstract, ok := object.(graphql.Abstract); ok {
			for _, possible := range w.schema.PossibleTypes(abstract) {
				if w.over() {
					return
				}
				w.object(possible, field.below)
			}
		}
	}
}
