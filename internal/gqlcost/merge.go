package gqlcost

import (
	"slices"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

// mergedField is every copy of a field that runs as one.
type mergedField struct {
	parent     graphql.Type
	definition *graphql.FieldDefinition
	copies     []*ast.Field
}

type mergeKey struct {
	name   string
	parent string
}

// merge returns the fields selected on a type, with the copies of each joined. The directives @skip and @include are
// ignored. If the type is an interface or union, the fields for each type it could be are all returned.
func (c *counter) merge(parent graphql.Type, sets []*ast.SelectionSet) []*mergedField {
	var merged []*mergedField
	byKey := map[mergeKey]*mergedField{}
	seen := map[string]bool{}

	var visit func(owner graphql.Type, set *ast.SelectionSet)
	visit = func(owner graphql.Type, set *ast.SelectionSet) {
		if set == nil {
			return
		}
		for _, selection := range set.Selections {
			switch selection := selection.(type) {
			case *ast.Field:
				name := selection.Name.Value
				definition := fieldDefinition(c.schema, owner, name)
				if definition == nil {
					continue
				}
				if selection.Alias != nil {
					name = selection.Alias.Value
				}
				key := mergeKey{name, owner.Name()}
				if _, ok := owner.(*graphql.Object); !ok {
					// A field of an interface runs on the object.
					key.parent = parent.Name()
				}
				field := byKey[key]
				if field == nil {
					field = &mergedField{parent: owner, definition: definition}
					byKey[key] = field
					merged = append(merged, field)
				}
				field.copies = append(field.copies, selection)
			case *ast.InlineFragment:
				visit(c.condition(selection.TypeCondition, owner), selection.SelectionSet)
			case *ast.FragmentSpread:
				fragment := c.fragments[selection.Name.Value]
				if fragment == nil || seen[selection.Name.Value] {
					continue
				}
				seen[selection.Name.Value] = true
				visit(c.condition(fragment.TypeCondition, owner), fragment.SelectionSet)
			}
		}
	}
	for _, set := range sets {
		visit(parent, set)
	}
	return merged
}

func (c *counter) condition(named *ast.Named, owner graphql.Type) graphql.Type {
	if named != nil && named.Name != nil {
		if conditionType := c.schema.Type(named.Name.Value); conditionType != nil {
			return conditionType
		}
	}
	return owner
}

// below returns the merged fields that a field selects.
func (c *counter) below(field *mergedField) []*mergedField {
	sets := make([]*ast.SelectionSet, 0, len(field.copies))
	for _, copied := range field.copies {
		if copied.SelectionSet != nil {
			sets = append(sets, copied.SelectionSet)
		}
	}
	if len(sets) == 0 {
		return nil
	}
	named, _ := graphql.GetNamed(field.definition.Type).(graphql.Type)
	return c.merge(named, sets)
}

func fieldDefinition(schema *graphql.Schema, parent graphql.Type, name string) *graphql.FieldDefinition {
	switch {
	case name == graphql.TypeNameMetaFieldDef.Name:
		return graphql.TypeNameMetaFieldDef
	case name == graphql.SchemaMetaFieldDef.Name && parent == schema.QueryType():
		return graphql.SchemaMetaFieldDef
	case name == graphql.TypeMetaFieldDef.Name && parent == schema.QueryType():
		return graphql.TypeMetaFieldDef
	}
	switch parent := parent.(type) {
	case *graphql.Object:
		return parent.Fields()[name]
	case *graphql.Interface:
		return parent.Fields()[name]
	}
	return nil
}

// arguments works out the values of the named arguments as graphql-go does when the field runs. It is false if a value
// is wrong. An argument without a value is left out.
func (c *counter) arguments(field *mergedField, names ...string) (values map[string]any, ok bool) {
	values = map[string]any{}
	for _, argument := range field.definition.Args {
		if !slices.Contains(names, argument.PrivateName) {
			continue
		}
		var written ast.Value
		for _, given := range field.copies[0].Arguments {
			if given.Name.Value == argument.PrivateName {
				written = given.Value
			}
		}
		value, ok := c.value(argument.Type, written)
		if !ok {
			return nil, false
		}
		if value == nil {
			value = argument.DefaultValue
		}
		if value != nil {
			values[argument.PrivateName] = value
		}
	}
	return values, true
}

// value returns nil if there is no value. It only reads scalars.
func (c *counter) value(inputType graphql.Input, written ast.Value) (value any, ok bool) {
	if written == nil {
		return nil, true
	}
	scalar, ok := graphql.GetNamed(inputType).(*graphql.Scalar)
	if !ok {
		return nil, false
	}
	variable, ok := written.(*ast.Variable)
	if !ok {
		value = scalar.ParseLiteral(written)
		return value, value != nil
	}

	name := variable.Name.Value
	if value, done := c.converted[name]; done {
		return value, value != nil
	}
	written, hasDefault := c.defaults[name]
	switch sent := c.variables[name]; {
	case sent != nil:
		value = scalar.ParseValue(sent)
	case hasDefault:
		value = scalar.ParseLiteral(written)
	default:
		return nil, true
	}
	// Converting can copy the whole value, so it is done once however often the variable is used. Validation has checked
	// that it has the same type everywhere.
	c.converted[name] = value
	return value, value != nil
}
