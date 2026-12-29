package gqlvalidate

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/ast"
)

// checkConflicts finds fields that share a name in the response but can't be merged into one. See "Field Selection
// Merging" in the GraphQL specification.
//
// The specification compares every pair of copies. This walks each merged selection once instead, and compares the
// copies in a group with the first one:
//
//   - Copies that can run on the same object must be the same field with the same arguments.
//   - All copies must return the same shape of value, even on different objects.
//
// The document must have passed the other rules.
func checkConflicts(schema *graphql.Schema, doc *ast.Document) []gqlerrors.FormattedError {
	c := conflictChecker{
		schema:    schema,
		fragments: map[string]*ast.FragmentDefinition{},
		calls:     map[*ast.Field]string{},
	}
	for _, definition := range doc.Definitions {
		if fragment, ok := definition.(*ast.FragmentDefinition); ok {
			c.fragments[fragment.Name.Value] = fragment
		}
	}
	for _, definition := range doc.Definitions {
		operation, ok := definition.(*ast.OperationDefinition)
		if !ok {
			continue
		}
		var root *graphql.Object
		switch operation.Operation {
		case ast.OperationTypeQuery:
			root = schema.QueryType()
		case ast.OperationTypeMutation:
			root = schema.MutationType()
		case ast.OperationTypeSubscription:
			root = schema.SubscriptionType()
		}
		if root == nil {
			continue // it can't run
		}
		c.reported = map[string]bool{}
		selection := c.merge([]scope{{root, operation.SelectionSet}})
		c.checkSameField(selection, "")
		c.checkSameShape(selection, "")
	}
	return c.errs
}

type conflictChecker struct {
	schema    *graphql.Schema
	fragments map[string]*ast.FragmentDefinition
	calls     map[*ast.Field]string
	reported  map[string]bool // paths in the response that already have an error
	errs      []gqlerrors.FormattedError
}

// scope is a selection set and the type it applies to.
type scope struct {
	parent graphql.Type
	set    *ast.SelectionSet
}

// fieldCopy is one place in the document that asks for a field.
type fieldCopy struct {
	parent graphql.Type
	field  *ast.Field
	result graphql.Type
}

// mergedField is every copy that shares a name in the response.
type mergedField struct {
	name   string
	copies []fieldCopy
}

// merge combines selection sets into the fields they ask for, following fragments. Fields are in the order they first
// appear.
func (c *conflictChecker) merge(scopes []scope) []mergedField {
	var merged []mergedField
	index := map[string]int{}
	visited := map[string]bool{}

	var visit func(scope)
	visit = func(s scope) {
		if s.set == nil {
			return
		}
		for _, selection := range s.set.Selections {
			switch selection := selection.(type) {
			case *ast.Field:
				name := selection.Name.Value
				if selection.Alias != nil {
					name = selection.Alias.Value
				}
				i, exists := index[name]
				if !exists {
					i = len(merged)
					index[name] = i
					merged = append(merged, mergedField{name: name})
				}
				result := c.resultType(s.parent, selection.Name.Value)
				merged[i].copies = append(merged[i].copies, fieldCopy{s.parent, selection, result})
			case *ast.InlineFragment:
				parent := s.parent
				if selection.TypeCondition != nil {
					parent = c.schema.Type(selection.TypeCondition.Name.Value)
				}
				visit(scope{parent, selection.SelectionSet})
			case *ast.FragmentSpread:
				name := selection.Name.Value
				if visited[name] {
					continue
				}
				visited[name] = true
				if fragment := c.fragments[name]; fragment != nil {
					visit(scope{c.schema.Type(fragment.TypeCondition.Name.Value), fragment.SelectionSet})
				}
			}
		}
	}
	for _, s := range scopes {
		visit(s)
	}
	return merged
}

func (c *conflictChecker) resultType(parent graphql.Type, field string) graphql.Type {
	// Every type has __typename. The other two are only valid on the query type, which the other rules check.
	switch field {
	case graphql.TypeNameMetaFieldDef.Name:
		return graphql.TypeNameMetaFieldDef.Type
	case graphql.SchemaMetaFieldDef.Name:
		return graphql.SchemaMetaFieldDef.Type
	case graphql.TypeMetaFieldDef.Name:
		return graphql.TypeMetaFieldDef.Type
	}
	var fields graphql.FieldDefinitionMap
	switch parent := parent.(type) {
	case *graphql.Object:
		fields = parent.Fields()
	case *graphql.Interface:
		fields = parent.Fields()
	}
	if definition := fields[field]; definition != nil {
		return definition.Type
	}
	return nil
}

// children merges what the copies select from their results.
func (c *conflictChecker) children(copies []fieldCopy) []mergedField {
	var scopes []scope
	for _, copied := range copies {
		if copied.field.SelectionSet != nil {
			parent, _ := graphql.GetNamed(copied.result).(graphql.Type)
			scopes = append(scopes, scope{parent, copied.field.SelectionSet})
		}
	}
	if len(scopes) == 0 {
		return nil
	}
	return c.merge(scopes)
}

// checkSameField checks that copies which can run on the same object ask for the same thing.
//
// Two different object types never apply together, but an interface or a union can apply with any object. So the copies
// on interfaces and unions join the group of every object type. Anything selected below them is walked again for each
// of those types, which is only cheap because the fields of our interfaces have nothing below them.
func (c *conflictChecker) checkSameField(selection []mergedField, path string) {
	for _, merged := range selection {
		fieldPath := path + merged.name
		for _, group := range groupsByObject(merged.copies) {
			first := group[0]
			different := slices.IndexFunc(group, func(other fieldCopy) bool { return c.call(other.field) != c.call(first.field) })
			if different < 0 {
				c.checkSameField(c.children(group), fieldPath+".")
				continue
			}
			other := group[different]
			reason := "they have differing arguments"
			if a, b := first.field.Name.Value, other.field.Name.Value; a != b {
				reason = fmt.Sprintf("%s and %s are different fields", a, b)
			}
			c.report(fieldPath, reason, first, other)
		}
	}
}

func groupsByObject(copies []fieldCopy) [][]fieldCopy {
	var shared []fieldCopy
	var objects []graphql.Type
	byObject := map[graphql.Type][]fieldCopy{}
	for _, copied := range copies {
		if _, isObject := copied.parent.(*graphql.Object); !isObject {
			shared = append(shared, copied)
			continue
		}
		if byObject[copied.parent] == nil {
			objects = append(objects, copied.parent)
		}
		byObject[copied.parent] = append(byObject[copied.parent], copied)
	}
	if len(objects) == 0 {
		return [][]fieldCopy{shared}
	}
	groups := make([][]fieldCopy, len(objects))
	for i, object := range objects {
		groups[i] = append(byObject[object], shared...)
	}
	return groups
}

// checkSameShape checks that every copy returns the same shape of value.
func (c *conflictChecker) checkSameShape(selection []mergedField, path string) {
	for _, merged := range selection {
		fieldPath := path + merged.name
		first := merged.copies[0]
		shape := resultShape(first.result)
		different := slices.IndexFunc(merged.copies, func(other fieldCopy) bool { return resultShape(other.result) != shape })
		if different < 0 {
			c.checkSameShape(c.children(merged.copies), fieldPath+".")
			continue
		}
		other := merged.copies[different]
		c.report(fieldPath, fmt.Sprintf("they return conflicting types %v and %v", first.result, other.result), first, other)
	}
}

// resultShape describes the parts of a type that must match: lists, non-null, and the name of a scalar or enum.
func resultShape(t graphql.Type) string {
	switch t := t.(type) {
	case *graphql.List:
		return "[" + resultShape(t.OfType) + "]"
	case *graphql.NonNull:
		return resultShape(t.OfType) + "!"
	case *graphql.Scalar, *graphql.Enum:
		return t.Name()
	default:
		return "{}"
	}
}

func (c *conflictChecker) report(path, reason string, first, other fieldCopy) {
	if c.reported[path] || len(c.errs) > maxErrors {
		return
	}
	c.reported[path] = true
	message := fmt.Sprintf(`Fields "%s" conflict because %s. Use different aliases on the fields to fetch both if this was intentional.`, path, reason)
	c.errs = append(c.errs, gqlerrors.FormatError(gqlerrors.NewError(message, []ast.Node{first.field, other.field}, "", nil, nil, nil)))
}

// call returns a field's name and arguments in a form that is equal for equal calls. It is worked out once for each
// place in the document.
func (c *conflictChecker) call(field *ast.Field) string {
	call, known := c.calls[field]
	if !known {
		var b strings.Builder
		b.WriteString(field.Name.Value)
		writeSorted(&b, "()", field.Arguments, func(argument *ast.Argument) (string, ast.Value) {
			return argument.Name.Value, argument.Value
		})
		call = b.String()
		c.calls[field] = call
	}
	return call
}

// writeSorted writes named values in name order, because their order in the document has no meaning.
func writeSorted[T any](b *strings.Builder, brackets string, items []T, parts func(T) (string, ast.Value)) {
	sorted := slices.Clone(items)
	slices.SortFunc(sorted, func(x, y T) int {
		xName, _ := parts(x)
		yName, _ := parts(y)
		return strings.Compare(xName, yName)
	})
	b.WriteByte(brackets[0])
	for _, item := range sorted {
		name, value := parts(item)
		b.WriteString(name)
		b.WriteByte(':')
		writeValue(b, value)
		b.WriteByte(',')
	}
	b.WriteByte(brackets[1])
}

func writeValue(b *strings.Builder, value ast.Value) {
	switch value := value.(type) {
	case *ast.ObjectValue:
		writeSorted(b, "{}", value.Fields, func(field *ast.ObjectField) (string, ast.Value) {
			return field.Name.Value, field.Value
		})
	case *ast.ListValue:
		b.WriteByte('[')
		for _, item := range value.Values {
			writeValue(b, item)
			b.WriteByte(',')
		}
		b.WriteByte(']')
	case *ast.Variable:
		b.WriteString("$" + value.Name.Value)
	case *ast.StringValue:
		b.WriteString(strconv.Quote(value.Value))
	case *ast.BooleanValue:
		b.WriteString(strconv.FormatBool(value.Value))
	case *ast.IntValue:
		b.WriteString(value.Value)
	case *ast.FloatValue:
		b.WriteString(value.Value)
	case *ast.EnumValue:
		b.WriteString(value.Value)
	}
}
