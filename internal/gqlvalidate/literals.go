package gqlvalidate

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/kinds"
	"github.com/graphql-go/graphql/language/visitor"
)

// The two rules here accept the same values as graphql-go's rules of the same names, and give the same errors.
// graphql-go's print the whole value and list everything that is wrong with it. These stop once there is more text than
// TrimMessages keeps.

func argumentsOfCorrectTypeRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	return override(graphql.ArgumentsOfCorrectTypeRule(ctx), kinds.Argument, func(p visitor.VisitFuncParams, _ visitor.VisitFunc) (string, any) {
		argument, ok := p.Node.(*ast.Argument)
		if definition := ctx.Argument(); ok && definition != nil {
			if problems := literalProblems(definition.Type, argument.Value); problems != "" {
				message := fmt.Sprintf(`Argument "%v" has invalid value %v.%v`, argument.Name.Value, printStart(argument.Value), problems)
				report(ctx, message, argument.Value)
			}
		}
		return visitor.ActionSkip, nil
	})
}

func defaultValuesOfCorrectTypeRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	return override(graphql.DefaultValuesOfCorrectTypeRule(ctx), kinds.VariableDefinition, func(p visitor.VisitFuncParams, _ visitor.VisitFunc) (string, any) {
		definition, ok := p.Node.(*ast.VariableDefinition)
		if !ok || definition.DefaultValue == nil {
			return visitor.ActionSkip, nil
		}
		name, value, inputType := definition.Variable.Name.Value, definition.DefaultValue, ctx.InputType()
		if required, ok := inputType.(*graphql.NonNull); ok {
			report(ctx, fmt.Sprintf(`Variable "$%v" of type "%v" is required and will not use the default value. Perhaps you meant to use type "%v".`,
				name, required, required.OfType), value)
		}
		if problems := literalProblems(inputType, value); problems != "" {
			report(ctx, fmt.Sprintf(`Variable "$%v" has invalid default value: %v.%v`, name, printStart(value), problems), value)
		}
		return visitor.ActionSkip, nil
	})
}

// maxText is at least as many bytes as TrimMessages keeps, as a character is at most four.
const maxText = 4 * maxMessageLength

// printStart prints a value as graphql-go does, or at least as much of the start of it as TrimMessages keeps.
func printStart(value ast.Value) string {
	var b strings.Builder
	writeStart(&b, value)
	return b.String()
}

func writeStart(b *strings.Builder, value ast.Value) {
	switch value := value.(type) {
	case *ast.ListValue:
		b.WriteString("[")
		for i, item := range value.Values {
			if b.Len() > maxText {
				return
			}
			if i > 0 {
				b.WriteString(", ")
			}
			writeStart(b, item)
		}
		b.WriteString("]")
	case *ast.ObjectValue:
		b.WriteString("{")
		for i, field := range value.Fields {
			if b.Len() > maxText {
				return
			}
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(field.Name.Value + ": ")
			writeStart(b, field.Value)
		}
		b.WriteString("}")
	case *ast.StringValue:
		b.WriteString(strconv.Quote(value.Value))
	case *ast.Variable:
		b.WriteString("$" + value.Name.Value)
	default:
		fmt.Fprint(b, value.GetValue())
	}
}

// literalProblems says what is wrong with a value written into a query, one problem to a line, or is empty if the type
// accepts it. Variables are accepted, because another rule checks those.
func literalProblems(inputType graphql.Input, value ast.Value) string {
	c := literalChecker{}
	c.check(inputType, value)
	return c.problems.String()
}

type literalChecker struct {
	problems strings.Builder
	count    int
	path     []literalStep
}

// literalStep is an input field, or an element of a list if the name is empty.
type literalStep struct {
	field string
	// before is how many problems there were before this element.
	before int
}

func (c *literalChecker) add(format string, args ...any) {
	c.problems.WriteString("\n")
	for _, step := range c.path {
		if step.field != "" {
			fmt.Fprintf(&c.problems, `In field "%v": `, step.field)
		} else {
			// graphql-go gives the number of the problem within the element, and not the position of the element.
			fmt.Fprintf(&c.problems, "In element #%v: ", c.count-step.before+1)
		}
	}
	fmt.Fprintf(&c.problems, format, args...)
	c.count++
}

func (c *literalChecker) checkAt(step literalStep, inputType graphql.Input, value ast.Value) {
	c.path = append(c.path, step)
	c.check(inputType, value)
	c.path = c.path[:len(c.path)-1]
}

func (c *literalChecker) check(inputType graphql.Input, value ast.Value) {
	// There is already a problem, so the rest can't change whether the value is valid.
	if c.problems.Len() > maxText {
		return
	}

	if required, ok := inputType.(*graphql.NonNull); ok {
		if err := required.Error(); err != nil {
			c.add("%s", err.Error())
			return
		}
		if value == nil {
			if name := required.OfType.Name(); name != "" {
				c.add(`Expected "%v!", found null.`, name)
			} else {
				c.add("Expected non-null value, found null.")
			}
			return
		}
		optional, _ := required.OfType.(graphql.Input)
		c.check(optional, value)
		return
	}
	if value == nil || value.GetKind() == kinds.Variable {
		return
	}

	switch inputType := inputType.(type) {
	case *graphql.List:
		itemType, _ := inputType.OfType.(graphql.Input)
		list, ok := value.(*ast.ListValue)
		if !ok { // which counts as a list of one
			c.check(itemType, value)
			return
		}
		for _, item := range list.Values {
			c.checkAt(literalStep{before: c.count}, itemType, item)
		}
	case *graphql.InputObject:
		c.checkObject(inputType, value)
	case *graphql.Scalar:
		if isNullish(inputType.ParseLiteral(value)) {
			c.add(`Expected type "%v", found %v.`, inputType.Name(), printStart(value))
		}
	case *graphql.Enum:
		if isNullish(inputType.ParseLiteral(value)) {
			c.add(`Expected type "%v", found %v.`, inputType.Name(), printStart(value))
		}
	}
}

func (c *literalChecker) checkObject(inputType *graphql.InputObject, value ast.Value) {
	object, ok := value.(*ast.ObjectValue)
	if !ok {
		c.add(`Expected "%v", found not an object.`, inputType.Name())
		return
	}

	fields := inputType.Fields()
	given := make(map[string]*ast.ObjectField, len(object.Fields))
	for _, field := range object.Fields {
		given[field.Name.Value] = field
		if fields[field.Name.Value] == nil && c.problems.Len() <= maxText {
			c.path = append(c.path, literalStep{field: field.Name.Value})
			c.add("Unknown field.")
			c.path = c.path[:len(c.path)-1]
		}
	}
	for _, field := range object.Fields {
		// If a field is given twice, which another rule reports, only the last counts.
		if definition := fields[field.Name.Value]; definition != nil && given[field.Name.Value] == field {
			c.checkAt(literalStep{field: field.Name.Value}, definition.Type, field.Value)
		}
	}
	var missing []string
	for name, definition := range fields {
		if _, required := definition.Type.(*graphql.NonNull); required && given[name] == nil {
			missing = append(missing, name)
		}
	}
	slices.Sort(missing)
	for _, name := range missing {
		c.checkAt(literalStep{field: name}, fields[name].Type, nil)
	}
}

// isNullish is whether graphql-go treats the result of ParseLiteral as a value it couldn't read.
func isNullish(result any) bool {
	value := reflect.ValueOf(result)
	if value.Kind() == reflect.Pointer {
		value = value.Elem()
	}
	return !value.IsValid() || value.CanFloat() && math.IsNaN(value.Float())
}
