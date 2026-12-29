package gqlvalidate

import (
	"fmt"
	"slices"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/kinds"
	"github.com/graphql-go/graphql/language/visitor"
)

// The rules here give the same errors as graphql-go's rules of the same names. graphql-go's check a whole operation in one
// visit, so the error limit can't stop them part way, and they go through every variable in a fragment again for each
// operation that uses it.

func atErrorLimit(ctx *graphql.ValidationContext) bool {
	return len(ctx.Errors()) > maxErrors
}

// onOperation is a rule that runs once for each operation, after everything in it has been visited.
func onOperation(check func(*ast.OperationDefinition)) *graphql.ValidationRuleInstance {
	return &graphql.ValidationRuleInstance{VisitorOpts: &visitor.VisitorOptions{
		KindFuncMap: map[string]visitor.NamedVisitFuncs{
			kinds.OperationDefinition: {Leave: func(p visitor.VisitFuncParams) (string, any) {
				if operation, ok := p.Node.(*ast.OperationDefinition); ok {
					check(operation)
				}
				return visitor.ActionNoChange, nil
			}},
		},
	}}
}

func operationName(operation *ast.OperationDefinition) string {
	if operation.Name == nil {
		return ""
	}
	return operation.Name.Value
}

// variableUses lists where an operation or fragment uses variables, without the fragments it includes.
type variableUses struct {
	all []*graphql.VariableUsage
	// distinct has the first use of each variable as each type.
	distinct []*graphql.VariableUsage
}

type variableIndex struct {
	ctx  *graphql.ValidationContext
	uses map[graphql.HasSelectionSet]variableUses
}

func newVariableIndex(ctx *graphql.ValidationContext) *variableIndex {
	return &variableIndex{ctx: ctx, uses: map[graphql.HasSelectionSet]variableUses{}}
}

// forOperation returns the uses in an operation, then in each fragment it includes.
func (x *variableIndex) forOperation(operation *ast.OperationDefinition) []variableUses {
	result := []variableUses{x.in(operation)}
	for _, fragment := range x.ctx.RecursivelyReferencedFragments(operation) {
		result = append(result, x.in(fragment))
	}
	return result
}

func (x *variableIndex) in(node graphql.HasSelectionSet) variableUses {
	if uses, ok := x.uses[node]; ok {
		return uses
	}
	type use struct {
		name      string
		inputType graphql.Input
	}
	uses := variableUses{all: x.ctx.VariableUsages(node)}
	seen := map[use]bool{}
	for _, usage := range uses.all {
		key := use{usage.Node.Name.Value, usage.Type}
		if !seen[key] {
			seen[key] = true
			uses.distinct = append(uses.distinct, usage)
		}
	}
	x.uses[node] = uses
	return uses
}

// reportBad reports every bad use in an operation, up to the error limit. Whether a use is bad must depend only on its
// name and type, so that nothing more is looked at when the distinct ones are fine.
func (x *variableIndex) reportBad(operation *ast.OperationDefinition, bad func(*graphql.VariableUsage) bool, report func(*graphql.VariableUsage)) {
	for _, uses := range x.forOperation(operation) {
		if !slices.ContainsFunc(uses.distinct, bad) {
			continue
		}
		for _, usage := range uses.all {
			if !bad(usage) {
				continue
			}
			if atErrorLimit(x.ctx) {
				return
			}
			report(usage)
		}
	}
}

func noUndefinedVariablesRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	index := newVariableIndex(ctx)
	return onOperation(func(operation *ast.OperationDefinition) {
		defined := map[string]bool{}
		for _, definition := range operation.VariableDefinitions {
			defined[definition.Variable.Name.Value] = true
		}
		undefined := func(usage *graphql.VariableUsage) bool { return !defined[usage.Node.Name.Value] }
		index.reportBad(operation, undefined, func(usage *graphql.VariableUsage) {
			report(ctx, graphql.UndefinedVarMessage(usage.Node.Name.Value, operationName(operation)), usage.Node, operation)
		})
	})
}

func noUnusedVariablesRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	index := newVariableIndex(ctx)
	return onOperation(func(operation *ast.OperationDefinition) {
		if len(operation.VariableDefinitions) == 0 {
			return
		}
		used := map[string]bool{}
		for _, uses := range index.forOperation(operation) {
			for _, usage := range uses.distinct {
				used[usage.Node.Name.Value] = true
			}
		}
		for _, definition := range operation.VariableDefinitions {
			if atErrorLimit(ctx) {
				return
			}
			if name := definition.Variable.Name.Value; !used[name] {
				report(ctx, graphql.UnusedVariableMessage(name, operationName(operation)), definition)
			}
		}
	})
}

func variablesInAllowedPositionRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	type variable struct {
		definition *ast.VariableDefinition
		declared   graphql.Type
	}
	index := newVariableIndex(ctx)
	return onOperation(func(operation *ast.OperationDefinition) {
		variables := map[string]variable{}
		for _, definition := range operation.VariableDefinitions {
			variables[definition.Variable.Name.Value] = variable{definition, declaredType(ctx.Schema(), definition.Type)}
		}
		misplaced := func(usage *graphql.VariableUsage) bool {
			v := variables[usage.Node.Name.Value]
			if v.declared == nil || usage.Type == nil {
				return false
			}
			effective := v.declared
			if _, required := effective.(*graphql.NonNull); !required && v.definition.DefaultValue != nil {
				effective = graphql.NewNonNull(effective)
			}
			return !fitsInputType(effective, usage.Type)
		}
		index.reportBad(operation, misplaced, func(usage *graphql.VariableUsage) {
			name := usage.Node.Name.Value
			v := variables[name]
			message := fmt.Sprintf(`Variable "$%v" of type "%v" used in position expecting type "%v".`, name, v.declared, usage.Type)
			report(ctx, message, v.definition, usage.Node)
		})
	})
}

// declaredType is the type a variable is declared with, or nil if the schema has no type of that name.
func declaredType(schema *graphql.Schema, declared ast.Type) graphql.Type {
	switch declared := declared.(type) {
	case *ast.List:
		return graphql.NewList(declaredType(schema, declared.Type))
	case *ast.NonNull:
		return graphql.NewNonNull(declaredType(schema, declared.Type))
	case *ast.Named:
		return schema.Type(declared.Name.Value)
	default:
		return nil
	}
}

// fitsInputType is whether a variable of one type can be used where another is expected. A required value fits where an
// optional one is expected, but not the other way round.
func fitsInputType(variable, expected graphql.Type) bool {
	if variable == expected {
		return true
	}
	variableNonNull, variableRequired := variable.(*graphql.NonNull)
	if expected, ok := expected.(*graphql.NonNull); ok {
		return variableRequired && fitsInputType(variableNonNull.OfType, expected.OfType)
	}
	if variableRequired {
		return fitsInputType(variableNonNull.OfType, expected)
	}
	variableList, variableIsList := variable.(*graphql.List)
	expectedList, expectedIsList := expected.(*graphql.List)
	return variableIsList && expectedIsList && fitsInputType(variableList.OfType, expectedList.OfType)
}
