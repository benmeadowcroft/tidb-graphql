package gqlvalidate

import (
	"fmt"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/kinds"
	"github.com/graphql-go/graphql/language/visitor"
)

// The rules here give the same errors as graphql-go's rules of the same names, but stop at the error limit.

func noFragmentCyclesRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	visited := map[string]bool{}
	var path []*ast.FragmentSpread
	pathIndex := map[string]int{}

	var follow func(fragment *ast.FragmentDefinition)
	follow = func(fragment *ast.FragmentDefinition) {
		name := fragment.Name.Value
		visited[name] = true
		pathIndex[name] = len(path)
		defer delete(pathIndex, name)

		for _, spread := range ctx.FragmentSpreads(fragment.SelectionSet) {
			if atErrorLimit(ctx) {
				return
			}
			spreadName := spread.Name.Value
			if start, ok := pathIndex[spreadName]; ok {
				var via []string
				var nodes []ast.Node
				for _, step := range path[start:] {
					via = append(via, step.Name.Value)
					nodes = append(nodes, step)
				}
				report(ctx, graphql.CycleErrorMessage(spreadName, via), append(nodes, spread)...)
				continue
			}
			if next := ctx.Fragment(spreadName); next != nil && !visited[spreadName] {
				path = append(path, spread)
				follow(next)
				path = path[:len(path)-1]
			}
		}
	}

	return override(graphql.NoFragmentCyclesRule(ctx), kinds.FragmentDefinition, func(p visitor.VisitFuncParams, _ visitor.VisitFunc) (string, any) {
		if fragment, ok := p.Node.(*ast.FragmentDefinition); ok && !visited[fragment.Name.Value] {
			follow(fragment)
		}
		return visitor.ActionSkip, nil
	})
}

func noUnusedFragmentsRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	check := func(doc *ast.Document) {
		used := map[string]bool{}
		for _, definition := range doc.Definitions {
			if operation, ok := definition.(*ast.OperationDefinition); ok {
				for _, fragment := range ctx.RecursivelyReferencedFragments(operation) {
					used[fragment.Name.Value] = true
				}
			}
		}
		for _, definition := range doc.Definitions {
			if atErrorLimit(ctx) {
				return
			}
			if fragment, ok := definition.(*ast.FragmentDefinition); ok && !used[fragment.Name.Value] {
				report(ctx, fmt.Sprintf(`Fragment "%v" is never used.`, fragment.Name.Value), fragment)
			}
		}
	}
	return &graphql.ValidationRuleInstance{VisitorOpts: &visitor.VisitorOptions{
		KindFuncMap: map[string]visitor.NamedVisitFuncs{
			kinds.Document: {Leave: func(p visitor.VisitFuncParams) (string, any) {
				if doc, ok := p.Node.(*ast.Document); ok {
					check(doc)
				}
				return visitor.ActionNoChange, nil
			}},
		},
	}}
}
