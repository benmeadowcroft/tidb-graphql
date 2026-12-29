package gqlrequest

import (
	"fmt"
	"time"

	"tidb-graphql/internal/asof"

	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
)

// Analysis stores parsed and derived GraphQL request metadata.
type Analysis struct {
	Envelope               Envelope
	RequestedOperationName string

	Document  *ast.Document
	Fragments map[string]*ast.FragmentDefinition
	Operation *ast.OperationDefinition

	OperationName string
	OperationType string

	FieldCount     int
	SelectionDepth int
	VariableCount  int

	OperationHash  string
	ValidationTime time.Time

	// Rejected is set when the request must be refused with this error.
	Rejected *Error
	// ParseError is a syntax error.
	ParseError error
	// SelectionError means the request doesn't say which operation to run, or names one that doesn't exist. It is reported
	// after any validation errors.
	SelectionError error
	HashError      error
}

// AnalyzeEnvelope checks the size of a request, parses it, picks the operation to run and checks its @asOf. It stops
// at the first problem.
func AnalyzeEnvelope(env Envelope, limits Limits) *Analysis {
	analysis := &Analysis{
		Envelope:               env,
		RequestedOperationName: env.OperationName,
		Fragments:              map[string]*ast.FragmentDefinition{},
	}

	if env.Query == "" {
		analysis.Rejected = invalid("the request must have a query")
		return analysis
	}
	analysis.Rejected, analysis.ParseError = limits.CheckText(env.Query)
	if analysis.Rejected != nil || analysis.ParseError != nil {
		return analysis
	}

	doc, err := parser.Parse(parser.ParseParams{
		Source: newSource(env.Query),
		// The locations of errors are worked out by gqlvalidate.Locator, which has its own copy of the text.
		Options: parser.ParseOptions{NoSource: true},
	})
	if err != nil {
		analysis.ParseError = err
		return analysis
	}

	analysis.Document = doc
	analysis.Fragments = buildFragmentMap(doc)

	if analysis.Rejected = limits.checkSelections(doc, analysis.Fragments); analysis.Rejected != nil {
		return analysis
	}

	op, selectionErr := selectOperation(doc, env.OperationName)
	if selectionErr != nil {
		analysis.SelectionError = selectionErr
		return analysis
	}

	analysis.Operation = op
	analysis.OperationName = effectiveOperationName(op)
	analysis.OperationType = string(op.Operation)
	analysis.VariableCount = len(op.VariableDefinitions)
	analysis.ValidationTime = time.Now().UTC()

	fields, depth := countFieldsAndDepth(op.SelectionSet, analysis.Fragments, 1, map[string]bool{})
	analysis.FieldCount = fields
	analysis.SelectionDepth = depth
	analysis.OperationHash, analysis.HashError = operationHash(env.Query, doc, op, analysis.Fragments)

	variables, err := env.exactVariables()
	if err == nil {
		err = asof.ValidateOperation(op, analysis.Fragments, variables, analysis.ValidationTime)
	}
	if err != nil {
		analysis.Rejected = invalid(err.Error())
	}
	return analysis
}

func buildFragmentMap(doc *ast.Document) map[string]*ast.FragmentDefinition {
	fragments := map[string]*ast.FragmentDefinition{}
	if doc == nil {
		return fragments
	}
	for _, def := range doc.Definitions {
		fragment, ok := def.(*ast.FragmentDefinition)
		if !ok || fragment == nil || fragment.Name == nil || fragment.Name.Value == "" {
			continue
		}
		fragments[fragment.Name.Value] = fragment
	}
	return fragments
}

func selectOperation(doc *ast.Document, operationName string) (*ast.OperationDefinition, error) {
	if doc == nil {
		return nil, fmt.Errorf("document is nil")
	}

	operations := make([]*ast.OperationDefinition, 0)
	for _, def := range doc.Definitions {
		op, ok := def.(*ast.OperationDefinition)
		if ok && op != nil {
			operations = append(operations, op)
		}
	}

	if operationName != "" {
		for _, op := range operations {
			if op.Name != nil && op.Name.Value == operationName {
				return op, nil
			}
		}
		return nil, fmt.Errorf("unknown operation named %q", operationName)
	}

	if len(operations) == 1 {
		return operations[0], nil
	}
	if len(operations) == 0 {
		return nil, fmt.Errorf("request does not include an operation")
	}
	return nil, fmt.Errorf("operationName is required when request has multiple operations")
}

func countFieldsAndDepth(selectionSet *ast.SelectionSet, fragments map[string]*ast.FragmentDefinition, currentDepth int, visited map[string]bool) (fields, maxDepth int) {
	if selectionSet == nil {
		return 0, currentDepth - 1
	}

	maxDepth = currentDepth
	for _, selection := range selectionSet.Selections {
		switch sel := selection.(type) {
		case *ast.Field:
			fields++
			if sel.SelectionSet != nil {
				nestedFields, nestedDepth := countFieldsAndDepth(sel.SelectionSet, fragments, currentDepth+1, visited)
				fields += nestedFields
				if nestedDepth > maxDepth {
					maxDepth = nestedDepth
				}
			}
		case *ast.InlineFragment:
			nestedFields, nestedDepth := countFieldsAndDepth(sel.SelectionSet, fragments, currentDepth, visited)
			fields += nestedFields
			if nestedDepth > maxDepth {
				maxDepth = nestedDepth
			}
		case *ast.FragmentSpread:
			name := ""
			if sel.Name != nil {
				name = sel.Name.Value
			}
			if name == "" || visited[name] {
				continue
			}
			visited[name] = true
			if fragment, ok := fragments[name]; ok && fragment != nil {
				nestedFields, nestedDepth := countFieldsAndDepth(fragment.SelectionSet, fragments, currentDepth, visited)
				fields += nestedFields
				if nestedDepth > maxDepth {
					maxDepth = nestedDepth
				}
			}
		}
	}

	return fields, maxDepth
}
