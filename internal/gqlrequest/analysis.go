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

	analysis.FieldCount, analysis.SelectionDepth = countFieldsAndDepth(op.SelectionSet, analysis.Fragments)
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

// countFieldsAndDepth describes the shape of an operation for traces. The limits count separately. Each fragment's fields
// count once, however often it is used, and its depth counts everywhere it is used.
//
// It runs before validation, so its cost must stay proportional to the size of the document.
func countFieldsAndDepth(selectionSet *ast.SelectionSet, fragments map[string]*ast.FragmentDefinition) (fields, depth int) {
	counter := shapeCounter{fragments: fragments, depths: map[string]int{}}
	return counter.count(selectionSet)
}

// shapeCounter walks each fragment once, and remembers how deep it is.
type shapeCounter struct {
	fragments map[string]*ast.FragmentDefinition
	depths    map[string]int
}

func (c *shapeCounter) count(set *ast.SelectionSet) (fields, depth int) {
	if set == nil {
		return 0, 0
	}
	depth = 1
	for _, selection := range set.Selections {
		var innerFields, innerDepth int
		switch selection := selection.(type) {
		case *ast.Field:
			innerFields, innerDepth = c.count(selection.SelectionSet)
			innerFields++
			innerDepth++
		case *ast.InlineFragment:
			innerFields, innerDepth = c.count(selection.SelectionSet)
		case *ast.FragmentSpread:
			innerFields, innerDepth = c.countFragment(selection)
		}
		fields += innerFields
		depth = max(depth, innerDepth)
	}
	return fields, depth
}

// countFragment returns no fields for a fragment that has already been counted.
func (c *shapeCounter) countFragment(spread *ast.FragmentSpread) (fields, depth int) {
	if spread.Name == nil {
		return 0, 0
	}
	name := spread.Name.Value
	if depth, known := c.depths[name]; known {
		return 0, depth
	}
	// A fragment that includes itself finds this zero. Validation rejects it.
	c.depths[name] = 0
	if fragment := c.fragments[name]; fragment != nil {
		fields, depth = c.count(fragment.SelectionSet)
	}
	c.depths[name] = depth
	return fields, depth
}
