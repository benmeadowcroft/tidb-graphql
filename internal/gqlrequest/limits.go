package gqlrequest

import (
	"fmt"
	"math"
	"net/http"

	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/lexer"
	"github.com/graphql-go/graphql/language/source"
)

const (
	// DefaultMaxBodyBytes limits a request body, including its variables.
	DefaultMaxBodyBytes = 4 << 20
	// MaxQueryBytes is both the default limit on the query text and the highest one allowed.
	MaxQueryBytes = 256 << 10
	// DefaultMaxSelections limits the fields, inline fragments and spreads in a request.
	DefaultMaxSelections = 5000

	// maxNesting limits how many brackets can be open at once. The parser and the validation rules call themselves for
	// each level.
	maxNesting = 100

	// maxAliasBytes limits a name that a client makes up for a field, because it is repeated for each row returned. Names
	// in the schema aren't limited: some join several column names, and every field has to stay usable.
	maxAliasBytes = 256
)

// Limits bound the size of a request before it is parsed and validated.
type Limits struct {
	MaxQueryBytes int
	MaxSelections int
}

// DefaultLimits are the limits used when none are configured.
func DefaultLimits() Limits {
	return Limits{MaxQueryBytes: MaxQueryBytes, MaxSelections: DefaultMaxSelections}
}

func queryTooLarge(format string, args ...any) *Error {
	return &Error{Status: http.StatusUnprocessableEntity, Code: "QUERY_TOO_LARGE", Message: fmt.Sprintf(format, args...)}
}

// CheckText checks the length and nesting of a query. It must run before the query is parsed.
//
// It splits the text with the parser's own lexer, and not one of ours, so that they always agree on what is a bracket. A
// character or string the lexer can't read is returned as a syntax error, and the query must not be parsed, so that it is
// reported once.
func (l Limits) CheckText(query string) (tooLarge *Error, syntaxError error) {
	if len(query) > l.MaxQueryBytes {
		return queryTooLarge("the query is larger than the limit of %d bytes", l.MaxQueryBytes), nil
	}

	next := lexer.Lex(newSource(query))
	open := 0
	for {
		token, err := next(0)
		if err != nil {
			return nil, err
		}
		switch token.Kind {
		case lexer.EOF:
			return nil, nil
		case lexer.BRACE_L, lexer.BRACKET_L, lexer.PAREN_L:
			open++
			if open > maxNesting {
				return queryTooLarge("the query is nested more than %d levels deep", maxNesting), nil
			}
		case lexer.BRACE_R, lexer.BRACKET_R, lexer.PAREN_R:
			open = max(open-1, 0)
		}
	}
}

// newSource copies the query, because the lexer can change its input. The name appears in syntax errors.
func newSource(query string) *source.Source {
	return source.NewSource(&source.Source{Body: []byte(query), Name: "GraphQL request"})
}

// checkSelections limits the selections in a whole document, and the length of each alias. A fragment counts again
// everywhere it is used.
func (l Limits) checkSelections(doc *ast.Document, fragments map[string]*ast.FragmentDefinition) *Error {
	limit := min(l.MaxSelections, math.MaxInt/2-1) // so that adding two totals can't overflow
	counter := selectionCounter{fragments: fragments, totals: map[string]int{}, max: limit + 1}
	total := 0
	for _, definition := range doc.Definitions {
		switch definition := definition.(type) {
		case *ast.OperationDefinition:
			total = counter.add(total, counter.count(definition.SelectionSet))
		case *ast.FragmentDefinition:
			total = counter.add(total, counter.count(definition.SelectionSet))
		}
	}
	if total > limit {
		return queryTooLarge("the query has more than %d selections, counting each fragment everywhere it is used", limit)
	}
	if counter.longAlias {
		return queryTooLarge("the query has an alias longer than %d bytes", maxAliasBytes)
	}
	return nil
}

// selectionCounter works out each fragment's total once. Totals stop at max, so they can't overflow, but it still visits
// every selection.
type selectionCounter struct {
	fragments map[string]*ast.FragmentDefinition
	totals    map[string]int
	max       int
	longAlias bool
}

func (c *selectionCounter) add(a, b int) int {
	return min(a+b, c.max)
}

func (c *selectionCounter) count(set *ast.SelectionSet) int {
	if set == nil {
		return 0
	}
	total := 0
	for _, selection := range set.Selections {
		total = c.add(total, 1)
		switch selection := selection.(type) {
		case *ast.Field:
			if selection.Alias != nil && len(selection.Alias.Value) > maxAliasBytes {
				c.longAlias = true
			}
			total = c.add(total, c.count(selection.SelectionSet))
		case *ast.InlineFragment:
			total = c.add(total, c.count(selection.SelectionSet))
		case *ast.FragmentSpread:
			total = c.add(total, c.countFragment(selection))
		}
	}
	return total
}

func (c *selectionCounter) countFragment(spread *ast.FragmentSpread) int {
	if spread.Name == nil {
		return 0
	}
	name := spread.Name.Value
	total, known := c.totals[name]
	if !known {
		// A fragment that includes itself finds this zero. Validation rejects it.
		c.totals[name] = 0
		if fragment := c.fragments[name]; fragment != nil {
			total = c.count(fragment.SelectionSet)
		}
		c.totals[name] = total
	}
	return total
}
