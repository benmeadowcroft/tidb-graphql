package gqlrequest

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/lexer"
	"github.com/graphql-go/graphql/language/source"
)

const anonymousOperationName = "<anonymous>"

// operationHash identifies an operation in logs and traces. It covers the
// tokens of the operation and of every fragment it uses, so formatting,
// comments and unrelated definitions don't affect it.
//
// Its cost must stay proportional to the size of the document.
func operationHash(query string, doc *ast.Document, op *ast.OperationDefinition, fragments map[string]*ast.FragmentDefinition) (string, error) {
	if op == nil {
		return "", fmt.Errorf("operation is nil")
	}

	used, err := referencedFragments(op.SelectionSet, fragments)
	if err != nil {
		return "", err
	}
	digests, err := hashDefinitions(query, doc)
	if err != nil {
		return "", err
	}

	// Each digest has the same length, so the combined input is unambiguous.
	combined := sha256.New()
	combined.Write(digests[op])
	for _, fragment := range used {
		combined.Write(digests[fragment])
	}
	return hex.EncodeToString(combined.Sum(nil)), nil
}

// hashDefinitions lexes the document once and hashes the tokens of each
// definition. Tokens and definitions are both in source order, so each token is
// hashed as it is read and doesn't need to be kept.
func hashDefinitions(query string, doc *ast.Document) (map[ast.Node][]byte, error) {
	if doc == nil {
		return nil, fmt.Errorf("document is nil")
	}

	// The lexer can modify its input while decoding block strings, so it gets its
	// own copy rather than the bytes the parser used.
	next := lexer.Lex(source.NewSource(&source.Source{Body: []byte(query), Name: "graphql"}))

	digests := make(map[ast.Node][]byte, len(doc.Definitions))
	hash := sha256.New()
	var buf []byte

	token, err := next(0)
	for _, definition := range doc.Definitions {
		loc := definition.GetLoc()
		if loc == nil {
			return nil, fmt.Errorf("definition has no source location")
		}
		hash.Reset()
		for first := true; err == nil && token.Kind != lexer.EOF && token.Start < loc.End; first = false {
			current := token
			token, err = next(0)

			// "query { ... }" and "{ ... }" are the same operation. Only a definition's
			// first token can be this keyword; later ones are names.
			if first && err == nil && current.Kind == lexer.NAME && current.Value == lexer.QUERY && token.Kind == lexer.BRACE_L {
				continue
			}
			buf = appendToken(buf[:0], current)
			hash.Write(buf)
		}
		if err != nil {
			return nil, err
		}
		digests[definition] = hash.Sum(nil)
	}
	return digests, nil
}

// appendToken encodes one token. The length keeps different token sequences from
// producing the same bytes.
func appendToken(buf []byte, token lexer.Token) []byte {
	kind := token.Kind
	if kind == lexer.BLOCK_STRING {
		kind = lexer.STRING
	}
	buf = strconv.AppendInt(buf, int64(kind), 10)
	buf = append(buf, ':')
	buf = strconv.AppendInt(buf, int64(len(token.Value)), 10)
	buf = append(buf, ':')
	buf = append(buf, token.Value...)
	return append(buf, '|')
}

// referencedFragments returns the fragments a selection set uses, directly or
// through other fragments, in the order they are first reached.
func referencedFragments(root *ast.SelectionSet, fragments map[string]*ast.FragmentDefinition) ([]*ast.FragmentDefinition, error) {
	var used []*ast.FragmentDefinition
	visited := map[string]bool{}

	var visit func(*ast.SelectionSet) error
	visit = func(selectionSet *ast.SelectionSet) error {
		if selectionSet == nil {
			return nil
		}
		for _, selection := range selectionSet.Selections {
			var err error
			switch sel := selection.(type) {
			case *ast.Field:
				err = visit(sel.SelectionSet)
			case *ast.InlineFragment:
				err = visit(sel.SelectionSet)
			case *ast.FragmentSpread:
				if sel.Name == nil || visited[sel.Name.Value] {
					continue
				}
				name := sel.Name.Value
				visited[name] = true
				fragment := fragments[name]
				if fragment == nil {
					return fmt.Errorf("fragment %q not found", name)
				}
				used = append(used, fragment)
				err = visit(fragment.SelectionSet)
			}
			if err != nil {
				return err
			}
		}
		return nil
	}

	if err := visit(root); err != nil {
		return nil, err
	}
	return used, nil
}

func effectiveOperationName(op *ast.OperationDefinition) string {
	if op == nil || op.Name == nil || op.Name.Value == "" {
		return anonymousOperationName
	}
	return op.Name.Value
}
