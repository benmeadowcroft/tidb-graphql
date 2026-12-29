package gqlvalidate

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/kinds"
	"github.com/graphql-go/graphql/language/visitor"
)

const maxSuggestions = 5

// fieldsOnCorrectTypeRule is graphql-go's rule with a faster search for similar names. A type can have a field for
// every table, so graphql-go's own search is slow.
func fieldsOnCorrectTypeRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	rule := graphql.FieldsOnCorrectTypeRule(ctx)
	return override(rule, kinds.Field, func(p visitor.VisitFuncParams, original visitor.VisitFunc) (string, any) {
		field, isField := p.Node.(*ast.Field)
		parent, isObject := ctx.ParentType().(*graphql.Object)
		if !isField || !isObject || parent == nil || ctx.FieldDef() != nil {
			return original(p)
		}
		message := graphql.UndefinedFieldMessage(field.Name.Value, parent.Name(), nil, similarNames(field.Name.Value, parent.Fields()))
		report(ctx, message, field)
		return visitor.ActionNoChange, nil
	})
}

// knownTypeNamesRule is graphql-go's rule with a faster search for similar names.
func knownTypeNamesRule(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
	rule := graphql.KnownTypeNamesRule(ctx)
	return override(rule, kinds.Named, func(p visitor.VisitFuncParams, original visitor.VisitFunc) (string, any) {
		named, ok := p.Node.(*ast.Named)
		if !ok || ctx.Schema().Type(named.Name.Value) != nil {
			return original(p)
		}
		message := fmt.Sprintf(`Unknown type "%v".`, named.Name.Value)
		if similar := similarNames(named.Name.Value, ctx.Schema().TypeMap()); len(similar) > 0 {
			message += fmt.Sprintf(" Did you mean %v?", quotedOrList(similar))
		}
		report(ctx, message, named)
		return visitor.ActionNoChange, nil
	})
}

// override replaces how a rule visits one kind of node.
func override(rule *graphql.ValidationRuleInstance, kind string, visit func(visitor.VisitFuncParams, visitor.VisitFunc) (string, any)) *graphql.ValidationRuleInstance {
	original := rule.VisitorOpts.KindFuncMap[kind].Kind
	rule.VisitorOpts.KindFuncMap[kind] = visitor.NamedVisitFuncs{
		Kind: func(p visitor.VisitFuncParams) (string, any) { return visit(p, original) },
	}
	return rule
}

func report(ctx *graphql.ValidationContext, message string, nodes ...ast.Node) {
	ctx.ReportError(gqlerrors.NewError(message, nodes, "", nil, nil, nil))
}

// similarNames returns the names in options that graphql-go would suggest for a misspelt one, closest first.
func similarNames[V any](name string, options map[string]V) []string {
	type match struct {
		name     string
		distance int
	}
	var matches []match
	var rows editRows
	for option := range options {
		limit := max(len(name)/2, len(option)/2, 1)
		if distance, ok := rows.distance(name, option, limit); ok {
			matches = append(matches, match{option, distance})
		}
	}
	slices.SortFunc(matches, func(a, b match) int {
		return cmp.Or(cmp.Compare(a.distance, b.distance), strings.Compare(a.name, b.name))
	})
	names := make([]string, len(matches))
	for i, m := range matches {
		names[i] = m.name
	}
	return names
}

// editRows holds two rows of an edit distance table, reused between names.
type editRows struct{ previous, current []int }

// distance counts the single-byte insertions, deletions and substitutions between two names. It reports false, without
// finishing, once there must be more than limit.
func (r *editRows) distance(a, b string, limit int) (int, bool) {
	if len(a)-len(b) > limit || len(b)-len(a) > limit {
		return 0, false
	}
	if len(r.previous) <= len(b) {
		r.previous, r.current = make([]int, len(b)+1), make([]int, len(b)+1)
	}
	for j := range len(b) + 1 {
		r.previous[j] = j
	}
	for i := range len(a) {
		r.current[0] = i + 1
		best := r.current[0]
		for j := range len(b) {
			substitute := r.previous[j]
			if a[i] != b[j] {
				substitute++
			}
			r.current[j+1] = min(r.previous[j+1]+1, r.current[j]+1, substitute)
			best = min(best, r.current[j+1])
		}
		if best > limit {
			return 0, false
		}
		r.previous, r.current = r.current, r.previous
	}
	return r.previous[len(b)], r.previous[len(b)] <= limit
}

// quotedOrList formats names the way graphql-go does: "A", "B", or "C".
func quotedOrList(names []string) string {
	names = names[:min(len(names), maxSuggestions)]
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = `"` + name + `"`
	}
	last := len(quoted) - 1
	switch len(quoted) {
	case 1:
		return quoted[0]
	case 2:
		return quoted[0] + " or " + quoted[1]
	default:
		return strings.Join(quoted[:last], ", ") + ", or " + quoted[last]
	}
}
