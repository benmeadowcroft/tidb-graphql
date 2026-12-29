// Package gqlvalidate validates GraphQL documents. It uses graphql-go's rules, except for a few whose cost isn't
// bounded by the size of the document.
package gqlvalidate

import (
	"unicode/utf8"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/visitor"
)

const (
	maxErrors        = 100
	maxMessageLength = 2000

	tooManyErrors = "Too many validation errors, error limit reached. Validation aborted."
)

// rules are graphql.SpecifiedRules in the same order, with our own versions of nine of them and without
// OverlappingFieldsCanBeMergedRule, which checkConflicts replaces.
var rules = []graphql.ValidationRuleFn{
	argumentsOfCorrectTypeRule,
	defaultValuesOfCorrectTypeRule,
	fieldsOnCorrectTypeRule,
	graphql.FragmentsOnCompositeTypesRule,
	graphql.KnownArgumentNamesRule,
	graphql.KnownDirectivesRule,
	graphql.KnownFragmentNamesRule,
	knownTypeNamesRule,
	graphql.LoneAnonymousOperationRule,
	noFragmentCyclesRule,
	noUndefinedVariablesRule,
	noUnusedFragmentsRule,
	noUnusedVariablesRule,
	graphql.PossibleFragmentSpreadsRule,
	graphql.ProvidedNonNullArgumentsRule,
	graphql.ScalarLeafsRule,
	graphql.UniqueArgumentNamesRule,
	graphql.UniqueFragmentNamesRule,
	graphql.UniqueInputFieldNamesRule,
	graphql.UniqueOperationNamesRule,
	graphql.UniqueVariableNamesRule,
	graphql.VariablesAreInputTypesRule,
	variablesInAllowedPositionRule,
}

// Validate returns the errors in a document, or none if it is valid. Fields are only checked for conflicts once the
// other rules pass, because that check relies on every fragment existing and none including itself.
func Validate(schema *graphql.Schema, doc *ast.Document) []gqlerrors.FormattedError {
	errs := applyRules(schema, doc)
	if len(errs) == 0 {
		errs = checkConflicts(schema, doc)
	}
	if len(errs) > maxErrors {
		errs = append(errs[:maxErrors:maxErrors], gqlerrors.NewFormattedError(tooManyErrors))
	}
	return errs
}

// errorLimit stops the visit. The visitor can only be told to stop one rule at a time. A rule that can report many errors
// in one visit has to check the limit itself.
type errorLimit struct{ errs []gqlerrors.FormattedError }

func applyRules(schema *graphql.Schema, doc *ast.Document) (errs []gqlerrors.FormattedError) {
	defer func() {
		if r := recover(); r != nil {
			limit, ok := r.(errorLimit)
			if !ok {
				panic(r)
			}
			errs = limit.errs
		}
	}()

	// This runs after the other rules at each node.
	stopAtLimit := func(ctx *graphql.ValidationContext) *graphql.ValidationRuleInstance {
		check := func(visitor.VisitFuncParams) (string, any) {
			if atErrorLimit(ctx) {
				panic(errorLimit{ctx.Errors()})
			}
			return visitor.ActionNoChange, nil
		}
		return &graphql.ValidationRuleInstance{VisitorOpts: &visitor.VisitorOptions{Enter: check, Leave: check}}
	}
	return graphql.ValidateDocument(schema, doc, append(rules[:len(rules):len(rules)], stopAtLimit)).Errors
}

// TrimMessages cuts very long error messages, which can repeat large parts of the request.
func TrimMessages(errs []gqlerrors.FormattedError) {
	for i, err := range errs {
		if utf8.RuneCountInString(err.Message) > maxMessageLength {
			errs[i].Message = string([]rune(err.Message)[:maxMessageLength-1]) + "…"
		}
	}
}
