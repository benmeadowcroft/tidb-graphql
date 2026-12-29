package gqlvalidate

import (
	"sort"

	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/location"
)

// Locator turns the positions in errors into lines and columns.
//
// The query is parsed without keeping its text, so graphql-go sees one long line and puts every error on line 1. That
// leaves the position as the column.
type Locator struct {
	breaks []lineBreak
}

type lineBreak struct{ start, end int }

// NewLocator finds the line breaks in a query: \n, \r and \r\n.
func NewLocator(query string) Locator {
	var breaks []lineBreak
	for i := 0; i < len(query); i++ {
		switch {
		case query[i] == '\r' && i+1 < len(query) && query[i+1] == '\n':
			breaks = append(breaks, lineBreak{i, i + 2})
			i++
		case query[i] == '\r' || query[i] == '\n':
			breaks = append(breaks, lineBreak{i, i + 1})
		}
	}
	return Locator{breaks}
}

// Fix corrects the locations of errors from validating or running a document. Use it once for each error.
func (l Locator) Fix(errs []gqlerrors.FormattedError) {
	for i, err := range errs {
		if len(err.Locations) == 0 {
			continue
		}
		// Errors can share a list of locations, so make a new one.
		fixed := make([]location.SourceLocation, len(err.Locations))
		for j, loc := range err.Locations {
			fixed[j] = l.locate(loc.Column - 1)
		}
		errs[i].Locations = fixed
	}
}

func (l Locator) locate(position int) location.SourceLocation {
	before := sort.Search(len(l.breaks), func(i int) bool { return l.breaks[i].start >= position })
	lineStart := 0
	if before > 0 {
		lineStart = l.breaks[before-1].end
	}
	return location.SourceLocation{Line: before + 1, Column: position - lineStart + 1}
}
