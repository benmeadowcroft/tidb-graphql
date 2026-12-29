package gqlhandler

import (
	"context"
	"encoding/json"
	"net/http"

	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/gqlvalidate"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
)

// responseWriter sends the one response to a request, and remembers whether it had errors. Every GraphQL response goes
// through it.
type responseWriter struct {
	http.ResponseWriter
	resultType, refusalType string
	hasErrors               bool
}

// refuse answers a request that breaks one of our own rules.
func (w *responseWriter) refuse(err *gqlrequest.Error) {
	if err.Allow != "" {
		w.Header().Set("Allow", err.Allow)
	}
	w.hasErrors = true
	w.send(err.Status, w.refusalType, err.Body())
}

// invalid answers a request with an invalid query. There is no data, because that would mean that the query ran.
func (w *responseWriter) invalid(status int, errs []gqlerrors.FormattedError) {
	w.hasErrors = true
	gqlvalidate.TrimMessages(errs)
	w.send(status, w.refusalType, struct {
		Errors []gqlerrors.FormattedError `json:"errors"`
	}{errs})
}

// result answers a request that was given to graphql-go to run.
func (w *responseWriter) result(ctx context.Context, result *graphql.Result) {
	if neverRan(ctx, result) {
		w.invalid(http.StatusUnprocessableEntity, result.Errors)
		return
	}
	w.hasErrors = result.HasErrors()
	gqlvalidate.TrimMessages(result.Errors)
	w.send(http.StatusOK, w.resultType, result)
}

// neverRan reports whether graphql-go refused an operation before it ran any field, because it can't tell which one to
// run, the document has a definition that can't be run, a variable has the wrong value or the schema has no such kind
// of operation. It then returns a single error that has no path.
//
// It also returns no data when a non-null field fails, but the errors of fields have a path. That relies on no resolver
// returning graphql-go's own error type, and on the schema having no extensions. It is never true if there is data. A
// request that is cancelled has the same kind of error, but might have run.
func neverRan(ctx context.Context, result *graphql.Result) bool {
	return result.Data == nil && ctx.Err() == nil && len(result.Errors) == 1 && len(result.Errors[0].Path) == 0
}

func (w *responseWriter) send(status int, mediaType string, response any) {
	body, err := json.MarshalIndent(response, "", "\t")
	if err != nil {
		w.hasErrors = true
		http.Error(w, "failed to encode the response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", mediaType+"; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
