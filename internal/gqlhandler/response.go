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

// answer is a response that hasn't been sent.
type answer struct {
	status    int
	mediaType string
	body      any
	hasErrors bool
}

// refuse answers a request that breaks one of our own rules.
func (w *responseWriter) refuse(err *gqlrequest.Error) {
	if err.Allow != "" {
		w.Header().Set("Allow", err.Allow)
	}
	w.send(answer{err.Status, w.refusalType, err.Body(), true})
}

// invalid is the answer to a request with an invalid query. There is no data, because that would mean that the query
// ran.
func (w *responseWriter) invalid(status int, errs []gqlerrors.FormattedError) answer {
	gqlvalidate.TrimMessages(errs)
	return answer{status, w.refusalType, struct {
		Errors []gqlerrors.FormattedError `json:"errors"`
	}{errs}, true}
}

// result is the answer to a request that was given to graphql-go to run.
func (w *responseWriter) result(ctx context.Context, result *graphql.Result) answer {
	if ctx.Err() == nil && neverRan(result) {
		return w.invalid(http.StatusUnprocessableEntity, result.Errors)
	}
	return w.ran(result)
}

// ran is the answer with the result of an operation that did run.
func (w *responseWriter) ran(result *graphql.Result) answer {
	gqlvalidate.TrimMessages(result.Errors)
	return answer{http.StatusOK, w.resultType, result, result.HasErrors()}
}

// neverRan reports whether graphql-go refused an operation before it ran any field, because it can't tell which one to
// run, the document has a definition that can't be run, a variable has the wrong value or the schema has no such kind
// of operation. It then returns a single error that has no path.
//
// It also returns no data when a non-null field fails, but the errors of fields have a path. That relies on no resolver
// returning graphql-go's own error type, and on the schema having no extensions. It is never true if there is data. Don't
// ask about a request that was cancelled: it has the same kind of error, but might have run.
func neverRan(result *graphql.Result) bool {
	return result.Data == nil && len(result.Errors) == 1 && len(result.Errors[0].Path) == 0
}

func (a answer) encode() ([]byte, error) {
	return json.MarshalIndent(a.body, "", "\t")
}

func (w *responseWriter) send(a answer) {
	body, err := a.encode()
	if err != nil {
		w.fail("failed to encode the response")
		return
	}
	w.sendEncoded(a, body)
}

// sendEncoded sends an answer that has already been encoded as body.
func (w *responseWriter) sendEncoded(a answer, body []byte) {
	w.hasErrors = a.hasErrors
	w.Header().Set("Content-Type", a.mediaType+"; charset=utf-8")
	w.WriteHeader(a.status)
	_, _ = w.Write(body)
}

// fail answers a request when the server can't produce a GraphQL response.
func (w *responseWriter) fail(message string) {
	w.hasErrors = true
	http.Error(w, message, http.StatusInternalServerError)
}
