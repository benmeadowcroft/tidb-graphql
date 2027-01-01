package gqlhandler

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/gqlvalidate"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
)

// These say in traces why a request failed, when the response has no code for it. They must never depend on what a client
// sent. They are listed in docs/reference/observability.md.
const (
	syntaxError      = "SYNTAX_ERROR"
	validationFailed = "VALIDATION_FAILED"
	operationInvalid = "OPERATION_INVALID"
	requestCancelled = "REQUEST_CANCELLED"
	commitFailed     = "COMMIT_FAILED"
	internalError    = "INTERNAL_ERROR"
	otherError       = "_OTHER" // OpenTelemetry's name for an error without a better one
)

// responseWriter sends the one response to a request, and remembers how it ended. Every GraphQL response goes through it.
type responseWriter struct {
	http.ResponseWriter
	resultType, refusalType string
	hasErrors               bool
	errorType               string // for traces, if it has errors
	refused                 bool   // with a 4xx, so nothing ran

	lifted      bool // there is no write deadline until something is sent
	sendTimeout time.Duration
}

// liftDeadline removes the deadline for writing until there is an answer, which then has sendTimeout to be sent. The
// server's own deadline started before the request ran, so it could end before there is anything to send.
func (w *responseWriter) liftDeadline(sendTimeout time.Duration) error {
	if err := http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Time{}); err != nil {
		return err
	}
	w.lifted, w.sendTimeout = true, sendTimeout
	return nil
}

// startDeadline must be called before anything is sent. It does nothing if the deadline wasn't lifted.
func (w *responseWriter) startDeadline() {
	if !w.lifted {
		return
	}
	w.lifted = false
	if w.sendTimeout > 0 {
		// This worked when it was lifted, so an error means that the connection is gone.
		_ = http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Now().Add(w.sendTimeout))
	}
}

// answer is a response that hasn't been sent.
type answer struct {
	status    int
	mediaType string
	body      any
	hasErrors bool
	errorType string // for traces, if it has errors
}

// refuse answers a request that breaks one of our own rules.
func (w *responseWriter) refuse(err *gqlrequest.Error) {
	if err.Allow != "" {
		w.Header().Set("Allow", err.Allow)
	}
	w.send(answer{err.Status, w.refusalType, err.Body(), true, err.Code})
}

// invalid is the answer to a request with an invalid query. There is no data, because that would mean that the query
// ran.
func (w *responseWriter) invalid(status int, errorType string, errs []gqlerrors.FormattedError) answer {
	gqlvalidate.TrimMessages(errs)
	return answer{status, w.refusalType, struct {
		Errors []gqlerrors.FormattedError `json:"errors"`
	}{errs}, true, errorType}
}

// result is the answer to a query that was given to graphql-go to run. If it finished without errors, it doesn't matter
// that its time has run out since. Reaching the limit on statements always matters, because one of them didn't run.
func (w *responseWriter) result(ctx context.Context, result *graphql.Result) answer {
	switch limitReached(ctx).(type) {
	case nil:
	case dbexec.StatementLimitError:
		return w.cancelled(ctx)
	default:
		if result.HasErrors() {
			return w.cancelled(ctx)
		}
	}
	if ctx.Err() == nil && neverRan(result) {
		return w.invalid(http.StatusUnprocessableEntity, operationInvalid, result.Errors)
	}
	return w.ran(result)
}

// ran is the answer with the result of an operation that did run.
func (w *responseWriter) ran(result *graphql.Result) answer {
	gqlvalidate.TrimMessages(result.Errors)
	return answer{http.StatusOK, w.resultType, result, result.HasErrors(), firstCode(result.Errors)}
}

// firstCode is the first code in the errors of an operation that ran, or otherError if none has one.
func firstCode(errs []gqlerrors.FormattedError) string {
	for _, err := range errs {
		if code, ok := err.Extensions["code"].(string); ok {
			return code
		}
	}
	if len(errs) > 0 {
		return otherError
	}
	return ""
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
	w.hasErrors, w.errorType, w.refused = a.hasErrors, a.errorType, a.status/100 == 4
	w.Header().Set("Content-Type", a.mediaType+"; charset=utf-8")
	w.startDeadline()
	w.WriteHeader(a.status)
	_, _ = w.Write(body)
}

// fail answers a request when the server can't produce a GraphQL response.
func (w *responseWriter) fail(message string) {
	w.hasErrors, w.errorType = true, internalError
	w.startDeadline()
	http.Error(w, message, http.StatusInternalServerError)
}
