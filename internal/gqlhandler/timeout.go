package gqlhandler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/logging"
	"tidb-graphql/internal/resolver"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/gqlerrors"
	"github.com/graphql-go/graphql/language/location"
)

// timeoutError is why a request's context ended, if that was because of the limit on requests.
type timeoutError struct{ limit time.Duration }

func (e timeoutError) Error() string {
	return fmt.Sprintf("the request took longer than the limit of %s", e.limit)
}

// withTimeout limits how long a request can run. A limit of 0 is no limit.
func withTimeout(ctx context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
	if limit <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeoutCause(ctx, limit, timeoutError{limit})
}

// limitReached returns the limit that ended the request: a timeoutError or a dbexec.StatementLimitError. If it reached
// both, that is the first. It is nil if ctx ended for any other reason.
func limitReached(ctx context.Context) error {
	cause := context.Cause(ctx)
	if timeout, ok := errors.AsType[timeoutError](cause); ok {
		return timeout
	}
	if statements, ok := errors.AsType[dbexec.StatementLimitError](cause); ok {
		return statements
	}
	return nil
}

// cancelled is the answer to a request whose context ended. There is never partial data.
func (w *responseWriter) cancelled(ctx context.Context) answer {
	var message, code string
	switch limit := limitReached(ctx).(type) {
	case timeoutError:
		logging.FromContext(ctx).Warn("request reached graphql_timeout", slog.Duration("limit", limit.limit))
		message, code = limit.Error(), "REQUEST_TIMEOUT"
	case dbexec.StatementLimitError:
		logging.FromContext(ctx).Warn("request reached graphql_max_sql_statements", slog.Int("limit", limit.Limit))
		message, code = limit.Error(), "QUERY_LIMIT_EXCEEDED"
	default:
		return w.withoutData(gqlerrors.FormatErrors(ctx.Err()))
	}
	return w.withoutData([]gqlerrors.FormattedError{{
		Message:    message,
		Locations:  []location.SourceLocation{},
		Extensions: map[string]any{"code": code},
	}})
}

// resolverError is the error that a resolver returned. graphql-go wraps it, sometimes twice, in types that don't unwrap.
func resolverError(err error) error {
	for {
		switch wrapper := err.(type) {
		case gqlerrors.FormattedError:
			err = wrapper.OriginalError()
		case *gqlerrors.Error:
			err = wrapper.OriginalError
		default:
			return err
		}
	}
}

// explainLimits gives the errors in a result that came from TiDB's own limits their code and message. It also logs each
// TiDB error number once, including those that mutations have already turned into typed errors.
func explainLimits(ctx context.Context, result *graphql.Result) {
	logged := make(map[uint16]bool)
	log := func(limit dbexec.LimitError) {
		if !logged[limit.Number] {
			logged[limit.Number] = true
			logging.FromContext(ctx).Warn("the database reached one of its limits",
				slog.Int("tidb_error", int(limit.Number)), slog.String("code", limit.Code), slog.String("error", limit.Err.Error()))
		}
	}
	for i := range result.Errors {
		err := &result.Errors[i]
		limit, ok := dbexec.AsLimitError(resolverError(*err))
		if !ok {
			continue
		}
		log(limit)
		err.Message = limit.Message
		extensions := maps.Clone(err.Extensions)
		if extensions == nil {
			extensions = make(map[string]any, 1)
		}
		extensions["code"] = limit.Code
		err.Extensions = extensions
	}
	if mutation := resolver.MutationContextFromContext(ctx); mutation != nil {
		for _, limit := range mutation.LimitErrors() {
			log(limit)
		}
	}
}
