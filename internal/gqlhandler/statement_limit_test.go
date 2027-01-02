package gqlhandler

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const statementLog = "request reached graphql_max_sql_statements"

func tooManyStatements(limit int) string {
	return fmt.Sprintf(`{"data":null,"errors":[{"message":"the request needs more SQL statements than the limit of %d (server.graphql_max_sql_statements)","locations":[],"extensions":{"code":"QUERY_LIMIT_EXCEEDED"}}]}`, limit)
}

func TestStatementLimit(t *testing.T) {
	const create = "createCompany(input:{size:1}){__typename}"
	for _, tt := range []struct {
		name, query string
		needs       int // statements
	}{
		{"query", "{companies{nodes{size}}}", 1},
		{"aliases", "{a:companies{nodes{size}} b:companies{nodes{size}} c:users{nodes{databaseId}}}", 3},
		{"nested list and totals", "{companies{totalCount nodes{users{totalCount nodes{databaseId}}}}}", 4},
		{"cursor page in a list", "{companies{nodes{users(first:1){edges{cursor}} last:users(last:1){nodes{databaseId}}}}}", 3},
		{"mutation", "mutation{" + create + "}", 2},
		{"mutations", "mutation{a:" + create + " b:" + create + "}", 4},
		{"query in a mutation's result", "mutation{createCompany(input:{size:1}){...on CreateCompanySuccess{company{size users{totalCount nodes{databaseId}}}}}}", 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spans := recordSpans(t)
			send := func(limit int) (*fakeDB, string, string) {
				db := &fakeDB{}
				config := testConfig(companySchema(t, db), db)
				config.MaxStatements = limit
				w := httptest.NewRecorder()
				logs := serveLogged(New(config), orderedWriter{w, t, db}, asJSON(tt.query).build())
				require.Equal(t, 200, w.Code)
				return db, w.Body.String(), logs
			}
			isMutation := strings.HasPrefix(tt.query, "mutation")

			for _, limit := range []int{0, tt.needs, tt.needs + 1} {
				db, body, logs := send(limit)
				assert.NotContains(t, body, "errors", "limit %d", limit)
				assert.NotContains(t, logs, statementLog)
				ran := db.take()
				assert.Equal(t, tt.needs, ran.Reads+ran.Writes, "limit %d", limit)
				if isMutation {
					assert.Equal(t, committed, finished(ran))
				}
			}
			for limit := 1; limit < tt.needs; limit++ {
				db, body, logs := send(limit)
				assert.JSONEq(t, tooManyStatements(limit), body)
				assert.Equal(t, 1, strings.Count(logs, statementLog), logs)
				ran := db.take()
				assert.Equal(t, limit, ran.Reads+ran.Writes, "statements that ran")
				if isMutation {
					assert.Equal(t, rolledBack, finished(ran))
				}
				assertOutcome(t, lastExecution(t, spans), "QUERY_LIMIT_EXCEEDED", false)
			}
		})
	}
}

// The limits that are checked first refuse a request without running anything, so they answer with another status.
func TestStatementLimitComesAfterTheOthers(t *testing.T) {
	db := &fakeDB{}
	config := testConfig(companySchema(t, db), db)
	config.Snapshots = companySnapshot(t, db)
	config.MaxStatements, config.CostLimits = 1, gqlcost.Limits{MaxRows: 10}
	assertRefused(t, db, send(New(config), asJSON("{a:companies{nodes{size}} b:companies{nodes{size}}}")), 422, "QUERY_LIMIT_EXCEEDED")
}

// A request that reaches two limits is told about the first.
func TestFirstLimitDecidesTheAnswer(t *testing.T) {
	timeout := timeoutError{time.Second}
	statements := dbexec.StatementLimitError{Limit: 1}
	for name, tt := range map[string]struct{ first, second, want error }{
		"time":       {timeout, statements, timeout},
		"statements": {statements, timeout, statements},
		"neither":    {errors.New("the client has gone"), statements, nil},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithCancelCause(t.Context())
			require.NoError(t, limitReached(ctx))
			stop(tt.first)
			stop(tt.second)
			assert.Equal(t, tt.want, limitReached(ctx))
		})
	}
}

func TestStatementLimitAndTimeout(t *testing.T) {
	const query = "{companies{nodes{size} totalCount}}" // the total is the second statement, and is slow
	for name, tt := range map[string]struct {
		limit int
		want  string
		took  time.Duration
	}{
		"statements first": {1, tooManyStatements(1), 0},
		"time first":       {2, timeoutAnswer, 10 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db := &slowDB{fakeDB: &fakeDB{}, slowRead: func(query string) bool { return strings.Contains(query, "COUNT(") }}
				config := testConfig(companySchema(t, db), db)
				config.Timeout, config.MaxStatements = 10*time.Second, tt.limit
				start := time.Now()
				assert.JSONEq(t, tt.want, send(New(config), asJSON(query)).Body.String())
				assert.Equal(t, tt.took, time.Since(start))
			})
		})
	}
}

// A request is refused even if something turned the error of the statement that didn't run into a normal answer.
func TestStatementLimitAlwaysCounts(t *testing.T) {
	ctx, stop := context.WithCancelCause(t.Context())
	stop(dbexec.StatementLimitError{Limit: 7})
	w := &responseWriter{ResponseWriter: httptest.NewRecorder()}
	got, err := w.result(ctx, execute(t.Context(), companySchema(t, &fakeDB{}), gqlrequest.AnalyzeEnvelope(gqlrequest.Envelope{Query: "{companies{nodes{size}}}"}, gqlrequest.DefaultLimits()))).encode()
	require.NoError(t, err)
	assert.JSONEq(t, tooManyStatements(7), string(got))
}
