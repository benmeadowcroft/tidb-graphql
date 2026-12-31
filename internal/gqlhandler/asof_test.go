package gqlhandler

import (
	"context"
	"net/http"
	"net/url"
	"testing"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlrequest"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/require"
)

type snapshotDB struct {
	fakeDB
	times []time.Time
	now   time.Time
}

func (db *snapshotDB) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	db.mu.Lock()
	db.now = gqlrequest.AnalysisFromContext(ctx).ValidationTime
	if snapshot, ok := dbexec.SnapshotReadFromContext(ctx); ok {
		db.times = append(db.times, snapshot.Time)
	}
	db.mu.Unlock()
	return db.fakeDB.QueryContext(ctx, query, args...)
}

func TestAsOfVariableDefaults(t *testing.T) {
	const (
		field      = "companies @asOf(offsetSeconds:$s){nodes{databaseId}}"
		literal    = "companies @asOf(offsetSeconds:-5){nodes{databaseId}}"
		offset     = "query($s:Int = -5){" + field + "}"
		dateField  = "companies @asOf(time:$s){nodes{databaseId}}"
		date       = `query($s:DateTime = "2026-01-01T00:00:00Z"){` + dateField + "}"
		operations = "query A($s:Int = -5){...F} query B($s:Int){...F} fragment F on Query {" + field + "}"
	)
	db := &snapshotDB{}
	schema := companySchema(t, db)
	require.NoError(t, schema.AppendType(graphql.DateTime))
	h := New(testConfig(schema, db))
	for _, tc := range []struct {
		name  string
		req   request
		want  string // Empty for a rejected request, otherwise a duration or timestamp.
		reads int
	}{
		{"aliases", asJSON("query($s:Int = -5){a:" + field + " b:" + literal + "}"), "-5s", 2},
		{"repeated field", asJSON("query($s:Int = -5){" + field + " " + literal + "}"), "-5s", 1},
		{"GET", request{method: http.MethodGet, url: url.Values{"query": {offset}}}, "-5s", 1},
		{"null variables", asJSON(offset, `"variables":null`), "-5s", 1},
		{"empty variables", asJSON(offset, `"variables":{}`), "-5s", 1},
		{"other key", asJSON(offset, `"variables":{"other":1}`), "-5s", 1},
		{"override", asJSON("query($s:Int = 5){"+field+"}", `"variables":{"s":-3}`), "-3s", 1},
		{"fragment", asJSON(operations, `"operationName":"A"`), "-5s", 1},
		{"other operation", asJSON(operations, `"operationName":"B"`), "", 0},
		{"date", asJSON(date), "2026-01-01T00:00:00Z", 1},
		{"date override", asJSON(date, `"variables":{"s":"2026-02-01T00:00:00Z"}`), "2026-02-01T00:00:00Z", 1},
		{"null date", asJSON(date, `"variables":{"s":null}`), "", 0},
		{"null offset", asJSON(offset, `"variables":{"s":null}`), "", 0},
		{"decimal", asJSON(offset, `"variables":{"s":-1.0}`), "", 0},
		{"duplicate", asJSON("query($s:Int = -5,$s:Int = -6){" + field + "}"), "", 0},
		{"non-null", asJSON("query($s:Int! = -5){" + field + "}"), "", 0},
		{"list", asJSON("query($s:[Int] = [-5]){" + field + "}"), "", 0},
		{"bad date", asJSON(`query($s:DateTime = "x"){` + dateField + "}"), "", 0},
		{"future", asJSON(`query($s:DateTime = "2999-01-01T00:00:00Z"){` + dateField + "}"), "", 0},
		{"positive", asJSON("query($s:Int = 5){" + field + "}"), "", 0},
		{"out of range", asJSON("query($s:Int = -2147483649){" + field + "}"), "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db.times = nil
			w := send(h, tc.req)
			require.Equal(t, tc.reads, db.take().Reads, w.Body.String())
			if tc.want == "" {
				require.Equal(t, 422, w.Code, w.Body.String())
				return
			}
			require.Equal(t, 200, w.Code, w.Body.String())
			require.NotContains(t, w.Body.String(), `"errors"`)
			require.Len(t, db.times, tc.reads)
			want, err := time.Parse(time.RFC3339, tc.want)
			if err != nil {
				d, err := time.ParseDuration(tc.want)
				require.NoError(t, err)
				want = db.now.Add(d)
			}
			for _, got := range db.times {
				require.True(t, got.Equal(want), "snapshot = %v, want %v", got, want)
			}
		})
	}
}
