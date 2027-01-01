//go:build integration
// +build integration

package integration

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBatchedListOrder reads the first page of two owners in one statement, and the other pages of each owner on their own. Both must use the
// same order, or the cursors of the first page lead to the wrong rows.
func TestBatchedListOrder(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	seedNullableLists(t, db)
	type page struct{ Edges []storedKeyEdge }
	for _, mode := range batchDriverModes {
		schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
		s := storedKeySchema{schema, executor}
		for _, list := range []struct{ name, rows string }{
			{"items", "items"}, {"ownerPicks", "things JOIN owner_picks ON thing_id=id"}, {"ownerNotes", "owner_notes"},
		} {
			for _, directions := range directionPairs {
				args := fmt.Sprintf("orderBy:[{a:%s},{b:%s}],orderByPolicy:ALLOW_NON_PREFIX", directions[0], directions[1])
				for _, size := range []int{1, 2} {
					about := fmt.Sprintf("%s, %s %v, pages of %d", mode.name, list.name, directions, size)
					data, errs := s.do(resolver.NewBatchingContext(t.Context()), fmt.Sprintf("{owners{nodes{id databaseId list:%s(first:%d,%s){edges{cursor node{label}}}}}}", list.name, size, args))
					require.Empty(t, errs, about)
					assert.Equal(t, 2, s.executor.statements, "%s: statements", about)
					var out struct {
						Owners struct {
							Nodes []struct {
								ID         string
								DatabaseID int
								List       page
							}
						}
					}
					require.NoError(t, json.Unmarshal([]byte(data), &out))
					require.Len(t, out.Owners.Nodes, 2, about)
					for _, owner := range out.Owners.Nodes {
						want := queryStrings(t, db, fmt.Sprintf("SELECT label FROM %s WHERE owner_id=%d ORDER BY a %s, b %s, label %s", list.rows, owner.DatabaseID, directions[0], directions[1], keyDirection(directions[0], directions[1])))
						require.Greater(t, len(want), size)
						got, edges := []string{}, owner.List.Edges
						require.Len(t, edges, size, about)
						for len(edges) > 0 && len(got) <= len(want) {
							require.LessOrEqual(t, len(edges), size, about)
							for _, edge := range edges {
								got = append(got, strconv.Itoa(edge.Node.Label))
							}
							data, errs := s.do(t.Context(), fmt.Sprintf("{owner(id:%q){list:%s(first:%d,after:%q,%s){edges{cursor node{label}}}}}", owner.ID, list.name, size, edges[len(edges)-1].Cursor, args))
							require.Empty(t, errs, about)
							var next struct{ Owner struct{ List page } }
							require.NoError(t, json.Unmarshal([]byte(data), &next))
							edges = next.Owner.List.Edges
						}
						assert.Equal(t, want, got, "%s, owner %d", about, owner.DatabaseID)
					}
				}
			}
		}
	}
}

// TestMultiColumnKeyOrder names none, some or all of the key columns.
func TestMultiColumnKeyOrder(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE parts (k1 INT, k2 VARCHAR(5), k3 INT, a INT, label INT NOT NULL, PRIMARY KEY(k1,k2,k3), KEY(a))")
	label := 0
	for k1 := range 2 {
		for _, k2 := range []string{"x", "y"} {
			for k3 := range 3 {
				label++
				a := "NULL"
				if k3 > 0 {
					a = strconv.Itoa(k1)
				}
				execStatements(t, db.DB, fmt.Sprintf("INSERT INTO parts VALUES (%d,'%s',%d,%s,%d)", k1, k2, k3, a, label))
			}
		}
	}
	s := buildStoredKeySchema(t, db, nil)
	for _, tc := range []struct{ orderBy, order string }{
		{"{a:ASC}", "a, k1, k2, k3"},
		{"{a:DESC}", "a DESC, k1 DESC, k2 DESC, k3 DESC"},
		{"{k1:DESC}", "k1 DESC, k2 DESC, k3 DESC"},
		{"{a:DESC},{k2:DESC}", "a DESC, k2 DESC, k1 DESC, k3 DESC"},
		{"{a:DESC},{k1:ASC}", "a DESC, k1, k2, k3"},
		{"{a:DESC},{k1:ASC},{k2:ASC},{k3:ASC}", "a DESC, k1, k2, k3"},
	} {
		want := queryStrings(t, db, "SELECT label FROM parts ORDER BY "+tc.order)
		for size := 1; size <= 2; size++ {
			for _, backward := range []bool{false, true} {
				got := s.walk(t, "", "parts", ",orderBy:["+tc.orderBy+"],orderByPolicy:ALLOW_NON_PREFIX", backward, size, len(want))
				assert.Equal(t, want, got, "%s, pages of %d, backward %v", tc.orderBy, size, backward)
			}
		}
	}
}

// TestKeyColumnsInTableOrder has a key whose columns are in another order than in the table. The server adds them in the order of the table, so a
// request that names them to keep an old cursor has to do the same.
func TestKeyColumnsInTableOrder(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE mirrors (a INT, b INT, num INT NOT NULL, label INT NOT NULL, PRIMARY KEY(b,a), KEY(num))",
		"INSERT INTO mirrors VALUES (1,2,7,10),(2,1,7,20),(1,1,7,30),(2,2,7,40),(1,3,6,50)")
	s := buildStoredKeySchema(t, db, nil)
	for orderBy, want := range map[string][]string{
		"{num:ASC}":                   {"50", "30", "10", "20", "40"},
		"{num:DESC}":                  {"40", "20", "10", "30", "50"},
		"{num:DESC},{a:ASC},{b:ASC}":  {"30", "10", "20", "40", "50"},
		"{num:DESC},{b:ASC},{a:ASC}":  {"30", "20", "10", "40", "50"},
		"{num:DESC},{b:DESC}":         {"40", "10", "20", "30", "50"},
		"{num:DESC},{b:DESC},{a:ASC}": {"10", "40", "30", "20", "50"},
	} {
		for _, backward := range []bool{false, true} {
			assert.Equal(t, want, s.walk(t, "", "mirrors", ",orderBy:["+orderBy+"],orderByPolicy:ALLOW_NON_PREFIX", backward, 2, len(want)), "%s, backward %v", orderBy, backward)
		}
	}
	old := `],orderByPolicy:ALLOW_NON_PREFIX,after:"` + encodeStored(`{"v":2,"t":"Mirrors","k":"num_a_b","d":["DESC","ASC","ASC"],"vals":["7","1","2"]}`) + `"){nodes{label}}}`
	s.want(t, `{mirrors(orderBy:[{num:DESC},{a:ASC},{b:ASC}`+old, `{"mirrors":{"nodes":[{"label":20},{"label":40},{"label":50}]}}`)
	s.refused(t, `{mirrors(orderBy:[{num:DESC}`+old)
	s.refused(t, `{mirrors(orderBy:[{num:DESC},{b:ASC},{a:ASC}`+old)
}

// TestDescendingPageReadsIndex checks that TiDB gets a page from an index, in both directions. A plan without a sort isn't enough, because
// that can still read half of the index. The plan shows how many rows each scan returns. Only TiKV also reports how many keys it read.
func TestDescendingPageReadsIndex(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	rows := []string{}
	for id := 1; id <= 5000; id++ {
		rows = append(rows, fmt.Sprintf("(%d,%d,%d)", id, id/5, id))
	}
	execStatements(t, db.DB, "CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED, num INT NOT NULL, label INT NOT NULL, KEY(num))",
		"INSERT INTO events VALUES "+strings.Join(rows, ","), "ANALYZE TABLE events")
	s := buildStoredKeySchema(t, db, nil)
	for _, tc := range []struct {
		name, direction, args string
		first                 int
		backwards             bool // reads the index backwards
	}{
		{"first page", "ASC", "first:10", 1, false},
		{"first page", "DESC", "first:10", 5000, true},
		{"from the middle", "ASC", "first:10,after", 2503, false},
		{"from the middle", "DESC", "first:10,after", 2501, true},
		{"last page", "ASC", "last:10", 4991, true},
		{"last page", "DESC", "last:10", 10, false},
		{"back from the middle", "ASC", "last:10,before", 2492, true},
		{"back from the middle", "DESC", "last:10,before", 2512, false},
	} {
		t.Run(tc.name+" "+tc.direction, func(t *testing.T) {
			args := tc.args
			if strings.HasSuffix(args, "after") || strings.HasSuffix(args, "before") {
				args += `:"` + encodeStored(`{"v":2,"t":"Events","k":"num_databaseId","d":["`+tc.direction+`","`+tc.direction+`"],"vals":["500","2502"]}`) + `"`
			}
			data, errs := s.do(t.Context(), "{events(orderBy:{num:"+tc.direction+"},"+args+"){nodes{label}}}")
			require.Empty(t, errs)
			assert.True(t, strings.HasPrefix(data, fmt.Sprintf(`{"events":{"nodes":[{"label":%d},`, tc.first)), data)
			require.Equal(t, 1, s.executor.statements)

			scans := 0
			plan := explainAnalyze(t, db, s.executor.last, s.executor.lastArgs)
			for _, step := range plan {
				assert.NotContains(t, step["id"], "Sort")
				assert.NotContains(t, step["id"], "TopN")
				if keys := processedKeys.FindStringSubmatch(step["execution info"]); keys != nil {
					read, err := strconv.Atoi(keys[1])
					require.NoError(t, err)
					assert.LessOrEqual(t, read, 500, "keys read for %s", step["id"])
				}
				if !strings.Contains(step["id"], "Scan") {
					continue
				}
				read, err := strconv.Atoi(step["actRows"])
				require.NoError(t, err)
				assert.LessOrEqual(t, read, 500, "rows from %s", step["id"])
				if strings.Contains(step["id"], "Index") {
					scans++
					assert.Contains(t, step["operator info"], "keep order:true")
					assert.Equal(t, tc.backwards, strings.Contains(step["operator info"], "keep order:true, desc"), step["operator info"])
				}
			}
			assert.Positive(t, scans, "no index is read")
			if t.Failed() {
				t.Log(s.executor.last, plan)
			}
		})
	}
}

var processedKeys = regexp.MustCompile(`total_process_keys: (\d+)`)

// explainAnalyze runs a statement and returns the steps of its plan, each by column name.
func explainAnalyze(t *testing.T, db *tidbcloud.TestDB, query string, args []any) []map[string]string {
	t.Helper()
	rows, err := db.DB.Query("EXPLAIN ANALYZE "+query, args...)
	require.NoError(t, err)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	var steps []map[string]string
	for rows.Next() {
		values, targets := make([]sql.NullString, len(columns)), make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		require.NoError(t, rows.Scan(targets...))
		step := map[string]string{}
		for i, column := range columns {
			step[column] = values[i].String
		}
		steps = append(steps, step)
	}
	require.NoError(t, rows.Err())
	return steps
}
