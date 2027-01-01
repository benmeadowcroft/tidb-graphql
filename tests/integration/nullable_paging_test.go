//go:build integration
// +build integration

package integration

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// walk reads a whole list in pages and returns its labels in the order of the list. The list is inside the fields that parent opens, such as
// "owner(id:1){". It stops after more pages than there can be rows, because a wrong cursor can repeat forever.
func (s storedKeySchema) walk(t *testing.T, parent, list, args string, backward bool, size, limit int) []string {
	t.Helper()
	count, position := "first", "after"
	if backward {
		count, position = "last", "before"
	}
	labels, at := []string{}, ""
	for range limit + 2 {
		query := fmt.Sprintf("{%s%s(%s:%d%s%s){edges{cursor node{label}}}%s}", parent, list, count, size, at, args, strings.Repeat("}", strings.Count(parent, "{")))
		data, errs := s.do(t.Context(), query)
		if errs != "" {
			return append(labels, query+": "+errs)
		}
		var edges []storedKeyEdge
		for inner := json.RawMessage(data); edges == nil; {
			var object map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(inner, &object), data)
			require.Len(t, object, 1, data)
			for name, value := range object {
				inner = value
				if name == "edges" {
					require.NoError(t, json.Unmarshal(value, &edges))
				}
			}
		}
		if len(edges) == 0 {
			break
		}
		require.LessOrEqual(t, len(edges), size, query)
		page := []string{}
		for _, edge := range edges {
			page = append(page, fmt.Sprint(edge.Node.Label))
		}
		if backward {
			labels, at = append(page, labels...), fmt.Sprintf(",before:%q", edges[0].Cursor)
		} else {
			labels, at = append(labels, page...), fmt.Sprintf(",%s:%q", position, edges[len(edges)-1].Cursor)
		}
	}
	return labels
}

// TestNullablePaging reads each row once, in the order of the same SQL without paging. There are more nulls than fit in a page.
func TestNullablePaging(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	types := []struct {
		name, typ string
		values    []string
	}{
		{"int", "INT", []string{"-5", "0", "7"}},
		{"unsigned", "BIGINT UNSIGNED", []string{"0", "18446744073709551615"}},
		{"boolean", "TINYINT(1)", []string{"0", "1", "2"}},
		{"bit", "BIT(9)", []string{"b'0'", "b'101'"}},
		{"float", "FLOAT", []string{"-0.1", "0e0", "-0e0", "1e-20", "0.1", "0.3", "16777216", "1e20", "3.4e38"}},
		{"real", "FLOAT(7,4) UNSIGNED", []string{"0.1", "123.4567", "999.9999"}},
		{"double", "DOUBLE", []string{"-0.1", "0e0", "-0e0", "0.1", "1.2345678901234567e20", "1.7976931348623157e308"}},
		{"decimal", "DECIMAL(20,5)", []string{"-0.1", "0.1", "7"}},
		{"text", "VARCHAR(20)", []string{"''", "'<nil>'", "'a'", "'null'"}},
		{"bytes", "VARBINARY(20)", []string{"''", "x'00ff'", "x'ff'"}},
		{"uuid", "BINARY(16)", []string{"x'00ff'", "x'12345678123442348234000000000001'"}},
		{"datetime", "DATETIME(6)", []string{"'2024-01-01 00:00:00.1'", "'2024-01-01 00:00:00.2'"}},
		{"timestamp", "TIMESTAMP NULL", []string{"'2024-01-01 00:00:00'", "'2024-01-02 00:00:00'"}},
		{"date", "DATE", []string{"'2024-01-01'", "'2024-01-02'"}},
		{"time", "TIME(6)", []string{"'-01:00:00.5'", "'00:00:00'"}},
		{"year", "YEAR", []string{"1999", "2024"}},
		{"enum", "ENUM('z','a','2')", []string{"'z'", "'a'", "'2'"}},
	}
	for _, tc := range types {
		rows, id := []string{}, 0
		for _, value := range slices.Concat([]string{"NULL", "NULL"}, tc.values) {
			for range 2 {
				id++
				rows = append(rows, fmt.Sprintf("(%d,%s,%d)", id, value, id))
			}
		}
		execStatements(t, db.DB, "CREATE TABLE "+tc.name+"_rows (id INT PRIMARY KEY, code "+tc.typ+", label INT NOT NULL, KEY(code))",
			"INSERT INTO "+tc.name+"_rows VALUES "+strings.Join(rows, ","))
	}
	for _, mode := range batchDriverModes {
		schema, executor := buildKeySchema(t, db, mode.interpolate, map[string][]string{"uuid_rows": {"code"}})
		s := storedKeySchema{schema, executor}
		for _, tc := range types {
			t.Run(mode.name+"/"+tc.name, func(t *testing.T) {
				for _, direction := range []string{"ASC", "DESC"} {
					want := queryStrings(t, db, "SELECT label FROM "+tc.name+"_rows ORDER BY code "+direction+", id "+direction)
					for size := 1; size <= 3; size++ {
						for _, backward := range []bool{false, true} {
							got := s.walk(t, "", tc.name+"Rows", ",orderBy:{code:"+direction+"}", backward, size, len(want))
							assert.Equal(t, want, got, "%s, pages of %d, backward %v", direction, size, backward)
						}
					}
				}
			})
		}
	}
}

// seedNullableLists gives two owners each kind of list. Every pair of a and b occurs three times, and each owner has some of those.
func seedNullableLists(t *testing.T, db *tidbcloud.TestDB) {
	t.Helper()
	execStatements(t, db.DB,
		"CREATE TABLE owners (id INT PRIMARY KEY)", "INSERT INTO owners VALUES (1),(2)",
		"CREATE TABLE items (id INT PRIMARY KEY, a INT, b FLOAT, owner_id INT, label INT NOT NULL, KEY(a,b), FOREIGN KEY(owner_id) REFERENCES owners(id))",
		"CREATE TABLE things (id INT PRIMARY KEY, a INT, b FLOAT, label INT NOT NULL, KEY(a,b))",
		"CREATE TABLE owner_picks (owner_id INT NOT NULL, thing_id INT NOT NULL, PRIMARY KEY(owner_id,thing_id), FOREIGN KEY(owner_id) REFERENCES owners(id), FOREIGN KEY(thing_id) REFERENCES things(id))",
		"CREATE TABLE owner_notes (owner_id INT NOT NULL, thing_id INT NOT NULL, a INT, b FLOAT, label INT NOT NULL, PRIMARY KEY(owner_id,thing_id), KEY(a,b), FOREIGN KEY(owner_id) REFERENCES owners(id), FOREIGN KEY(thing_id) REFERENCES things(id))")
	id := 0
	for _, a := range []string{"NULL", "1", "2"} {
		for _, b := range []string{"NULL", "0.1", "0.3"} {
			for range 3 {
				id++
				execStatements(t, db.DB, fmt.Sprintf("INSERT INTO items VALUES (%d,%s,%s,%d,%d)", id, a, b, 1+id%3/2, id),
					fmt.Sprintf("INSERT INTO things VALUES (%d,%s,%s,%d)", id, a, b, id),
					fmt.Sprintf("INSERT INTO owner_picks VALUES (%d,%d)", 1+id%3/2, id),
					fmt.Sprintf("INSERT INTO owner_notes VALUES (%d,%d,%s,%s,%d)", 1+id%3/2, id, a, b, id))
			}
		}
	}
}

// keyDirection is the direction that the server gives key columns that a request doesn't name.
func keyDirection(directions ...string) string {
	if slices.Contains(directions, "ASC") {
		return "ASC"
	}
	return "DESC"
}

var directionPairs = [][2]string{{"ASC", "ASC"}, {"ASC", "DESC"}, {"DESC", "ASC"}, {"DESC", "DESC"}}

// TestNullablePagingTwoColumns covers each kind of list, with the two columns in each combination of directions.
func TestNullablePagingTwoColumns(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	seedNullableLists(t, db)
	owner := `owner(id:"` + encodeStored(`["Owners",1]`) + `"){`
	for _, mode := range batchDriverModes {
		schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
		s := storedKeySchema{schema, executor}
		for _, list := range []struct{ parent, name, rows string }{
			{"", "items", "items"}, {owner, "items", "items WHERE owner_id=1"}, {owner, "ownerPicks", "things WHERE id%3<2"}, {owner, "ownerNotes", "owner_notes WHERE owner_id=1"},
		} {
			for _, directions := range directionPairs {
				want := queryStrings(t, db, "SELECT label FROM "+list.rows+" ORDER BY a "+directions[0]+", b "+directions[1]+", label "+keyDirection(directions[0], directions[1]))
				require.NotEmpty(t, want)
				args := fmt.Sprintf(",orderBy:[{a:%s},{b:%s}],orderByPolicy:ALLOW_NON_PREFIX", directions[0], directions[1])
				for _, size := range []int{1, 2, 4} {
					for _, backward := range []bool{false, true} {
						assert.Equal(t, want, s.walk(t, list.parent, list.name, args, backward, size, len(want)), "%s, %s%s %v, pages of %d, backward %v", mode.name, list.parent, list.name, directions, size, backward)
					}
				}
			}
		}
	}
}

// TestNullableCursors uses cursors written out as v0.14.2 made them, cursors in the order that v0.15 reads, and cursors with a null. In
// v0.14.2 the key was always ASC, so its cursors for a descending column are refused, unless the request names the key.
func TestNullableCursors(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE spots (id INT PRIMARY KEY, a INT, b FLOAT, c INT NOT NULL, KEY(a), KEY(b), KEY(c))",
		"INSERT INTO spots VALUES (1,NULL,NULL,1),(2,NULL,NULL,2),(3,5,0.1,3),(4,6,0.3,4)")
	s := buildStoredKeySchema(t, db, nil)
	cursor := func(column, direction, key, values string) string {
		return encodeStored(`{"v":2,"t":"Spots","k":"` + column + `_databaseId","d":["` + direction + `","` + key + `"],"vals":[` + values + `]}`)
	}
	after := func(column, direction, values string) string {
		return `{spots(orderBy:{` + column + `:` + direction + `},after:"` + cursor(column, direction, direction, values) + `"){nodes{databaseId}}}`
	}
	for _, tc := range []struct{ column, direction, values, want string }{
		{"a", "ASC", `"5","3"`, `[{"databaseId":4}]`},
		{"a", "DESC", `"6","4"`, `[{"databaseId":3},{"databaseId":2},{"databaseId":1}]`},
		{"b", "ASC", `"0.1","3"`, `[{"databaseId":4}]`},
		{"c", "DESC", `"3","3"`, `[{"databaseId":2},{"databaseId":1}]`},
		{"a", "ASC", `null,"1"`, `[{"databaseId":2},{"databaseId":3},{"databaseId":4}]`},
		{"b", "DESC", `null,"2"`, `[{"databaseId":1}]`},
		{"b", "DESC", `null,"1"`, `[]`},
	} {
		s.want(t, after(tc.column, tc.direction, tc.values), `{"spots":{"nodes":`+tc.want+`}}`)
	}
	for _, tc := range []struct{ column, values, want string }{
		{"a", `"6","4"`, `[{"databaseId":3},{"databaseId":1},{"databaseId":2}]`},
		{"c", `"3","3"`, `[{"databaseId":2},{"databaseId":1}]`},
		{"b", `null,"1"`, `[{"databaseId":2}]`},
	} {
		old := `,orderByPolicy:ALLOW_NON_PREFIX,after:"` + cursor(tc.column, "DESC", "ASC", tc.values) + `"){nodes{databaseId}}}`
		_, errs := s.do(t.Context(), `{spots(orderBy:{`+tc.column+`:DESC}`+old)
		assert.Contains(t, errs, "invalid after cursor: cursor direction mismatch", tc.column)
		s.want(t, `{spots(orderBy:[{`+tc.column+`:DESC},{databaseId:ASC}]`+old, `{"spots":{"nodes":`+tc.want+`}}`)
	}
	s.want(t, `{spots(orderBy:{a:DESC},first:1){edges{cursor}}}`, `{"spots":{"edges":[{"cursor":"`+cursor("a", "DESC", "DESC", `"6","4"`)+`"}]}}`)
	s.want(t, `{spots(orderBy:{b:DESC},first:1){edges{cursor}}}`, `{"spots":{"edges":[{"cursor":"`+cursor("b", "DESC", "DESC", `"0.3","4"`)+`"}]}}`)
	for query, column := range map[string]string{after("c", "ASC", `null,"1"`): "c", after("a", "ASC", `null,null`): "id"} {
		_, errs := s.do(t.Context(), query)
		assert.Contains(t, errs, "invalid cursor value for "+column+": null", query)
	}
}
