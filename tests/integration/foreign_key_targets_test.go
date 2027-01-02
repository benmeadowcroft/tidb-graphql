//go:build integration
// +build integration

package integration

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/resolver"

	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Relationships use the columns that the foreign key names. Each of these tables is referred to through other columns. tags is on the other
// side of two junction tables for each, one pure and one with an attribute.
type foreignKeyTarget struct {
	table, typ, columns, rows string
	// The columns of the foreign key, what they refer to, and the values that link to tag 7.
	local, refers, link string
	// The labels of all rows by primary key, and of those that the link belongs to.
	labels, linked []string
	// Connecting to the row with this label stores these values.
	connect, connected string
	// Creating this row stores these values in a junction table.
	create, created string
}

var foreignKeyTargets = []foreignKeyTarget{
	{"plains", "Plain", "id INT PRIMARY KEY, label VARCHAR(9)", "(1,'one'),(2,'two')", "v", "id", "1",
		[]string{"one", "two"}, []string{"one"}, "two", "2", "databaseId:9", "9"},
	{"items", "Item", "id INT PRIMARY KEY, code INT NOT NULL UNIQUE, label VARCHAR(9)", "(1,2,'one'),(2,1,'two')", "v", "code", "1",
		[]string{"one", "two"}, []string{"two"}, "one", "2", "databaseId:8,code:9", "9"},
	{"blanks", "Blank", "id INT PRIMARY KEY, code INT UNIQUE, label VARCHAR(9)", "(1,NULL,'null'),(2,1,'two'),(3,2,'three')", "v", "code", "1",
		[]string{"null", "two", "three"}, []string{"two"}, "three", "2", "databaseId:8,code:9", "9"},
	// Two rows share the value 5, so the link belongs to both.
	{"groups", "Group", "id INT PRIMARY KEY, code INT NOT NULL, label VARCHAR(9), KEY(code)", "(1,5,'a'),(2,5,'b'),(5,6,'c')", "v", "code", "5",
		[]string{"a", "b", "c"}, []string{"a", "b"}, "c", "6", "databaseId:8,code:9", "9"},
	{"cells", "Cell", "a INT, b INT, label VARCHAR(9), PRIMARY KEY(a,b), KEY(b,a)", "(1,2,'one-two'),(2,1,'two-one')", "v,w", "b,a", "1,2",
		[]string{"one-two", "two-one"}, []string{"two-one"}, "one-two", "2,1", "a:9,b:8", "8,9"},
}

func (k foreignKeyTarget) localColumns() string {
	return strings.ReplaceAll(k.local, ",", " INT NOT NULL, ") + " INT NOT NULL"
}

func newForeignKeyTargetDB(t *testing.T) *tidbcloud.TestDB {
	t.Helper()
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE tags (id INT PRIMARY KEY)", "INSERT INTO tags VALUES (6),(7)")
	for _, k := range foreignKeyTargets {
		one := strings.TrimSuffix(k.table, "s")
		execStatements(t, db.DB,
			fmt.Sprintf("CREATE TABLE `%s` (%s)", k.table, k.columns), fmt.Sprintf("INSERT INTO `%s` VALUES %s", k.table, k.rows),
			fmt.Sprintf("CREATE TABLE %s_tags (%s, tag_id INT NOT NULL, PRIMARY KEY(%s,tag_id), FOREIGN KEY(%s) REFERENCES `%s`(%s), FOREIGN KEY(tag_id) REFERENCES tags(id))",
				one, k.localColumns(), k.local, k.local, k.table, k.refers),
			fmt.Sprintf("CREATE TABLE %s_marks (%s, tag_id INT NOT NULL, note INT, PRIMARY KEY(%s,tag_id), FOREIGN KEY(%s) REFERENCES `%s`(%s), FOREIGN KEY(tag_id) REFERENCES tags(id))",
				one, k.localColumns(), k.local, k.local, k.table, k.refers),
			fmt.Sprintf("CREATE TABLE %s_uses (id INT PRIMARY KEY, %s, FOREIGN KEY(%s) REFERENCES `%s`(%s))", one, k.localColumns(), k.local, k.table, k.refers),
			fmt.Sprintf("INSERT INTO %s_tags VALUES (%s,7)", one, k.link), fmt.Sprintf("INSERT INTO %s_marks VALUES (%s,7,3)", one, k.link),
			fmt.Sprintf("INSERT INTO %s_uses VALUES (1,%s)", one, k.link))
	}
	return db
}

// fieldOf returns the name of the field or input of a type that has the given type, or nothing. There must not be several.
func (s storedKeySchema) fieldOf(t *testing.T, owner, typ string) string {
	t.Helper()
	found := ""
	for field, got := range s.signatures() {
		if on, name, _ := strings.Cut(field, "."); on == owner && strings.Trim(got, "[]!") == typ {
			require.Empty(t, found, "several fields of %s have the type %s", owner, typ)
			found = name
		}
	}
	return found
}

func (s storedKeySchema) mustFieldOf(t *testing.T, owner, typ string) string {
	t.Helper()
	field := s.fieldOf(t, owner, typ)
	require.NotEmpty(t, field, "%s has no field of type %s", owner, typ)
	return field
}

// ids returns the IDs of the rows of a list by label.
func (s storedKeySchema) ids(t *testing.T, field, label string) map[string]string {
	t.Helper()
	data, errs := s.do(t.Context(), "{"+field+"{nodes{id "+label+"}}}")
	require.Empty(t, errs)
	var out map[string]struct{ Nodes []map[string]any }
	require.NoError(t, json.Unmarshal([]byte(data), &out))
	ids := map[string]string{}
	for _, node := range out[field].Nodes {
		ids[fmt.Sprint(node[label])] = node["id"].(string)
	}
	return ids
}

// wantBoth runs a query with and without batching. Batched, it takes the given number of statements.
func (s storedKeySchema) wantBoth(t *testing.T, query, expected string, statements int) {
	t.Helper()
	for _, batched := range []bool{false, true} {
		ctx := t.Context()
		if batched {
			ctx = resolver.NewBatchingContext(ctx)
		}
		data, errs := s.do(ctx, query)
		assert.Empty(t, errs, "%s, batched %t", query, batched)
		assert.JSONEq(t, expected, data, "%s, batched %t", query, batched)
		if batched {
			assert.Equal(t, statements, s.executor.statements, "%s: statements", query)
		}
	}
}

func labelNodes(labels ...string) string {
	nodes := []string{}
	for _, label := range labels {
		nodes = append(nodes, fmt.Sprintf(`{"label":%q}`, label))
	}
	return `{"nodes":[` + strings.Join(nodes, ",") + `]}`
}

func TestForeignKeyTargets_Reads(t *testing.T) {
	db := newForeignKeyTargetDB(t)
	s := buildStoredKeySchema(t, db, nil)
	for _, k := range foreignKeyTargets {
		t.Run(k.table, func(t *testing.T) {
			list, marks := k.table, strings.ToLower(k.typ)+"Marks"
			toOne := s.mustFieldOf(t, k.typ+"Marks", k.typ+"s")
			first, last := k.linked[0], k.linked[len(k.linked)-1]
			n := len(k.linked)

			// From the tags. Tag 6 has no links. Batched, each page, count and aggregate is read for both tags at once.
			tags := func(statements int, selection, none, want string) {
				t.Helper()
				s.wantBoth(t, "{tags{nodes{x:"+selection+"}}}", fmt.Sprintf(`{"tags":{"nodes":[{"x":%s},{"x":%s}]}}`, none, want), statements)
			}
			tags(2, list+"{nodes{label}}", labelNodes(), labelNodes(k.linked...))
			tags(2, list+"(first:1){nodes{label}}", labelNodes(), labelNodes(first))
			tags(2, list+"(last:1){nodes{label}}", labelNodes(), labelNodes(last))
			for _, page := range []string{"", "(last:1)"} {
				tags(3, list+page+"{totalCount}", `{"totalCount":0}`, fmt.Sprintf(`{"totalCount":%d}`, n))
				tags(3, list+page+"{aggregate{count max{label}}}", `{"aggregate":{"count":0,"max":{"label":null}}}`, fmt.Sprintf(`{"aggregate":{"count":%d,"max":{"label":%q}}}`, n, last))
				tags(3, marks+page+"{aggregate{count max{note}}}", `{"aggregate":{"count":0,"max":{"note":null}}}`, `{"aggregate":{"count":1,"max":{"note":3}}}`)
			}
			if n == 1 {
				tags(3, marks+"{nodes{note "+toOne+"{label}}}", `{"nodes":[]}`, fmt.Sprintf(`{"nodes":[{"note":3,%q:{"label":%q}}]}`, toOne, first))
			}

			// From the table itself.
			var all, allLast, with, without []string
			for _, label := range k.labels {
				linked := slices.Contains(k.linked, label)
				toTags, toMarks, count := `{"nodes":[]}`, `{"nodes":[]}`, 0
				if linked {
					toTags, toMarks, count = `{"nodes":[{"databaseId":7}]}`, `{"nodes":[{"note":3}]}`, 1
					with = append(with, label)
				} else {
					without = append(without, label)
				}
				all = append(all, fmt.Sprintf(`{"label":%q,"tags":%s,%q:%s}`, label, toTags, marks, toMarks))
				allLast = append(allLast, fmt.Sprintf(`{"label":%q,"tags":{"totalCount":%d,%s,%q:{"totalCount":%d,%s}`, label, count, toTags[1:], marks, count, toMarks[1:]))
			}
			s.wantBoth(t, "{"+list+"{nodes{label tags{nodes{databaseId}} "+marks+"{nodes{note}}}}}", fmt.Sprintf(`{%q:{"nodes":[%s]}}`, list, strings.Join(all, ",")), 3)
			s.want(t, "{"+list+"{nodes{label tags(last:1){totalCount nodes{databaseId}} "+marks+"(last:1){totalCount nodes{note}}}}}",
				fmt.Sprintf(`{%q:{"nodes":[%s]}}`, list, strings.Join(allLast, ",")))

			var aggregates []string
			for _, label := range k.labels {
				count, id, note := 0, "null", "null"
				if slices.Contains(with, label) {
					count, id, note = 1, "7", "3"
				}
				aggregates = append(aggregates, fmt.Sprintf(`{"label":%q,"tags":{"aggregate":{"count":%d,"max":{"databaseId":%s}}},%q:{"aggregate":{"count":%d,"max":{"note":%s}}}}`, label, count, id, marks, count, note))
			}
			s.wantBoth(t, "{"+list+"{nodes{label tags{aggregate{count max{databaseId}}} "+marks+"{aggregate{count max{note}}}}}}",
				fmt.Sprintf(`{%q:{"nodes":[%s]}}`, list, strings.Join(aggregates, ",")), 5)

			// Filters.
			for _, field := range []string{"tags", marks} {
				s.want(t, "{"+list+"(where:{"+field+":{some:{}}}){nodes{label}}}", fmt.Sprintf(`{%q:%s}`, list, labelNodes(with...)))
				s.want(t, "{"+list+"(where:{"+field+":{none:{}}}){nodes{label}}}", fmt.Sprintf(`{%q:%s}`, list, labelNodes(without...)))
			}
			s.want(t, fmt.Sprintf("{tags(where:{%s:{some:{label:{eq:%q}}}}){nodes{databaseId}}}", list, last), `{"tags":{"nodes":[{"databaseId":7}]}}`)
			s.want(t, fmt.Sprintf("{tags(where:{%s:{some:{label:{eq:%q}}}}){nodes{databaseId}}}", list, k.connect), `{"tags":{"nodes":[]}}`)
			s.want(t, fmt.Sprintf("{tags(where:{%s:{none:{label:{eq:%q}}}}){nodes{databaseId}}}", list, last), `{"tags":{"nodes":[{"databaseId":6}]}}`)
		})
	}
}

func TestForeignKeyTargets_Writes(t *testing.T) {
	db := newForeignKeyTargetDB(t)
	s := buildStoredKeySchema(t, db, nil)
	tag := s.ids(t, "tags", "databaseId")["7"]
	for i, k := range foreignKeyTargets {
		t.Run(k.table, func(t *testing.T) {
			one := strings.TrimSuffix(k.table, "s")
			stored := func(table, where string) []string {
				return queryStrings(t, db, "SELECT CONCAT_WS(',',"+k.local+") FROM "+one+"_"+table+" WHERE "+where+" ORDER BY 1")
			}
			ids, newTag := s.ids(t, k.table, "label"), 10+i

			s.mutate(t, fmt.Sprintf(`mutation{createTag(input:{databaseId:%d,%sConnect:[{id:%q}]}){__typename}}`, newTag, k.table, ids[k.connect]), "CreateTagSuccess")
			assert.Equal(t, []string{k.connected}, stored("tags", fmt.Sprintf("tag_id=%d", newTag)))

			connect := s.mustFieldOf(t, "Create"+k.typ+"UseInput", "Connect"+k.typ+"Input")
			s.mutate(t, fmt.Sprintf(`mutation{create%sUse(input:{databaseId:2,%s:{id:%q}}){__typename}}`, k.typ, connect, ids[k.connect]), "Create"+k.typ+"UseSuccess")
			assert.Equal(t, []string{k.connected}, stored("uses", "id=2"))

			s.mutate(t, fmt.Sprintf(`mutation{create%s(input:{%s,tagsConnect:[{id:%q}],%sMarksCreate:[{tagId:7,note:1}]}){__typename}}`,
				k.typ, k.create, tag, strings.ToLower(k.typ)), "Create"+k.typ+"Success")
			assert.Contains(t, stored("tags", "tag_id=7"), k.created)
			assert.Contains(t, stored("marks", "tag_id=7"), k.created)

			// No such row. If the ID holds the values of the foreign key, the database checks it.
			want := "InputValidationError"
			if k.refers == "id" || k.refers == "b,a" {
				want = "ConstraintError"
			}
			missing := encodeID(regexp.MustCompile(`\d+`).ReplaceAllString(string(mustDecodeID(t, ids[k.connect])), "404"))
			s.mutate(t, fmt.Sprintf(`mutation{createTag(input:{databaseId:99,%sConnect:[{id:%q}]}){__typename}}`, k.table, missing), want)
			assert.Empty(t, queryStrings(t, db, "SELECT id FROM tags WHERE id=99"))
		})
	}

	t.Run("by unique column", func(t *testing.T) {
		s.mutate(t, `mutation{createTag(input:{databaseId:50,itemsConnect:[{byCode:{code:2}}]}){__typename}}`, "CreateTagSuccess")
		assert.Equal(t, []string{"2"}, queryStrings(t, db, "SELECT v FROM item_tags WHERE tag_id=50"))

		nested := s.mustFieldOf(t, "CreateTagItemMarksNestedInput", "ConnectItemInput")
		s.mutate(t, fmt.Sprintf(`mutation{createTag(input:{databaseId:51,itemMarksCreate:[{note:1,%s:{byCode:{code:2}}}]}){__typename}}`, nested), "CreateTagSuccess")
		assert.Equal(t, []string{"2"}, queryStrings(t, db, "SELECT v FROM item_marks WHERE tag_id=51"))
	})

	// The row is read only if its ID doesn't hold the values, and always in the transaction of the mutation.
	t.Run("reads", func(t *testing.T) {
		for _, tc := range []struct {
			table, create, id string
			reads             int
		}{
			{"plains", "createPlain(input:{databaseId:60})", `["Plains",60]`, 0},
			{"items", "createItem(input:{databaseId:60,code:61})", `["Items",60]`, 1},
			{"cells", "createCell(input:{a:60,b:61})", `["Cells",60,61]`, 0},
		} {
			tx, err := s.executor.StandardExecutor.BeginTx(t.Context())
			require.NoError(t, err)
			recorder := &recordingTx{TxExecutor: tx}
			mc := resolver.NewMutationContext(recorder)
			run := func(mutation string) string {
				t.Helper()
				s.executor.statements = 0
				data, errs := s.do(resolver.WithMutationContext(t.Context(), mc), "mutation{"+mutation+"{__typename}}")
				require.Empty(t, errs)
				assert.Zero(t, s.executor.statements, "statements outside the transaction")
				return data
			}
			assert.Contains(t, run(tc.create), "Success")
			recorder.queries = nil
			assert.Contains(t, run(fmt.Sprintf("createTag(input:{databaseId:60,%sConnect:[{id:%q}]})", tc.table, encodeID(tc.id))), "Success")
			reads := slices.DeleteFunc(recorder.queries, func(query string) bool { return !strings.Contains(query, "`"+tc.table+"`") })
			assert.Len(t, reads, tc.reads, tc.table)
			require.NoError(t, tx.Rollback())
		}
	})
}

// recordingTx keeps the queries of a transaction.
type recordingTx struct {
	dbexec.TxExecutor
	queries []string
}

func (tx *recordingTx) QueryContext(ctx context.Context, query string, args ...any) (dbexec.Rows, error) {
	tx.queries = append(tx.queries, query)
	return tx.TxExecutor.QueryContext(ctx, query, args...)
}

// Linking two rows needs a value for every column of the foreign key. Without one nothing is saved.
func TestForeignKeyTargets_NullAndDefault(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE tags (id INT PRIMARY KEY)", "INSERT INTO tags VALUES (7)",
		"CREATE TABLE items (id INT PRIMARY KEY, code INT NOT NULL DEFAULT 77 UNIQUE)", "INSERT INTO items VALUES (1,1)",
		"CREATE TABLE item_tags (v INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(v,tag_id), FOREIGN KEY(v) REFERENCES items(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE blanks (id INT PRIMARY KEY, code INT UNIQUE, serial INT UNIQUE)", "INSERT INTO blanks VALUES (1,NULL,5)",
		"CREATE TABLE blank_tags (v INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(v,tag_id), FOREIGN KEY(v) REFERENCES blanks(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE blank_marks (v INT NOT NULL, tag_id INT NOT NULL, note INT, PRIMARY KEY(v,tag_id), FOREIGN KEY(v) REFERENCES blanks(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE pairs (id INT PRIMARY KEY, a INT NOT NULL, b INT, UNIQUE KEY(a,b))", "INSERT INTO pairs VALUES (1,5,NULL)",
		"CREATE TABLE uses (id INT PRIMARY KEY, v INT, a INT, b INT, item INT, CONSTRAINT uses_1 FOREIGN KEY(v) REFERENCES blanks(code), CONSTRAINT uses_2 FOREIGN KEY(a,b) REFERENCES pairs(a,b), CONSTRAINT uses_3 FOREIGN KEY(item) REFERENCES items(id))",
	)
	s := buildStoredKeySchema(t, db, nil)
	id := func(field string) string { return s.ids(t, field, "databaseId")["1"] }
	saved := func() []string {
		return queryStrings(t, db, `SELECT CONCAT('tag ',id) FROM tags UNION ALL SELECT CONCAT('item ',id,' ',code) FROM items UNION ALL SELECT CONCAT('use ',id) FROM uses
			UNION ALL SELECT CONCAT('item tag ',v,' ',tag_id) FROM item_tags UNION ALL SELECT CONCAT('blank tag ',v,' ',tag_id) FROM blank_tags
			UNION ALL SELECT CONCAT('blank mark ',v,' ',tag_id) FROM blank_marks UNION ALL SELECT CONCAT('blank ',id) FROM blanks ORDER BY 1`)
	}
	before := saved()
	blank := s.mustFieldOf(t, "CreateUseInput", "ConnectBlankInput")
	pair := s.mustFieldOf(t, "CreateUseInput", "ConnectPairInput")
	nested := s.mustFieldOf(t, "CreateItemInput", "CreateItemUsesNestedInput")
	blankUses := s.mustFieldOf(t, "CreateBlankInput", "CreateBlankUsesNestedInput")
	tag := s.ids(t, "tags", "databaseId")["7"]
	for name, input := range map[string]string{
		"to-one by id":           fmt.Sprintf(`createUse(input:{databaseId:3,%s:{id:%q}})`, blank, id("blanks")),
		"to-one by other column": fmt.Sprintf(`createUse(input:{databaseId:3,%s:{bySerial:{serial:5}}})`, blank),
		"one of two columns":     fmt.Sprintf(`createUse(input:{databaseId:3,%s:{id:%q}})`, pair, id("pairs")),
		"many-to-many, second":   fmt.Sprintf(`createTag(input:{databaseId:8,itemsConnect:[{id:%q}],blanksConnect:[{id:%q}]})`, id("items"), id("blanks")),
		"in a nested create":     fmt.Sprintf(`createItem(input:{databaseId:3,code:3,%s:[{databaseId:4,%s:{id:%q}}]})`, nested, blank, id("blanks")),
		"new row, many-to-many":  fmt.Sprintf(`createBlank(input:{databaseId:3,tagsConnect:[{id:%q}]})`, tag),
		"new row, edge list":     `createBlank(input:{databaseId:3,blankMarksCreate:[{tagId:7,note:1}]})`,
		"new row, one-to-many":   fmt.Sprintf(`createBlank(input:{databaseId:3,%s:[{databaseId:4}]})`, blankUses),
	} {
		t.Run(name, func(t *testing.T) {
			data := s.mutate(t, "mutation{"+input+"{__typename ... on MutationError{message}}}", "InputValidationError")
			assert.Contains(t, data, "has no value for")
			assert.Equal(t, before, saved())
		})
	}

	t.Run("empty list", func(t *testing.T) {
		s.mutate(t, fmt.Sprintf(`mutation{createBlank(input:{databaseId:5,tagsConnect:[],%s:[]}){__typename}}`, blankUses), "CreateBlankSuccess")
	})

	t.Run("key from a default", func(t *testing.T) {
		s.mutate(t, fmt.Sprintf(`mutation{createItem(input:{databaseId:3,tagsConnect:[{id:%q}]}){__typename}}`, tag), "CreateItemSuccess")
		assert.Equal(t, []string{"77,7"}, queryStrings(t, db, "SELECT CONCAT(v,',',tag_id) FROM item_tags"))
	})
}

func mustDecodeID(t *testing.T, id string) []byte {
	t.Helper()
	data, err := base64.StdEncoding.DecodeString(id)
	require.NoError(t, err)
	return data
}

func encodeID(raw string) string { return base64.StdEncoding.EncodeToString([]byte(raw)) }

// buildNamespaces builds a schema with two databases, called One and Two. Two comes first. Without a
// name for One, it is left out.
func buildNamespaces(t *testing.T, db *tidbcloud.TestDB, one, two string, filtersOne schemafilter.Config) storedKeySchema {
	t.Helper()
	return buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
		cfg.Databases = []schemarefresh.DatabaseBuildEntry{{Name: two, Namespace: "two", Filters: &schemafilter.Config{}}}
		if one != "" {
			cfg.Databases = append(cfg.Databases, schemarefresh.DatabaseBuildEntry{Name: one, Namespace: "one", Filters: &filtersOne})
		}
	})
}

// rows returns the nodes of a list in a namespace as JSON.
func (s storedKeySchema) rows(t *testing.T, namespace, singular, args, selection string) string {
	t.Helper()
	field := s.mustFieldOf(t, namespace+"_Query", namespace+"_"+singular+"Connection")
	data, errs := s.do(t.Context(), "{"+strings.ToLower(namespace)+"{list:"+field+args+"{nodes{"+selection+"}}}}")
	require.Empty(t, errs, selection)
	var out map[string]struct {
		List struct{ Nodes json.RawMessage }
	}
	require.NoError(t, json.Unmarshal([]byte(data), &out))
	return string(out[strings.ToLower(namespace)].List.Nodes)
}

// Two databases with the same tables. Every relationship stays in its own database.
func TestForeignKeyTargets_SameTablesInTwoDatabases(t *testing.T) {
	requireIntegrationEnv(t)
	one, two := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
	for i, db := range []*tidbcloud.TestDB{one, two} {
		// The link tables of database One have rows for pet 1, those of Two for pet 2.
		n := i + 1
		index := []string{", KEY(label)", ""}[i]
		execStatements(t, db.DB, "CREATE TABLE owners (id INT PRIMARY KEY, label VARCHAR(9)"+index+")", fmt.Sprintf("INSERT INTO owners VALUES (%d,'o%d'),(3,'other')", n, n),
			"CREATE TABLE pets (id INT PRIMARY KEY, owner_id INT, label VARCHAR(9)"+index+", FOREIGN KEY(owner_id) REFERENCES owners(id))",
			fmt.Sprintf("INSERT INTO pets VALUES (1,%d,'p1'),(2,%d,'p2')", []int{1, 3}[i], []int{3, 2}[i]),
			"CREATE TABLE toys (id INT PRIMARY KEY)", "INSERT INTO toys VALUES (1)",
			"CREATE TABLE pet_toys (pet_id INT NOT NULL, toy_id INT NOT NULL, PRIMARY KEY(pet_id,toy_id), FOREIGN KEY(pet_id) REFERENCES pets(id), FOREIGN KEY(toy_id) REFERENCES toys(id))",
			"CREATE TABLE pet_marks (pet_id INT NOT NULL, toy_id INT NOT NULL, note INT, PRIMARY KEY(pet_id,toy_id), FOREIGN KEY(pet_id) REFERENCES pets(id), FOREIGN KEY(toy_id) REFERENCES toys(id))",
			fmt.Sprintf("INSERT INTO pet_toys VALUES (%d,1)", n), fmt.Sprintf("INSERT INTO pet_marks VALUES (%d,1,%d)", n, n))
	}
	s := buildNamespaces(t, one, one.DatabaseName, two.DatabaseName, schemafilter.Config{})
	for n, ns := range map[int]string{1: "One", 2: "Two"} {
		t.Run(ns, func(t *testing.T) {
			owner := s.mustFieldOf(t, ns+"_Pet", ns+"_Owner")
			pets := s.mustFieldOf(t, ns+"_Owner", ns+"_PetConnection")
			toys := s.mustFieldOf(t, ns+"_Pet", ns+"_ToyConnection")
			marks := s.mustFieldOf(t, ns+"_Pet", ns+"_PetMarkConnection")
			pet, label := fmt.Sprintf(`[{"label":"p%d"}]`, n), fmt.Sprintf("o%d", n)
			for _, where := range []string{owner + `:{is:{label:{eq:"` + label + `"}}}`, toys + ":{some:{}}", marks + fmt.Sprintf(":{some:{note:{eq:%d}}}", n)} {
				assert.JSONEq(t, pet, s.rows(t, ns, "Pet", "(where:{"+where+"})", "label"), where)
			}
			assert.JSONEq(t, `[{"label":"`+label+`"}]`, s.rows(t, ns, "Owner", "(where:{"+pets+`:{some:{label:{eq:"p`+fmt.Sprint(n)+`"}}}})`, "label"))
			assert.JSONEq(t, fmt.Sprintf(`[{"label":"p%d",%q:{"label":%q},%q:{"nodes":[{"databaseId":1}]},%q:{"nodes":[{"note":%d}]}}]`, n, owner, label, toys, marks, n),
				s.rows(t, ns, "Pet", "(where:{"+toys+":{some:{}}})", "label "+owner+"{label} "+toys+"{nodes{databaseId}} "+marks+"{nodes{note}}"))

			list := s.mustFieldOf(t, ns+"_Query", ns+"_PetConnection")
			batched, single, statements := s.answers(t, fmt.Sprintf("{%s{%s{nodes{label %s{totalCount nodes{databaseId}} %s(last:1){totalCount nodes{note}} %s{label %s(last:1){totalCount nodes{label}}}}}}}",
				strings.ToLower(ns), list, toys, marks, owner, pets), nil)
			assert.NotContains(t, single, `"errors"`)
			assert.JSONEq(t, single, batched)
			assert.Equal(t, 8, statements)
		})
	}
}

// A foreign key to another database, with and without a table of the same name in the own one. The name of a database can have another case
// in the configuration or the foreign key.
func TestForeignKeyTargets_OtherDatabase(t *testing.T) {
	for _, sameName := range []bool{false, true} {
		for _, tc := range []struct {
			name                  string
			upperConfig, upperKey bool
		}{{"same case", false, false}, {"case in configuration", true, false}, {"case in foreign key", false, true}, {"case in both", true, true}} {
			t.Run(fmt.Sprintf("%s, same name %v", tc.name, sameName), func(t *testing.T) {
				requireIntegrationEnv(t)
				one, two := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
				upper := func(name string, yes bool) string {
					if yes {
						return strings.ToUpper(name)
					}
					return name
				}
				parts := quoteDatabaseName(upper(one.DatabaseName, tc.upperKey)) + ".parts"
				execStatements(t, one.DB, "CREATE TABLE parts (id INT PRIMARY KEY, label VARCHAR(9))", "INSERT INTO parts VALUES (1,'one')")
				if sameName {
					execStatements(t, two.DB, "CREATE TABLE parts (id INT PRIMARY KEY, label VARCHAR(9))", "INSERT INTO parts VALUES (1,'two')")
				}
				execStatements(t, two.DB, "CREATE TABLE tags (id INT PRIMARY KEY)", "INSERT INTO tags VALUES (7)",
					"CREATE TABLE uses (id INT PRIMARY KEY, part_id INT, FOREIGN KEY(part_id) REFERENCES "+parts+"(id))", "INSERT INTO uses VALUES (1,1)",
					"CREATE TABLE part_tags (part_id INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(part_id,tag_id), FOREIGN KEY(part_id) REFERENCES "+parts+"(id), FOREIGN KEY(tag_id) REFERENCES tags(id))",
					"CREATE TABLE part_marks (part_id INT NOT NULL, tag_id INT NOT NULL, note INT, PRIMARY KEY(part_id,tag_id), FOREIGN KEY(part_id) REFERENCES "+parts+"(id), FOREIGN KEY(tag_id) REFERENCES tags(id))",
					"INSERT INTO part_marks VALUES (1,7,3)")
				s := buildNamespaces(t, one, upper(one.DatabaseName, tc.upperConfig), upper(two.DatabaseName, tc.upperConfig), schemafilter.Config{})

				part := s.mustFieldOf(t, "Two_Use", "One_Part")
				want := fmt.Sprintf(`[{"databaseId":1,%q:{"label":"one"}}]`, part)
				assert.JSONEq(t, want, s.rows(t, "Two", "Use", "", "databaseId "+part+"{label}"))
				assert.JSONEq(t, want, s.rows(t, "Two", "Use", "(where:{"+part+`:{is:{label:{eq:"one"}}}})`, "databaseId "+part+"{label}"))
				assert.JSONEq(t, `[]`, s.rows(t, "Two", "Use", "(where:{"+part+`:{is:{label:{eq:"two"}}}})`, "databaseId"))

				connect := s.mustFieldOf(t, "CreateTwo_UseInput", "ConnectOne_PartInput")
				s.mutate(t, fmt.Sprintf(`mutation{two{createTwo_Use(input:{databaseId:2,%s:{id:%q}}){__typename}}}`, connect, encodeID(`["One_Part",1]`)), "CreateTwo_UseSuccess")
				assert.Equal(t, []string{"1"}, queryStrings(t, two, "SELECT part_id FROM uses WHERE id=2"))

				// The junction tables don't connect the tags with a table that only has the same name.
				mark := s.mustFieldOf(t, "Two_PartMark", "One_Part")
				assert.JSONEq(t, fmt.Sprintf(`[{"note":3,%q:{"label":"one"}}]`, mark), s.rows(t, "Two", "PartMark", "", "note "+mark+"{label}"))
				for field, typ := range s.signatures() {
					owner, _, _ := strings.Cut(field, ".")
					typ = strings.Trim(typ, "[]!")
					switch owner {
					case "Two_Tag", "CreateTwo_TagInput", "Two_TagWhere":
						assert.NotContains(t, typ, "Two_PartConnection", field)
						assert.NotContains(t, typ, "ConnectTwo_PartInput", field)
						assert.NotContains(t, typ, "Two_PartWhere", field)
					case "Two_Part", "CreateTwo_PartInput", "Two_PartWhere":
						for _, other := range []string{"Two_Tag", "Two_PartMark", "Two_UseConnection"} {
							assert.NotContains(t, typ, other, field)
						}
					}
				}
			})
		}
	}
}

// A foreign key to a table that isn't in the schema has no relationship, also if the own database has a table of that name.
func TestForeignKeyTargets_TableNotInSchema(t *testing.T) {
	for _, denied := range []bool{false, true} {
		for _, sameName := range []bool{false, true} {
			t.Run(fmt.Sprintf("denied %v, same name %v", denied, sameName), func(t *testing.T) {
				requireIntegrationEnv(t)
				one, two := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
				execStatements(t, one.DB, "CREATE TABLE parts (id INT PRIMARY KEY)", "CREATE TABLE misc (id INT PRIMARY KEY)", "INSERT INTO parts VALUES (1)")
				if sameName {
					execStatements(t, two.DB, "CREATE TABLE parts (id INT PRIMARY KEY)")
				}
				execStatements(t, two.DB, "CREATE TABLE uses (id INT PRIMARY KEY, part_id INT NOT NULL, FOREIGN KEY(part_id) REFERENCES "+quoteDatabaseName(one.DatabaseName)+".parts(id))")
				name := one.DatabaseName
				if !denied {
					name = ""
				}
				s := buildNamespaces(t, two, name, two.DatabaseName, schemafilter.Config{DenyTables: []string{"parts"}})
				got := map[string]string{}
				for field, typ := range s.signatures() {
					if owner, name, _ := strings.Cut(field, "."); owner == "Two_Use" || owner == "CreateTwo_UseInput" || owner == "Two_UseWhere" && strings.Contains(strings.ToLower(name), "part") {
						got[field] = typ
					}
				}
				assert.Equal(t, map[string]string{"Two_Use.id": "ID!", "Two_Use.databaseId": "Int!", "Two_Use.partId": "Int!", "Two_UseWhere.partId": "IntFilter",
					"CreateTwo_UseInput.databaseId": "Int!", "CreateTwo_UseInput.partId": "Int!"}, got)
			})
		}
	}
}

// Only one of two tables with the same name has a usable key, so only connecting to that one is possible.
func TestForeignKeyTargets_SameNameOtherKey(t *testing.T) {
	for _, usable := range []bool{false, true} {
		t.Run(fmt.Sprintf("usable %v", usable), func(t *testing.T) {
			requireIntegrationEnv(t)
			one, two := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
			key := map[bool]string{true: "CREATE TABLE parts (code INT PRIMARY KEY, label VARCHAR(9))", false: "CREATE TABLE parts (code INT, label VARCHAR(9), KEY(code))"}
			execStatements(t, one.DB, key[usable], "INSERT INTO parts VALUES (1,'one')")
			execStatements(t, two.DB, key[!usable], "INSERT INTO parts VALUES (1,'two')",
				"CREATE TABLE uses (id INT PRIMARY KEY, part_id INT NOT NULL, FOREIGN KEY(part_id) REFERENCES "+quoteDatabaseName(one.DatabaseName)+".parts(code))", "INSERT INTO uses VALUES (1,1)")
			s := buildNamespaces(t, one, strings.ToUpper(one.DatabaseName), two.DatabaseName, schemafilter.Config{})
			part := s.mustFieldOf(t, "Two_Use", "One_Part")
			assert.JSONEq(t, fmt.Sprintf(`[{%q:{"label":"one"}}]`, part), s.rows(t, "Two", "Use", "", part+"{label}"))
			assert.Equal(t, usable, s.fieldOf(t, "CreateTwo_UseInput", "ConnectOne_PartInput") != "")
			assert.Equal(t, map[bool]string{true: "Int", false: "Int!"}[usable], s.signatures()["CreateTwo_UseInput.partId"])
		})
	}
}

// A junction table whose foreign key refers to a hidden column isn't used for relationships, also if the database name has another case.
func TestForeignKeyTargets_HiddenColumn(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE tags (id INT PRIMARY KEY)", "INSERT INTO tags VALUES (7)",
		"CREATE TABLE items (id INT PRIMARY KEY, code INT NOT NULL UNIQUE, label VARCHAR(9))", "INSERT INTO items VALUES (1,2,'one'),(2,1,'two')",
		"CREATE TABLE cells (a INT, b INT, x INT NOT NULL, y INT NOT NULL, PRIMARY KEY(a,b), UNIQUE KEY(x,y))", "INSERT INTO cells VALUES (1,2,2,1)",
		"CREATE TABLE item_tags (v INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(v,tag_id), FOREIGN KEY(v) REFERENCES items(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE item_marks (v INT NOT NULL, tag_id INT NOT NULL, note INT, PRIMARY KEY(v,tag_id), FOREIGN KEY(v) REFERENCES items(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE cell_marks (v INT NOT NULL, w INT NOT NULL, tag_id INT NOT NULL, note INT, PRIMARY KEY(v,w,tag_id), FOREIGN KEY(v,w) REFERENCES cells(x,y), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"INSERT INTO item_tags VALUES (1,7)", "INSERT INTO item_marks VALUES (1,7,3)", "INSERT INTO cell_marks VALUES (2,1,7,4)")
	for _, name := range []string{db.DatabaseName, strings.ToUpper(db.DatabaseName)} {
		for _, hidden := range [][]string{{"y"}, {"x", "y"}} {
			filters := denyColumns(map[string][]string{"items": {"code"}, "cells": hidden})
			s := buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
				cfg.Databases = []schemarefresh.DatabaseBuildEntry{{Name: name, Namespace: "one", Filters: &filters}}
			})
			for _, typ := range []string{"One_TagConnection", "One_ItemMarkConnection"} {
				assert.Empty(t, s.fieldOf(t, "One_Item", typ))
			}
			assert.Empty(t, s.fieldOf(t, "One_Cell", "One_CellMarkConnection"))
			assert.Empty(t, s.fieldOf(t, "One_Tag", "One_ItemConnection"))
			assert.Empty(t, s.fieldOf(t, "CreateOne_TagInput", "ConnectOne_ItemInput"))
			assert.Empty(t, s.fieldOf(t, "One_TagWhere", "One_ItemWhereToManyRelationFilter"))
			items := s.mustFieldOf(t, "One_Tag", "One_ItemMarkConnection")
			assert.JSONEq(t, fmt.Sprintf(`[{%q:{"nodes":[{"note":3}]}}]`, items), s.rows(t, "One", "Tag", "", items+"{nodes{note}}"))
		}
	}
}

// A role that can't read a column that a junction table refers to gets a schema without these relationships.
func TestForeignKeyTargets_Role(t *testing.T) {
	requireDisposableTiDB(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE tags (id INT PRIMARY KEY)", "INSERT INTO tags VALUES (7)",
		"CREATE TABLE items (id INT PRIMARY KEY, code INT NOT NULL UNIQUE, label VARCHAR(9))", "INSERT INTO items VALUES (1,2,'one'),(2,1,'two')",
		"CREATE TABLE item_marks (v INT NOT NULL, tag_id INT NOT NULL, note INT, PRIMARY KEY(v,tag_id), FOREIGN KEY(v) REFERENCES items(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"INSERT INTO item_marks VALUES (1,7,3)")
	const all, some = "foreign_key_all", "foreign_key_some"
	cleanUp := []string{"DROP USER IF EXISTS " + all, "DROP USER IF EXISTS " + some}
	runSQL(t, db, cleanUp...)
	t.Cleanup(func() { runSQL(t, db, cleanUp...) })
	table := func(name string) string { return quoteDatabaseName(db.DatabaseName) + "." + name }
	runSQL(t, db, "CREATE USER "+all, "CREATE USER "+some, "GRANT SELECT ON "+quoteDatabaseName(db.DatabaseName)+".* TO "+all,
		"GRANT SELECT ON "+table("tags")+" TO "+some, "GRANT SELECT ON "+table("item_marks")+" TO "+some, "GRANT SELECT(id,label) ON "+table("items")+" TO "+some)
	for _, user := range []string{all, some} {
		pool := openPool(t, limitedConnector(t, db, 10*time.Second, func(cfg *mysql.Config) { cfg.User, cfg.Passwd = user, "" }))
		s := buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) { cfg.Queryer = pool })
		marks := s.fieldOf(t, "Items", "ItemMarksConnection")
		if user == some {
			assert.Empty(t, marks)
			continue
		}
		require.NotEmpty(t, marks)
		s.want(t, "{items{nodes{label "+marks+"{nodes{note}}}}}", fmt.Sprintf(`{"items":{"nodes":[{"label":"one",%q:{"nodes":[]}},{"label":"two",%q:{"nodes":[{"note":3}]}}]}}`, marks, marks))
	}
}

// A relationship that is left out keeps its name, so the other ones have the names that they would have with it. Junction tables are in no
// fixed order, so the schema is built several times.
func TestForeignKeyTargets_Names(t *testing.T) {
	requireIntegrationEnv(t)
	one, two := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
	execStatements(t, one.DB, "CREATE TABLE parts (id INT PRIMARY KEY)")
	// Parts of Two get a field called tags from the junction table, which is left out, and from the foreign key of tags in One.
	execStatements(t, two.DB, "CREATE TABLE parts (id INT PRIMARY KEY, label VARCHAR(9))", "INSERT INTO parts VALUES (1,'two')",
		"CREATE TABLE tags (id INT PRIMARY KEY)",
		"CREATE TABLE part_tags (part_id INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(part_id,tag_id), FOREIGN KEY(part_id) REFERENCES "+quoteDatabaseName(one.DatabaseName)+".parts(id), FOREIGN KEY(tag_id) REFERENCES tags(id))")
	execStatements(t, one.DB, "CREATE TABLE tags (id INT PRIMARY KEY, part_id INT, FOREIGN KEY(part_id) REFERENCES "+quoteDatabaseName(two.DatabaseName)+".parts(id))", "INSERT INTO tags VALUES (7,1)")
	var first map[string]string
	for range 10 {
		s := buildNamespaces(t, one, one.DatabaseName, two.DatabaseName, schemafilter.Config{})
		if first == nil {
			first = s.signatures()
		}
		require.Equal(t, first, s.signatures())
		tags := s.mustFieldOf(t, "Two_Part", "One_TagConnection")
		assert.Equal(t, "tagsRel", tags)
		assert.JSONEq(t, fmt.Sprintf(`[{"label":"two",%q:{"nodes":[{"databaseId":7}]}}]`, tags), s.rows(t, "Two", "Part", "", "label "+tags+"{nodes{databaseId}}"))
	}
}
