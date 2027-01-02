//go:build integration
// +build integration

package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The case tables in stored_keys_test.go and key_formats_test.go have SET keys too. These tests cover what only a SET can get wrong.

func TestSetKeyLookups(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	const set = "SET('z','a','m')"
	execStatements(t, db.DB,
		"CREATE TABLE marks (code "+set+" PRIMARY KEY, label INT NOT NULL)", "INSERT INTO marks VALUES ('',10),('z',20),('a',30),('z,a',40)",
		"CREATE TABLE things (id INT PRIMARY KEY, flags "+set+" UNIQUE, label INT NOT NULL)", "INSERT INTO things VALUES (1,'',10),(2,'z',20),(3,'a',30),(4,'z,a',40),(5,NULL,50)",
		"CREATE TABLE parts (code "+set+" NOT NULL, n INT NOT NULL, label INT NOT NULL, PRIMARY KEY(code,n))", "INSERT INTO parts VALUES ('z',1,10),('a',1,20),('z,a',1,30),('z,a',2,40)",
		"CREATE TABLE kids (id INT PRIMARY KEY, part_code "+set+", part_n INT, FOREIGN KEY(part_code,part_n) REFERENCES parts(code,n))", "INSERT INTO kids VALUES (1,'z,a',2),(2,'z',1),(3,NULL,NULL)")
	for _, mode := range batchDriverModes {
		t.Run(mode.name, func(t *testing.T) {
			schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
			s := storedKeySchema{schema, executor}
			// The labels can be given in any order, and more than once.
			for _, tc := range []struct {
				labels string
				want   int
			}{{"[]", 10}, {"[Z]", 20}, {"[A]", 30}, {"[Z,A]", 40}, {"[A,Z]", 40}, {"[A,Z,A]", 40}} {
				s.want(t, "{mark_by_code(code:"+tc.labels+"){label}}", fmt.Sprintf(`{"mark_by_code":{"label":%d}}`, tc.want))
				s.want(t, "{thing_by_flags(flags:"+tc.labels+"){label}}", fmt.Sprintf(`{"thing_by_flags":{"label":%d}}`, tc.want))
			}
			s.want(t, "{mark_by_code(code:[M]){label} thing_by_flags(flags:[Z,M]){label}}", `{"mark_by_code":null,"thing_by_flags":null}`)
			s.want(t, "{part_by_code_n(code:[A,Z],n:2){label code}}", `{"part_by_code_n":{"label":40,"code":["Z","A"]}}`)
			s.want(t, `{part(id:"`+encodeStored(`["Parts","z,a",1]`)+`"){label id}}`, `{"part":{"label":30,"id":"`+encodeStored(`["Parts","z,a",1]`)+`"}}`)
			s.wantBoth(t, "{kids{nodes{databaseId partCodeRef{label}}}}", `{"kids":{"nodes":[{"databaseId":1,"partCodeRef":{"label":40}},{"databaseId":2,"partCodeRef":{"label":10}},{"databaseId":3,"partCodeRef":null}]}}`, 2)
			s.want(t, "{things(where:{flags:{eq:[A,Z]}}){nodes{label}}}", `{"things":{"nodes":[{"label":40}]}}`)
			// TiDB compares a SET as text here.
			s.wantBoth(t, "{marks{aggregate{min{code} max{code} countDistinct{code}}}}", `{"marks":{"aggregate":{"min":{"code":[]},"max":{"code":["Z","A"]},"countDistinct":{"code":4}}}}`, 2)
			s.want(t, "{things(where:{databaseId:{eq:5}}){nodes{flags} aggregate{max{flags}}}}", `{"things":{"nodes":[{"flags":null}],"aggregate":{"max":{"flags":null}}}}`)
		})
	}
}

func TestSetKeyWrites(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE marks (code SET('z','a','m') PRIMARY KEY, label INT NOT NULL)", "INSERT INTO marks VALUES ('',10),('z',20),('a',30),('z,a',40)",
		"CREATE TABLE notes (id INT PRIMARY KEY, mark_code SET('z','a','m') NOT NULL, FOREIGN KEY(mark_code) REFERENCES marks(code))",
		"CREATE TABLE things (id INT PRIMARY KEY, flags SET('z','a','m') NOT NULL UNIQUE, label INT NOT NULL)", "INSERT INTO things VALUES (1,'z',10),(2,'a',20),(3,'z,a',30)",
		"CREATE TABLE uses (id INT PRIMARY KEY, thing_flags SET('z','a','m') NOT NULL, FOREIGN KEY(thing_flags) REFERENCES things(flags))",
		"CREATE TABLE parts (code SET('z','a','m') NOT NULL, n INT NOT NULL, label INT NOT NULL, PRIMARY KEY(code,n))", "INSERT INTO parts VALUES ('',1,10),('z',1,20),('z,a',1,30),('z,a',2,40)",
		// The same labels in another order. TiDB checks this key by the stored number, and a join compares the text.
		"CREATE TABLE swaps (id INT PRIMARY KEY, mark_code SET('a','m','z'), FOREIGN KEY(mark_code) REFERENCES marks(code))")
	s := buildStoredKeySchema(t, db, nil)

	created := s.mutate(t, `mutation{createMark(input:{code:[M,A],label:50,notesCreate:[{databaseId:1}]}){__typename ... on CreateMarkSuccess{mark{id code notes{nodes{databaseId markCode}}}}}}`, "CreateMarkSuccess")
	assert.Contains(t, created, `"id":"`+encodeStored(`["Marks","a,m"]`)+`"`)
	assert.Contains(t, created, `"code":["A","M"]`)
	assert.Contains(t, created, `"notes":{"nodes":[{"databaseId":1,"markCode":["A","M"]}]}`)

	used := s.mutate(t, `mutation{createUse(input:{databaseId:1,thingFlagsRefConnect:{byFlags:{flags:[A,Z]}}}){__typename ... on CreateUseSuccess{use{thingFlagsRef{label}}}}}`, "CreateUseSuccess")
	assert.Contains(t, used, `"label":30`)
	assert.Equal(t, []string{"z,a"}, queryStrings(t, db, "SELECT thing_flags FROM uses"))

	// Deleting shows the key of the row that is gone.
	for _, tc := range []struct{ key, n, code, left string }{{"z,a", "1", `["Z","A"]`, "10 20 40"}, {"", "1", `[]`, "20 40"}} {
		deleted := s.mutate(t, `mutation{deletePart(id:"`+encodeStored(`["Parts","`+tc.key+`",`+tc.n+`]`)+`"){__typename ... on DeletePartSuccess{id code n}}}`, "DeletePartSuccess")
		assert.Contains(t, deleted, `"code":`+tc.code)
		assert.Equal(t, strings.Fields(tc.left), queryStrings(t, db, "SELECT label FROM parts ORDER BY label"))
	}
	s.mutate(t, `mutation{deletePart(id:"`+encodeStored(`["Parts","a,z",2]`)+`"){__typename}}`, "NotFoundError")

	connect := func(id int, key, result string) {
		s.mutate(t, fmt.Sprintf(`mutation{createSwap(input:{databaseId:%d,markCodeRefConnect:{id:"%s"}}){__typename}}`, id, encodeStored(`["Marks","`+key+`"]`)), result)
	}
	// Connecting stores the labels of the chosen row, or fails if no row has their number in this table.
	connect(1, "a", "CreateSwapSuccess")
	connect(2, "a,m", "CreateSwapSuccess")
	connect(3, "z", "ConstraintError")
	connect(4, "z,a", "ConstraintError")
	// A new row whose own key has the connected labels is found again, so they have to be in the order of its table.
	execStatements(t, db.DB, "INSERT INTO marks VALUES ('z,m',60)", "CREATE TABLE ranks (mark_code SET('a','m','z') NOT NULL, n INT NOT NULL, PRIMARY KEY(mark_code,n), FOREIGN KEY(mark_code) REFERENCES marks(code))")
	ranks := buildStoredKeySchema(t, db, nil)
	ranked := ranks.mutate(t, `mutation{createRank(input:{n:1,markCodeRefConnect:{id:"`+encodeStored(`["Marks","z,a"]`)+`"}}){__typename ... on CreateRankSuccess{rank{id markCode markCodeRef{label}}}}}`, "CreateRankSuccess")
	assert.Contains(t, ranked, `"id":"`+encodeStored(`["Ranks","a,z",1]`)+`"`)
	assert.Contains(t, ranked, `"markCode":["A","Z"],"markCodeRef":null`, "the labels read differently, so a join doesn't find the mark either")
	execStatements(t, db.DB, "DROP TABLE ranks", "DELETE FROM marks WHERE label=60")

	// TiDB accepts this one, because its number is that of the mark 'a'. No mark has these labels, so a join finds none.
	execStatements(t, db.DB, "INSERT INTO swaps VALUES (5,'m')")
	assert.Equal(t, []string{"a", "a,m", "m"}, queryStrings(t, db, "SELECT mark_code FROM swaps ORDER BY id"))
	require.Equal(t, []string{"1", "2"}, queryStrings(t, db, "SELECT s.id FROM swaps s JOIN marks m ON m.code=s.mark_code ORDER BY s.id"))
	s.wantBoth(t, "{swaps{nodes{databaseId markCode markCodeRef{label}}}}", `{"swaps":{"nodes":[{"databaseId":1,"markCode":["A"],"markCodeRef":{"label":30}},{"databaseId":2,"markCode":["A","M"],"markCodeRef":{"label":50}},{"databaseId":5,"markCode":["M"],"markCodeRef":null}]}}`, 2)
	s.wantBoth(t, "{marks{nodes{label swaps{nodes{databaseId}}}}}",
		`{"marks":{"nodes":[{"label":10,"swaps":{"nodes":[]}},{"label":20,"swaps":{"nodes":[]}},{"label":30,"swaps":{"nodes":[{"databaseId":1}]}},{"label":40,"swaps":{"nodes":[]}},{"label":50,"swaps":{"nodes":[{"databaseId":2}]}}]}}`, 2)
}

func TestSetPagingWithOtherColumns(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	const set = "SET('z','a','m')"
	execStatements(t, db.DB,
		"CREATE TABLE items (id INT PRIMARY KEY, kind "+set+", label INT NOT NULL, KEY(kind,label))",
		"INSERT INTO items VALUES (1,NULL,10),(2,NULL,20),(3,'',30),(4,'',40),(5,'z',50),(6,'a',60),(7,'a',70),(8,'z,a',80),(9,'m',90),(10,'a,m',100)",
		"CREATE TABLE owners (id INT PRIMARY KEY)", "INSERT INTO owners VALUES (1),(2)",
		"CREATE TABLE kinds (code "+set+" PRIMARY KEY, label INT NOT NULL)", "INSERT INTO kinds VALUES ('',10),('z',20),('a',30),('z,a',40),('m',50)",
		"CREATE TABLE owner_kinds (owner_id INT NOT NULL, kind_code "+set+" NOT NULL, PRIMARY KEY(owner_id,kind_code), FOREIGN KEY(owner_id) REFERENCES owners(id), FOREIGN KEY(kind_code) REFERENCES kinds(code))",
		"INSERT INTO owner_kinds SELECT 1, code FROM kinds", "INSERT INTO owner_kinds VALUES (2,'z,a')")
	for _, mode := range batchDriverModes {
		t.Run(mode.name, func(t *testing.T) {
			schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
			s := storedKeySchema{schema, executor}
			for _, tc := range []struct {
				order   string
				forward []int
			}{
				{"{kind:ASC},{label:ASC}", []int{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}},
				{"{kind:DESC},{label:DESC}", []int{100, 90, 80, 70, 60, 50, 40, 30, 20, 10}},
				{"{kind:ASC},{label:DESC}", []int{20, 10, 40, 30, 50, 70, 60, 80, 90, 100}},
				{"{kind:DESC},{label:ASC}", []int{100, 90, 80, 60, 70, 50, 30, 40, 10, 20}},
				{"{kind:ASC}", []int{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}},
			} {
				args := ",orderBy:[" + tc.order + "],orderByPolicy:ALLOW_NON_PREFIX"
				backwards := slices.Clone(tc.forward)
				slices.Reverse(backwards)
				assert.Equal(t, tc.forward, s.pageLabels(t, "items", "first", "after", args, 10), "%s forward", tc.order)
				assert.Equal(t, backwards, s.pageLabels(t, "items", "last", "before", args, 10), "%s backward", tc.order)
			}

			for _, list := range []struct {
				size, position string
				expected       []int
			}{{"first", "after", []int{10, 20, 30, 40, 50}}, {"last", "before", []int{50, 40, 30, 20, 10}}} {
				labels, at := []int{}, ""
				for range 7 {
					data, errs := s.do(t.Context(), `{owner(id:"`+encodeStored(`["Owners",1]`)+`"){kinds(`+list.size+`:1`+at+`){edges{cursor node{label}}}}}`)
					require.Empty(t, errs)
					var out struct {
						Owner struct {
							Kinds struct{ Edges []storedKeyEdge }
						}
					}
					require.NoError(t, json.Unmarshal([]byte(data), &out))
					if len(out.Owner.Kinds.Edges) == 0 {
						break
					}
					labels = append(labels, out.Owner.Kinds.Edges[0].Node.Label)
					at = `,` + list.position + `:"` + out.Owner.Kinds.Edges[0].Cursor + `"`
				}
				assert.Equal(t, list.expected, labels, "many to many, %s", list.size)
			}
		})
	}
}

// TestConnectWithOtherLabelOrder connects by the ID of a row that is gone. TiDB checks these foreign keys by position, and finds another
// row at that position, so the server has to notice.
func TestConnectWithOtherLabelOrder(t *testing.T) {
	requireIntegrationEnv(t)
	for _, typ := range []string{"ENUM", "SET"} {
		for _, mode := range batchDriverModes {
			t.Run(typ+"/"+mode.name, func(t *testing.T) {
				db := tidbcloud.NewTestDB(t)
				child := typ + "('a','m','z')"
				execStatements(t, db.DB, "CREATE TABLE owners (code "+typ+"('z','a','m') PRIMARY KEY, label INT NOT NULL)", "INSERT INTO owners VALUES ('a',10),('m',20)",
					"CREATE TABLE homes (id INT PRIMARY KEY)", "CREATE TABLE tags (id INT PRIMARY KEY)",
					"CREATE TABLE pets (id INT PRIMARY KEY, home_id INT, owner_code "+child+" NOT NULL, FOREIGN KEY(home_id) REFERENCES homes(id), FOREIGN KEY(owner_code) REFERENCES owners(code))",
					"CREATE TABLE owner_tags (owner_code "+child+" NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(owner_code,tag_id), FOREIGN KEY(owner_code) REFERENCES owners(code), FOREIGN KEY(tag_id) REFERENCES tags(id))")
				schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
				s := storedKeySchema{schema, executor}
				creates := []string{
					`createPet(input:{databaseId:1,ownerCodeRefConnect:{id:"%s"}})`,
					`createHome(input:{databaseId:1,petsCreate:[{databaseId:2,ownerCodeRefConnect:{id:"%s"}}]})`,
					`createTag(input:{databaseId:1,ownersConnect:[{id:"%s"}]})`,
				}
				saved := func() []string {
					return queryStrings(t, db, "SELECT CONCAT('pet ',owner_code) FROM pets UNION ALL SELECT CONCAT('tag ',owner_code) FROM owner_tags UNION ALL SELECT 'home' FROM homes UNION ALL SELECT 'tag' FROM tags")
				}
				m := encodeStored(`["Owners","m"]`)
				execStatements(t, db.DB, "DELETE FROM owners WHERE code='m'", "INSERT INTO pets VALUES (9,NULL,'m')", "DELETE FROM pets") // TiDB accepts an m without an owner
				for _, create := range creates {
					s.mutate(t, "mutation{"+fmt.Sprintf(create, m)+"{__typename}}", "InputValidationError")
					assert.Empty(t, saved(), create)
				}
				execStatements(t, db.DB, "INSERT INTO owners VALUES ('m',20)")
				for i, create := range creates {
					s.mutate(t, "mutation{"+fmt.Sprintf(create, m)+"{__typename}}", []string{"CreatePetSuccess", "CreateHomeSuccess", "CreateTagSuccess"}[i])
				}
				assert.ElementsMatch(t, []string{"pet m", "pet m", "tag m", "home", "tag"}, saved())
				s.wantBoth(t, "{pets{nodes{ownerCodeRef{label}}}}", `{"pets":{"nodes":[{"ownerCodeRef":{"label":20}},{"ownerCodeRef":{"label":20}}]}}`, 2)
			})
		}
	}
}

// TestMissingParent has children whose parent isn't found. With and without batching, that is null and not an error.
func TestMissingParent(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range []struct{ name, parent, child, parents, children string }{
		// TiDB accepts the second child, because its number is that of the first parent.
		{"enum", "ENUM('z','a','m')", "ENUM('a','m','z')", "('z',10),('m',20)", "(1,'z'),(2,'a')"},
		{"set", "SET('z','a','m')", "SET('a','m','z')", "('z',10),('z,a',20),('m',30)", "(1,'z'),(2,'a')"},
		{"orphan", "INT", "INT", "(1,10)", "(1,1),(2,2)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			db.DB.SetMaxOpenConns(1)
			execStatements(t, db.DB, "CREATE TABLE owners (code "+tc.parent+" PRIMARY KEY, label INT NOT NULL)", "INSERT INTO owners VALUES "+tc.parents,
				"CREATE TABLE pets (id INT PRIMARY KEY, owner_code "+tc.child+" NOT NULL, FOREIGN KEY(owner_code) REFERENCES owners(code))")
			if tc.name == "orphan" {
				execStatements(t, db.DB, "SET foreign_key_checks=0")
			}
			execStatements(t, db.DB, "INSERT INTO pets VALUES "+tc.children, "SET foreign_key_checks=1")
			s := buildStoredKeySchema(t, db, nil)
			s.wantBoth(t, "{pets{nodes{databaseId ownerCodeRef{label}}}}", `{"pets":{"nodes":[{"databaseId":1,"ownerCodeRef":{"label":10}},{"databaseId":2,"ownerCodeRef":null}]}}`, 2)
		})
	}
}

// TestSetManyLabels pages by a column with 64 labels. TiDB compares a SET with a number as floating point, which is exact for the first 53.
func TestSetManyLabels(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	var labels []string
	for i := range 64 {
		labels = append(labels, fmt.Sprintf("'m%d'", i+1))
	}
	columns := "(id INT PRIMARY KEY, code SET(" + strings.Join(labels, ",") + ") NOT NULL, label INT NOT NULL, KEY(code))"
	execStatements(t, db.DB,
		"CREATE TABLE wides "+columns, "INSERT INTO wides VALUES (1,'m1',10),(2,'m2',20),(3,'m53',30),(4,'m1,m53',40),(5,'m54',50),(6,'m1,m54',60),(7,'m64',70),(8,'m1,m64',80)",
		"CREATE TABLE fulls "+columns, "INSERT INTO fulls VALUES (1,'m1',10),(2,'m2',20),(3,CAST(-1 AS UNSIGNED),30)")
	require.Equal(t, []string{"10", "20", "30", "40", "50", "60", "70", "80"}, queryStrings(t, db, "SELECT label FROM wides ORDER BY code"))
	for _, mode := range batchDriverModes {
		schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
		s := storedKeySchema{schema, executor}
		edges := s.edges(t, "wides", "(orderBy:{code:ASC})")
		require.Len(t, edges, 8)
		for i, edge := range edges {
			for _, tc := range []struct {
				size, position, order string
				left                  []storedKeyEdge
			}{{"first", "after", "ASC", edges[i+1:]}, {"last", "before", "ASC", edges[:i]}} {
				query := fmt.Sprintf(`{wides(%s:9,%s:"%s",orderBy:{code:%s}){nodes{label}}}`, tc.size, tc.position, edge.Cursor, tc.order)
				if i >= 4 {
					data, errs := s.do(t.Context(), query)
					assert.Contains(t, errs, "after the first 53", "%s: %s", query, data)
					continue
				}
				want := []string{}
				for _, l := range tc.left {
					want = append(want, fmt.Sprintf(`{"label":%d}`, l.Node.Label))
				}
				s.want(t, query, `{"wides":{"nodes":[`+strings.Join(want, ",")+`]}}`)
			}
		}
		// TiDB can't compare a value with all 64 labels with any number. That is an error, not a page without the row.
		var count int
		require.ErrorContains(t, db.DB.QueryRow("SELECT COUNT(*) FROM fulls WHERE code > 1").Scan(&count), "1690")
		first := s.edges(t, "fulls", "(first:1,orderBy:{code:ASC})")
		_, errs := s.do(t.Context(), `{fulls(after:"`+first[0].Cursor+`",orderBy:{code:ASC}){nodes{label}}}`)
		assert.NotEmpty(t, errs)
	}
}

// TestSetEmptyLabel has columns whose first label is empty. TiDB stores that label as 1 and no label as 0, and both read as an empty text.
// Keys and relationships with such a column aren't used.
func TestSetEmptyLabel(t *testing.T) {
	requireIntegrationEnv(t)
	main, other := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
	const empty, plain = "SET('','a')", "SET('a')"
	parents := quoteDatabaseName(main.DatabaseName) + ".parents"
	execStatements(t, main.DB,
		"CREATE TABLE parents (id INT PRIMARY KEY, code "+empty+" NOT NULL, n INT NOT NULL, label INT NOT NULL, UNIQUE KEY code(code), UNIQUE KEY pair(code,n), UNIQUE KEY n(n))", "INSERT INTO parents VALUES (1,0,1,10),(2,1,2,20),(3,2,3,30)",
		"CREATE TABLE blanks (code "+empty+" PRIMARY KEY, label INT NOT NULL)", "INSERT INTO blanks VALUES (0,10),(1,20)",
		// A foreign key with the empty label on both sides, and two with it only in the column that they refer to.
		"CREATE TABLE boths (id INT PRIMARY KEY, code "+empty+", CONSTRAINT both_parent FOREIGN KEY(code) REFERENCES parents(code))", "INSERT INTO boths VALUES (1,1)",
		"CREATE TABLE singles (id INT PRIMARY KEY, code "+plain+", parent_n INT, FOREIGN KEY(code) REFERENCES parents(code), FOREIGN KEY(parent_n) REFERENCES parents(n))", "INSERT INTO singles VALUES (1,'',2)",
		"CREATE TABLE pairs (id INT PRIMARY KEY, code "+plain+", parent_n INT, FOREIGN KEY(code,parent_n) REFERENCES parents(code,n))", "INSERT INTO pairs VALUES (1,'',1)",
		"CREATE TABLE tags (id INT PRIMARY KEY)", "INSERT INTO tags VALUES (1)",
		"CREATE TABLE parent_tags (code "+plain+" NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(code,tag_id), FOREIGN KEY(code) REFERENCES parents(code), FOREIGN KEY(tag_id) REFERENCES tags(id))", "INSERT INTO parent_tags VALUES ('',1)",
		"CREATE TABLE parent_marks (code "+plain+" NOT NULL, tag_id INT NOT NULL, note INT NOT NULL, PRIMARY KEY(code,tag_id), FOREIGN KEY(code) REFERENCES parents(code), FOREIGN KEY(tag_id) REFERENCES tags(id))", "INSERT INTO parent_marks VALUES ('',1,5)",
		"CREATE TABLE plains (id INT PRIMARY KEY, code "+empty+" NOT NULL, label INT NOT NULL, KEY(code))", "INSERT INTO plains VALUES (1,0,10),(2,1,20),(3,2,30),(4,3,40)")
	execStatements(t, other.DB, "CREATE TABLE fars (id INT PRIMARY KEY, code "+plain+", FOREIGN KEY(code) REFERENCES "+parents+"(code))", "INSERT INTO fars VALUES (1,'')")

	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	s := buildStoredKeySchema(t, main, func(cfg *schemarefresh.BuildSchemaConfig) {
		cfg.Databases = append(cfg.Databases, schemarefresh.DatabaseBuildEntry{Name: other.DatabaseName, Namespace: "far"})
		cfg.Databases[0].Namespace = "near"
	})
	slog.SetDefault(previous)
	got := map[string]int{}
	for line := range strings.Lines(logs.String()) {
		var entry struct {
			Msg, Table, Key string
			Remote          string `json:"remote_table"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		switch entry.Msg {
		case "key is not used because it has a SET column with an empty label":
			got[entry.Table+" "+entry.Key]++
		case "relationship is left out because its key has a SET column with an empty label":
			got[entry.Table+" to "+entry.Remote]++
		}
	}
	assert.Equal(t, map[string]int{
		"parents code": 1, "parents pair": 1, "blanks PRIMARY": 1, "boths both_parent": 1,
		"singles to parents": 1, "parents to singles": 1, "pairs to parents": 1, "fars to parents": 1, "parents to fars": 1,
		"parents to tags": 1, "tags to parents": 1, "parents to parent_marks": 1, "parent_marks to parents": 1,
	}, got)

	fields := map[string][]string{}
	for name, object := range s.Schema.TypeMap() {
		for field := range typeFields(object) {
			fields[name] = append(fields[name], field)
		}
		slices.Sort(fields[name])
	}
	assert.Equal(t, []string{"code", "databaseId", "id", "label", "n", "parentNSingles"}, fields["Near_Parent"], "only the relationship through n is left")
	assert.Equal(t, []string{"code", "databaseId", "id"}, fields["Near_Both"])
	assert.Equal(t, []string{"code", "databaseId", "id", "parentN", "parentNRef"}, fields["Near_Single"])
	assert.Equal(t, []string{"code", "databaseId", "id", "parentN"}, fields["Near_Pair"])
	assert.Equal(t, []string{"code", "databaseId", "id"}, fields["Far_Far"])
	root := strings.Join(fields["Near_Query"], " ")
	assert.Contains(t, root, "parent_by_n")
	assert.NotContains(t, root, "blank")
	assert.NotContains(t, root, "parent_by_code")

	s.wantBoth(t, "{near{singles{nodes{code parentNRef{label}}}}}", `{"near":{"singles":{"nodes":[{"code":[],"parentNRef":{"label":20}}]}}}`, 2)

	// The column itself can be read, written and sorted by. Only an empty value can't be paged from.
	s.want(t, "{near{plains(orderBy:{code:ASC}){nodes{label code}}}}", `{"near":{"plains":{"nodes":[{"label":10,"code":[]},{"label":20,"code":[]},{"label":30,"code":["A"]},{"label":40,"code":["VALUE","A"]}]}}}`)
	cursor := func(value, id string) string {
		return encodeStored(`{"v":2,"t":"Near_Plain","k":"code_databaseId","d":["ASC","ASC"],"vals":["` + value + `","` + id + `"]}`)
	}
	s.want(t, `{near{plains(orderBy:{code:ASC},after:"`+cursor("set:a", "3")+`"){nodes{label}}}}`, `{"near":{"plains":{"nodes":[{"label":40}]}}}`)
	_, errs := s.do(t.Context(), `{near{plains(orderBy:{code:ASC},after:"`+cursor("set:", "1")+`"){nodes{label}}}}`)
	assert.Contains(t, errs, "can't be told apart")

	// Without other labels, the empty label can't be written. TiDB reads the empty text as no label.
	for i, write := range []struct{ labels, number string }{{"[]", "0"}, {"[VALUE]", "0"}, {"[A]", "2"}, {"[VALUE,A]", "3"}} {
		id := 10 + i
		stored := fmt.Sprintf("SELECT code+0 FROM plains WHERE id=%d", id)
		s.mutate(t, fmt.Sprintf("mutation{near{createNear_Plain(input:{databaseId:%d,label:1,code:%s}){__typename}}}", id, write.labels), "CreateNear_PlainSuccess")
		assert.Equal(t, []string{write.number}, queryStrings(t, main, stored), "create with %s", write.labels)
		execStatements(t, main.DB, fmt.Sprintf("UPDATE plains SET code=1 WHERE id=%d", id))
		s.mutate(t, fmt.Sprintf(`mutation{near{updateNear_Plain(id:"%s",set:{code:%s}){__typename}}}`, encodeStored(fmt.Sprintf(`["Near_Plain",%d]`, id)), write.labels), "UpdateNear_PlainSuccess")
		assert.Equal(t, []string{write.number}, queryStrings(t, main, stored), "update to %s", write.labels)
	}
	// An update of another column leaves it alone.
	s.mutate(t, `mutation{near{updateNear_Plain(id:"`+encodeStored(`["Near_Plain",2]`)+`",set:{label:21}){__typename}}}`, "UpdateNear_PlainSuccess")
	assert.Equal(t, []string{"1"}, queryStrings(t, main, "SELECT code+0 FROM plains WHERE id=2 AND label=21"))
}

// TestSetCompatibility uses IDs and cursors written out as v0.14.2 made them. None of them may find another row.
func TestSetCompatibility(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE marks (code SET('z','a','[z]','[]') PRIMARY KEY, label INT NOT NULL)", "INSERT INTO marks VALUES ('',10),('z',20),('a',30),('z,a',40),('[z]',50),('[]',60)")
	s := buildStoredKeySchema(t, db, nil)
	cursor := func(value string) string {
		return encodeStored(`{"v":2,"t":"Marks","k":"code","d":["ASC"],"vals":["` + value + `"]}`)
	}
	edges := s.edges(t, "marks", "")
	require.Len(t, edges, 6)
	assert.Equal(t, encodeStored(`["Marks","z,a"]`), edges[3].Node.ID)
	assert.Equal(t, cursor("set:z,a"), edges[3].Cursor)
	assert.Equal(t, []int{10, 20, 30, 40, 50, 60}, s.pageLabels(t, "marks", "first", "after", "", 6))
	for _, old := range []struct{ id, cursor string }{{`[]`, "[]"}, {`["z"]`, "[z]"}, {`["z","a"]`, "[z a]"}} {
		id := encodeStored(`["Marks",` + old.id + `]`)
		s.refused(t, `{mark(id:"`+id+`"){label}}`)
		s.mutate(t, `mutation{deleteMark(id:"`+id+`"){__typename}}`, "InputValidationError")
		s.refused(t, `{marks(after:"`+cursor(old.cursor)+`"){nodes{label}}}`)
	}
	s.refused(t, `{marks(after:"`+cursor("set:gone")+`"){nodes{label}}}`)
	s.want(t, `{mark(id:"`+encodeStored(`["Marks","gone"]`)+`"){label}}`, `{"mark":null}`)
	assert.Equal(t, []string{"6"}, queryStrings(t, db, "SELECT COUNT(*) FROM marks"))
}

// TestLabelsWithBackslash shows, filters and writes labels that TiDB's column definition doesn't escape, and labels that start with a space.
func TestLabelsWithBackslash(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	const labels = `'a\\b','ab','\\x','end\\','\\','\\''q',' s','C:\\new'`
	execStatements(t, db.DB, "CREATE TABLE docs (id INT PRIMARY KEY, e ENUM("+labels+") NOT NULL, s SET("+labels+") NOT NULL, KEY(e), KEY(s))")
	names := []string{"A_B", "AB", "X", "END", "VALUE", "Q", "S", "C_NEW"}
	stored := []string{`a\b`, "ab", `\x`, `end\`, `\`, `\'q`, " s", `C:\new`}
	for _, mode := range batchDriverModes {
		t.Run(mode.name, func(t *testing.T) {
			execStatements(t, db.DB, "DELETE FROM docs")
			schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
			s := storedKeySchema{schema, executor}
			for i, name := range names {
				second := names[(i+1)%len(names)]
				created := s.mutate(t, fmt.Sprintf(`mutation{createDoc(input:{databaseId:%d,e:%s,s:[%s,%s]}){__typename ... on CreateDocSuccess{doc{e}}}}`, i+1, name, name, second), "CreateDocSuccess")
				assert.Contains(t, created, `"e":"`+name+`"`)
				assert.Equal(t, []string{stored[i]}, queryStrings(t, db, fmt.Sprintf("SELECT e FROM docs WHERE id=%d", i+1)))
				pair := []string{stored[i], stored[(i+1)%len(stored)]}
				if i+1 == len(names) {
					slices.Reverse(pair)
				}
				assert.Equal(t, []string{strings.Join(pair, ",")}, queryStrings(t, db, fmt.Sprintf("SELECT s FROM docs WHERE id=%d", i+1)))
			}
			for i, name := range names {
				row := fmt.Sprintf(`{"docs":{"nodes":[{"databaseId":%d}]}}`, i+1)
				s.want(t, "{docs(where:{e:{eq:"+name+"}}){nodes{databaseId}}}", row)
				s.want(t, "{docs(where:{s:{eq:["+names[(i+1)%len(names)]+","+name+"]}}){nodes{databaseId}}}", row)
				s.want(t, fmt.Sprintf("{docs(where:{databaseId:{eq:%d},s:{has:%s}}){nodes{e}}}", i+1, name), `{"docs":{"nodes":[{"e":"`+name+`"}]}}`)
			}
			s.want(t, "{docs(where:{databaseId:{eq:3}}){nodes{s}}}", `{"docs":{"nodes":[{"s":["X","END"]}]}}`)
		})
	}
}

func typeFields(t graphql.Type) graphql.FieldDefinitionMap {
	if object, ok := t.(*graphql.Object); ok {
		return object.Fields()
	}
	return nil
}
