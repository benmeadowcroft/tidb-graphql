//go:build integration
// +build integration

package integration

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests use the helpers in stored_keys_test.go. The row at position i has the label 10*(i+1).

func buildUUIDSchema(t *testing.T, db *tidbcloud.TestDB, uuids map[string][]string) storedKeySchema {
	t.Helper()
	return buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) { cfg.UUIDColumns = uuids })
}

type keyFormat struct {
	name, typ string
	uuid      bool
	keys      []string // SQL literals, in key order
}

var uuidKeyFormats = []keyFormat{
	{"uuid binary", "BINARY(16)", true, []string{"x'00112233445566778899aabbccddeeff'", "x'12345678123442348234000000000002'", "x'ff345678123442348234000000000003'"}},
	{"uuid varbinary", "VARBINARY(16)", true, []string{"x'00112233445566778899aabbccddeeff'", "x'12345678123442348234000000000002'", "x'ff345678123442348234000000000003'"}},
	// Every spelling that a column can hold. Two rows have the same UUID.
	{"uuid text", "VARCHAR(40)", true, []string{"'AA345678-1234-4234-8234-00000000000B'", "'aa345678-1234-4234-8234-00000000000b'", "'bb345678123442348234000000000002'", "'ff345678-1234-4234-8234-000000000003'"}},
}

var keyFormats = append([]keyFormat{
	{"int", "INT", false, []string{"1", "2", "3"}},
	{"binary", "BINARY(4)", false, []string{"x'00ff'", "x'41'", "x'ff01'"}},
	{"varbinary", "VARBINARY(20)", false, []string{"''", "'YQ=='", "'YWFh'", "'a'", "x'ff00'"}}, // the second and third are base64
	{"datetime", "DATETIME", false, []string{"'2024-01-01 00:00:00'", "'2024-01-01 00:00:01'", "'2024-01-02 00:00:00'"}},
	{"datetime with fraction", "DATETIME(6)", false, []string{"'2024-01-01 00:00:00'", "'2024-01-01 00:00:00.1'", "'2024-01-01 00:00:00.123456'", "'2024-01-01 00:00:00.123457'"}},
	{"timestamp with fraction", "TIMESTAMP(3)", false, []string{"'2024-01-01 00:00:00'", "'2024-01-01 00:00:00.1'", "'2024-01-01 00:00:00.123'"}},
	{"year", "YEAR", false, []string{"1999", "2024", "2025"}},
	// An enum sorts in the order its labels are declared.
	{"enum in alphabetical order", "ENUM('a','m','z')", false, []string{"'a'", "'m'", "'z'"}},
	{"enum in another order", "ENUM('z','a','m')", false, []string{"'z'", "'a'", "'m'"}},
	{"enum with numbers", "ENUM('z','a','10','2','1')", false, []string{"'z'", "'a'", "'10'", "'2'", "'1'"}},
	{"enum with other characters", "ENUM('b','B','a b',' a','A,c','it''s')", false, []string{"'b'", "'B'", "'a b'", "' a'", "'A,c'", "'it''s'"}},
	{"enum with backslashes", `ENUM('x\\y','ab','x\\\\y','a\\b','\\','\\''','z\\')`, false, []string{`'x\\y'`, "'ab'", `'x\\\\y'`, `'a\\b'`, `'\\'`, `'\\'''`, `'z\\'`}},
	// Each label of a set is one bit: 1, 2, 4 and so on.
	{"set", "SET('z','a','m')", false, []string{"''", "'z'", "'a'", "'z,a'", "'m'", "'a,m'", "'z,a,m'"}},
	{"set with other characters", `SET('x\\y',' a','it''s','xy','[xy]','z\\')`, false, []string{`'x\\y'`, "' a'", `'x\\y, a'`, "'it''s'", "'xy'", "'[xy]'", `'z\\'`, `'x\\y,z\\'`}},
}, uuidKeyFormats...)

func keyLabels(n int) (labels, reversed []int) {
	for i := range n {
		labels = append(labels, 10*(i+1))
	}
	reversed = slices.Clone(labels)
	slices.Reverse(reversed)
	return labels, reversed
}

// TestKeyFormatRows pages through rows one at a time, and finds, updates and deletes each by its own ID.
func TestKeyFormatRows(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range keyFormats {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			execStatements(t, db.DB,
				"CREATE TABLE gadgets (code "+tc.typ+" PRIMARY KEY, label INT NOT NULL)",
				"CREATE TABLE parts (part INT, code "+tc.typ+", label INT NOT NULL, PRIMARY KEY(part,code))",
				"CREATE TABLE items (id INT PRIMARY KEY, code "+tc.typ+" NOT NULL, label INT NOT NULL, KEY(code))")
			var values []string
			for i, key := range tc.keys {
				values = append(values, fmt.Sprintf("(%s,%d)", key, 10*(i+1)))
				execStatements(t, db.DB, fmt.Sprintf("INSERT INTO parts VALUES (7,%s,%d)", key, 10*(i+1)), fmt.Sprintf("INSERT INTO items VALUES (%d,%s,%d)", 100-i, key, 10*(i+1)))
			}
			reset := func() {
				execStatements(t, db.DB, "DELETE FROM gadgets", "INSERT INTO gadgets VALUES "+strings.Join(values, ","))
			}
			reset()
			var uuids map[string][]string
			if tc.uuid {
				uuids = map[string][]string{"gadgets": {"code"}, "parts": {"code"}, "items": {"code"}}
			}
			s := buildUUIDSchema(t, db, uuids)

			labels, reversed := keyLabels(len(tc.keys))
			for _, field := range []string{"gadgets", "parts"} {
				assert.Equal(t, labels, s.pageLabels(t, field, "first", "after", "", len(labels)), "%s forward", field)
				assert.Equal(t, reversed, s.pageLabels(t, field, "last", "before", "", len(labels)), "%s backward", field)
			}
			assert.Equal(t, labels, s.pageLabels(t, "items", "first", "after", ",orderBy:{code:ASC}", len(labels)), "ordered forward")
			assert.Equal(t, reversed, s.pageLabels(t, "items", "last", "before", ",orderBy:{code:ASC}", len(labels)), "ordered backward")
			assert.Equal(t, reversed, s.pageLabels(t, "items", "first", "after", ",orderBy:{code:DESC}", len(labels)), "descending")

			// The driver can return a value in another form when the parameters are part of the query.
			for _, mode := range batchDriverModes {
				schema, executor := buildKeySchema(t, db, mode.interpolate, uuids)
				assert.Equal(t, s.edges(t, "gadgets", ""), storedKeySchema{schema, executor}.edges(t, "gadgets", ""), mode.name)
			}

			for i, edge := range s.edges(t, "parts", "") {
				s.want(t, `{part(id:"`+edge.Node.ID+`"){label}}`, fmt.Sprintf(`{"part":{"label":%d}}`, labels[i]))
			}
			for i, edge := range s.edges(t, "gadgets", "") {
				id := edge.Node.ID
				s.want(t, `{gadget(id:"`+id+`"){label}}`, fmt.Sprintf(`{"gadget":{"label":%d}}`, labels[i]))
				s.want(t, `{node(id:"`+id+`"){... on Gadgets{label}}}`, fmt.Sprintf(`{"node":{"label":%d}}`, labels[i]))

				stored := func(change ...int) []string {
					out := []string{}
					for _, label := range slices.Concat(labels[:i], change, labels[i+1:]) {
						out = append(out, fmt.Sprint(label))
					}
					return out
				}
				updated := s.mutate(t, `mutation{updateGadget(id:"`+id+`",set:{label:5}){__typename ... on UpdateGadgetSuccess{gadget{id}}}}`, "UpdateGadgetSuccess")
				assert.Contains(t, updated, `"id":"`+id+`"`)
				assert.Equal(t, stored(5), queryStrings(t, db, "SELECT label FROM gadgets ORDER BY code"))
				reset()
				deleted := s.mutate(t, `mutation{deleteGadget(id:"`+id+`"){__typename ... on DeleteGadgetSuccess{id}}}`, "DeleteGadgetSuccess")
				assert.Contains(t, deleted, `"id":"`+id+`"`)
				assert.Equal(t, stored(), queryStrings(t, db, "SELECT label FROM gadgets ORDER BY code"))
				reset()
			}
		})
	}
}

func TestKeyFormatVectorCursors(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range keyFormats {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			if _, err := db.DB.Exec("CREATE TABLE vector_docs (code " + tc.typ + " PRIMARY KEY, label INT NOT NULL, embedding VECTOR(3) NOT NULL)"); vectorFeatureUnavailable(err) {
				t.Skipf("vectors are not available: %v", err)
			} else {
				require.NoError(t, err)
			}
			for i, key := range tc.keys {
				execStatements(t, db.DB, fmt.Sprintf("INSERT INTO vector_docs VALUES (%s,%d,'[1,0,0]')", key, 10*(i+1)))
			}
			s := buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
				cfg.VectorRequireIndex, cfg.VectorMaxTopK = false, 100
				if tc.uuid {
					cfg.UUIDColumns = map[string][]string{"vector_docs": {"code"}}
				}
			})
			labels, _ := keyLabels(len(tc.keys))
			assert.Equal(t, labels, s.pageLabels(t, "searchVectorDocsByEmbeddingVector", "first", "after", ",vector:[1,0,0],metric:L2", len(labels)))
		})
	}
}

// TestKeyFormatCompatibility uses IDs and cursors written out as v0.14.0 made them.
func TestKeyFormatCompatibility(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	raw := "\x12\x34\x56\x78\x12\x34\x42\x34\x82\x34\x00\x00\x00\x00\x00\x01"
	const text = "12345678-1234-4234-8234-000000000001"
	execStatements(t, db.DB,
		"CREATE TABLE bins (code BINARY(16) PRIMARY KEY, label INT NOT NULL)", "INSERT INTO bins VALUES (x'12345678123442348234000000000001',10)",
		"CREATE TABLE texts (code CHAR(36) PRIMARY KEY, label INT NOT NULL)", "INSERT INTO texts VALUES ('"+text+"',10)",
		"CREATE TABLE blobs (code VARBINARY(20) PRIMARY KEY, label INT NOT NULL)", "INSERT INTO blobs VALUES ('a',10),('b',20)",
		"CREATE TABLE stamps (code DATETIME(6) PRIMARY KEY, label INT NOT NULL)", "INSERT INTO stamps VALUES ('2024-01-01 00:00:00',10),('2024-01-01 00:00:00.5',20)")
	s := buildUUIDSchema(t, db, map[string][]string{"bins": {"code"}, "texts": {"code"}})
	id := func(table, value string) string {
		data, err := json.Marshal([]string{table, value})
		require.NoError(t, err)
		return base64.StdEncoding.EncodeToString(data)
	}
	cursor := func(table, value string) string {
		data, err := json.Marshal(value)
		require.NoError(t, err)
		return encodeStored(`{"v":2,"t":"` + table + `","k":"code","d":["ASC"],"vals":[` + string(data) + `]}`)
	}
	base := base64.StdEncoding.EncodeToString

	// These are the same as before.
	assert.Equal(t, id("Bins", "EjRWeBI0QjSCNAAAAAAAAQ=="), s.edges(t, "bins", "")[0].Node.ID)
	assert.Equal(t, id("Blobs", "YQ=="), s.edges(t, "blobs", "")[0].Node.ID)
	assert.Equal(t, cursor("Stamps", "2024-01-01T00:00:00Z"), s.edges(t, "stamps", "")[0].Cursor)
	assert.Equal(t, cursor("Texts", text), s.edges(t, "texts", "")[0].Cursor)
	// These are new.
	assert.Equal(t, id("Texts", text), s.edges(t, "texts", "")[0].Node.ID)
	assert.Equal(t, cursor("Bins", base([]byte(raw))), s.edges(t, "bins", "")[0].Cursor)
	assert.Equal(t, cursor("Blobs", "YQ=="), s.edges(t, "blobs", "")[0].Cursor)
	assert.Equal(t, cursor("Stamps", "2024-01-01T00:00:00.5Z"), s.edges(t, "stamps", "")[1].Cursor)

	// The text of a UUID also finds a binary one.
	s.want(t, `{bin(id:"`+id("Bins", text)+`"){label}}`, `{"bin":{"label":10}}`)

	s.refused(t, `{bins(after:"`+cursor("Bins", raw)+`"){nodes{label}}}`)
	s.refused(t, `{blobs(after:"`+cursor("Blobs", "a")+`"){nodes{label}}}`)
	for _, bad := range []string{"bins", "texts"} {
		table, field := strings.ToUpper(bad[:1])+bad[1:], strings.TrimSuffix(bad, "s")
		for _, value := range []string{"", "a", "YWJj", base([]byte(raw + "x")), base([]byte(text)), "12345678-1234-4234-8234-00000000000"} {
			s.refused(t, `{`+field+`(id:"`+id(table, value)+`"){label}}`)
			s.refused(t, `{`+bad+`(after:"`+cursor(table, value)+`"){nodes{label}}}`)
			s.mutate(t, `mutation{delete`+strings.TrimSuffix(table, "s")+`(id:"`+id(table, value)+`"){__typename}}`, "InputValidationError")
		}
	}
	s.refused(t, `{text(id:"`+id("Texts", base([]byte(raw)))+`"){label}}`)
	assert.Equal(t, []string{"10"}, queryStrings(t, db, "SELECT label FROM bins"))
	assert.Equal(t, []string{"10"}, queryStrings(t, db, "SELECT label FROM texts"))
}

// TestKeyFormatMappings adds and removes the UUID mapping while clients hold IDs and cursors.
func TestKeyFormatMappings(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range uuidKeyFormats {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			execStatements(t, db.DB, "CREATE TABLE gadgets (code "+tc.typ+" PRIMARY KEY, label INT NOT NULL)")
			for i, key := range tc.keys {
				execStatements(t, db.DB, fmt.Sprintf("INSERT INTO gadgets VALUES (%s,%d)", key, 10*(i+1)))
			}
			mapped, plain := buildUUIDSchema(t, db, map[string][]string{"gadgets": {"code"}}), buildUUIDSchema(t, db, nil)
			assert.Equal(t, plain.edges(t, "gadgets", ""), mapped.edges(t, "gadgets", ""))
			for _, pair := range [][2]storedKeySchema{{mapped, plain}, {plain, mapped}} {
				for i, edge := range pair[0].edges(t, "gadgets", "") {
					pair[1].want(t, `{gadget(id:"`+edge.Node.ID+`"){label}}`, fmt.Sprintf(`{"gadget":{"label":%d}}`, 10*(i+1)))
					if i+1 < len(tc.keys) {
						pair[1].want(t, `{gadgets(first:1,after:"`+edge.Cursor+`"){nodes{label}}}`, fmt.Sprintf(`{"gadgets":{"nodes":[{"label":%d}]}}`, 10*(i+2)))
					}
				}
			}
		})
	}
}

func seedKeyFormatWrites(t *testing.T, db *tidbcloud.TestDB, typ string, keys []string) {
	t.Helper()
	execStatements(t, db.DB,
		"CREATE TABLE owners (code "+typ+" PRIMARY KEY, name VARCHAR(20) NOT NULL UNIQUE, label INT NOT NULL)", "CREATE TABLE homes (id INT PRIMARY KEY)", "CREATE TABLE tags (id INT PRIMARY KEY)",
		"CREATE TABLE pets (id INT PRIMARY KEY, owner_id "+typ+" NOT NULL, home_id INT, FOREIGN KEY(owner_id) REFERENCES owners(code), FOREIGN KEY(home_id) REFERENCES homes(id))",
		"CREATE TABLE owner_tags (owner_code "+typ+" NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(owner_code,tag_id), FOREIGN KEY(owner_code) REFERENCES owners(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"INSERT INTO tags VALUES (1)")
	for i, key := range keys {
		execStatements(t, db.DB, fmt.Sprintf("INSERT INTO owners VALUES (%s,'name%d',%d)", key, i+1, 10*(i+1)))
	}
}

func TestKeyFormatWrites(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range uuidKeyFormats {
		all := map[string][]string{"owners": {"code"}, "pets": {"owner_id"}, "owner_tags": {"owner_code"}}
		for _, mapping := range []struct {
			name  string
			uuids map[string][]string
		}{{"both", all}, {"key only", map[string][]string{"owners": {"code"}}}, {"foreign key only", map[string][]string{"pets": {"owner_id"}, "owner_tags": {"owner_code"}}}} {
			t.Run(tc.name+", "+mapping.name, func(t *testing.T) {
				db := tidbcloud.NewTestDB(t)
				seedKeyFormatWrites(t, db, tc.typ, tc.keys)
				s := buildUUIDSchema(t, db, mapping.uuids)
				for i, edge := range s.edges(t, "owners", "") {
					n, want := i+1, []string{fmt.Sprint(10 * (i + 1))}
					for j, connect := range []string{`{id:"` + edge.Node.ID + `"}`, fmt.Sprintf(`{byName:{name:"name%d"}}`, n)} {
						id := 1000*(j+1) + n
						// The stored bytes have to be the same, because a collation could hide another spelling.
						owner := func(pet int) []string {
							return queryStrings(t, db, fmt.Sprintf("SELECT o.label FROM pets p JOIN owners o ON HEX(o.code)=HEX(p.owner_id) WHERE p.id=%d", pet))
						}
						s.mutate(t, fmt.Sprintf(`mutation{createPet(input:{databaseId:%d,ownerConnect:%s}){__typename}}`, id, connect), "CreatePetSuccess")
						assert.Equal(t, want, owner(id), "connect")
						s.mutate(t, fmt.Sprintf(`mutation{createHome(input:{databaseId:%d,petsCreate:[{databaseId:%d,ownerConnect:%s}]}){__typename}}`, id, 5000+id, connect), "CreateHomeSuccess")
						assert.Equal(t, want, owner(5000+id), "connect in a nested create")
						s.mutate(t, fmt.Sprintf(`mutation{createTag(input:{databaseId:%d,ownersConnect:[%s]}){__typename}}`, id, connect), "CreateTagSuccess")
						assert.Equal(t, want, queryStrings(t, db, fmt.Sprintf("SELECT o.label FROM owner_tags ot JOIN owners o ON HEX(o.code)=HEX(ot.owner_code) WHERE ot.tag_id=%d", id)), "many to many")
					}
				}
				if mapping.name == "foreign key only" {
					return
				}
				created := s.mutate(t, `mutation{createOwner(input:{code:"CC345678-1234-4234-8234-00000000000C",name:"new",label:90,petsCreate:[{databaseId:900}],tagsConnect:[{id:"`+encodeStored(`["Tags",1]`)+`"}]}){__typename ... on CreateOwnerSuccess{owner{id code pets{nodes{databaseId}}}}}}`, "CreateOwnerSuccess")
				assert.Contains(t, created, `"code":"cc345678-1234-4234-8234-00000000000c"`)
				assert.Contains(t, created, `"pets":{"nodes":[{"databaseId":900}]}`)
				data, errs := s.do(t.Context(), `{owners(where:{name:{eq:"new"}}){nodes{id}}}`)
				require.Empty(t, errs)
				id := strings.TrimSuffix(strings.TrimPrefix(data, `{"owners":{"nodes":[{`), `}]}}`)
				assert.Contains(t, created, id, "the same ID as a query gives")
				assert.Equal(t, []string{"90"}, queryStrings(t, db, "SELECT o.label FROM pets p JOIN owners o ON HEX(o.code)=HEX(p.owner_id) WHERE p.id=900"))
				assert.Equal(t, []string{"90"}, queryStrings(t, db, "SELECT o.label FROM owner_tags ot JOIN owners o ON HEX(o.code)=HEX(ot.owner_code) WHERE ot.tag_id=1"))

				// A failed child leaves nothing behind.
				before := queryStrings(t, db, "SELECT name FROM owners ORDER BY name")
				for _, field := range []string{`petsCreate:[{databaseId:901},{databaseId:900}]`, `tagsConnect:[{id:"` + encodeStored(`["Tags",1]`) + `"},{id:"` + encodeStored(`["Tags",99]`) + `"}]`} {
					failed := executeMutation(t, s.Schema, s.executor.StandardExecutor, `mutation{createOwner(input:{code:"DD345678-1234-4234-8234-00000000000D",name:"failed",label:91,`+field+`}){__typename}}`, nil)
					data, err := json.Marshal(failed.Data)
					require.NoError(t, err)
					assert.NotContains(t, string(data), "Success")
					assert.Equal(t, before, queryStrings(t, db, "SELECT name FROM owners ORDER BY name"))
					assert.Empty(t, queryStrings(t, db, "SELECT id FROM pets WHERE id=901"))
				}
			})
		}
	}
}

// TestConnectChecks covers what connect must still refuse, and a SET key, which has to be converted before it is stored.
func TestConnectChecks(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE teams (org INT, id INT, name VARCHAR(9) NOT NULL UNIQUE, PRIMARY KEY(org,id))", "INSERT INTO teams VALUES (1,1,'t1'),(2,1,'t2')",
		"CREATE TABLE sites (org INT, id INT, name VARCHAR(9) NOT NULL UNIQUE, PRIMARY KEY(org,id))", "INSERT INTO sites VALUES (1,1,'s1'),(2,1,'s2')",
		"CREATE TABLE parks (id INT PRIMARY KEY)",
		"CREATE TABLE visits (id INT PRIMARY KEY, org INT NOT NULL, team_id INT NOT NULL, site_id INT NOT NULL, park_id INT, FOREIGN KEY(org,team_id) REFERENCES teams(org,id), FOREIGN KEY(org,site_id) REFERENCES sites(org,id), FOREIGN KEY(park_id) REFERENCES parks(id))",
		"CREATE TABLE menus (code SET('a','b') PRIMARY KEY, name VARCHAR(9) NOT NULL UNIQUE)", "INSERT INTO menus VALUES ('a,b','ab')",
		"CREATE TABLE orders (id INT PRIMARY KEY, menu_code SET('a','b') NOT NULL, FOREIGN KEY(menu_code) REFERENCES menus(code))",
		"CREATE TABLE codes (code VARCHAR(40) PRIMARY KEY, name VARCHAR(9) NOT NULL UNIQUE)", "INSERT INTO codes VALUES ('abc','bad')",
		"CREATE TABLE uses (id INT PRIMARY KEY, code_id VARCHAR(40) NOT NULL, FOREIGN KEY(code_id) REFERENCES codes(code))",
		"CREATE TABLE tags (id INT PRIMARY KEY)", "INSERT INTO tags VALUES (1)",
		"CREATE TABLE code_tags (code_id VARCHAR(40) NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(code_id,tag_id), FOREIGN KEY(code_id) REFERENCES codes(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE menu_tags (menu_code SET('a','b') NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(menu_code,tag_id), FOREIGN KEY(menu_code) REFERENCES menus(code), FOREIGN KEY(tag_id) REFERENCES tags(id))")
	s := buildUUIDSchema(t, db, map[string][]string{"uses": {"code_id"}, "code_tags": {"code_id"}})

	message := func(mutation string) string {
		return s.mutate(t, "mutation{"+mutation+"{__typename ... on InputValidationError{message}}}", "InputValidationError")
	}
	team, site := `orgRefConnect:{byName:{name:"t1"}}`, `orgRef2Connect:{byName:{name:"%s"}}`
	for _, name := range []string{"s1", "s2"} {
		both := team + "," + fmt.Sprintf(site, name)
		assert.Contains(t, message(`createVisit(input:{databaseId:1,`+both+`})`), "not both")
		assert.Contains(t, message(`createPark(input:{databaseId:1,visitsCreate:[{databaseId:1,`+both+`}]})`), "not both")
	}
	assert.Contains(t, message(`createVisit(input:{databaseId:1,org:1,siteId:1,`+team+`})`), "not both")
	assert.Contains(t, message(`createVisit(input:{databaseId:1,org:1,teamId:1})`), "must provide either")
	assert.Empty(t, queryStrings(t, db, "SELECT id FROM visits UNION ALL SELECT id FROM parks"))

	s.mutate(t, `mutation{createOrder(input:{databaseId:1,menuCodeRefConnect:{byName:{name:"ab"}}}){__typename}}`, "CreateOrderSuccess")
	assert.Equal(t, []string{"a,b"}, queryStrings(t, db, "SELECT menu_code FROM orders"))
	s.mutate(t, `mutation{createTag(input:{databaseId:2,menusConnect:[{byName:{name:"ab"}}]}){__typename}}`, "CreateTagSuccess")
	s.mutate(t, `mutation{createMenu(input:{code:[A],name:"a",ordersCreate:[{databaseId:2}],tagsConnect:[{id:"`+encodeStored(`["Tags",1]`)+`"}]}){__typename}}`, "CreateMenuSuccess")
	assert.Equal(t, []string{"a"}, queryStrings(t, db, "SELECT menu_code FROM orders WHERE id=2"))
	assert.Equal(t, []string{"a", "a,b"}, queryStrings(t, db, "SELECT menu_code FROM menu_tags ORDER BY tag_id"))

	// The key isn't mapped to UUID, so it can be any text. The foreign key is mapped.
	for _, connect := range []string{`{byName:{name:"bad"}}`, `{id:"` + encodeStored(`["Codes","abc"]`) + `"}`} {
		message(`createUse(input:{databaseId:1,codeConnect:` + connect + `})`)
		message(`createTag(input:{databaseId:9,codesConnect:[` + connect + `]})`)
	}
	message(`createCode(input:{code:"def",name:"new",usesCreate:[{databaseId:1}]})`)
	message(`createCode(input:{code:"def",name:"new",tagsConnect:[{id:"` + encodeStored(`["Tags",1]`) + `"}]})`)
	assert.Empty(t, queryStrings(t, db, "SELECT id FROM uses UNION ALL SELECT tag_id FROM code_tags"))
	assert.Equal(t, []string{"abc"}, queryStrings(t, db, "SELECT code FROM codes"), "the refused rows are rolled back")
	assert.Equal(t, []string{"1", "2"}, queryStrings(t, db, "SELECT id FROM tags ORDER BY id"))
}
