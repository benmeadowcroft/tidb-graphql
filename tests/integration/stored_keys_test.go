//go:build integration
// +build integration

package integration

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/resolver"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/go-sql-driver/mysql"
	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A key read from a row must find that row again, whatever its value. In these tests the row at position i has the label 10*(i+1), and
// the expected labels never depend on how a key is shown, so a wrong match can't look right.

type storedKeySchema struct {
	graphql.Schema
	executor *countingExecutor
}

func buildStoredKeySchema(t *testing.T, db *tidbcloud.TestDB, change func(*schemarefresh.BuildSchemaConfig)) storedKeySchema {
	t.Helper()
	executor := &countingExecutor{StandardExecutor: dbexec.NewStandardExecutor(db.DB)}
	cfg := schemarefresh.BuildSchemaConfig{
		Queryer: db.DB, Executor: executor, Databases: []schemarefresh.DatabaseBuildEntry{{Name: db.DatabaseName}},
		Naming: naming.DefaultConfig(), DefaultLimit: 100,
	}
	if change != nil {
		change(&cfg)
	}
	built, err := schemarefresh.BuildSchema(t.Context(), cfg)
	require.NoError(t, err)
	return storedKeySchema{built.GraphQLSchema, executor}
}

func (s storedKeySchema) do(ctx context.Context, query string) (string, string) {
	s.executor.statements = 0
	result := graphql.Do(graphql.Params{Schema: s.Schema, RequestString: query, Context: ctx})
	data, _ := json.Marshal(result.Data)
	var messages []string
	for _, err := range result.Errors {
		messages = append(messages, err.Message)
	}
	return string(data), strings.Join(messages, "; ")
}

func (s storedKeySchema) want(t *testing.T, query, expected string) {
	t.Helper()
	data, errs := s.do(t.Context(), query)
	assert.Empty(t, errs, query)
	assert.JSONEq(t, expected, data, query)
}

func (s storedKeySchema) refused(t *testing.T, query string) {
	t.Helper()
	data, errs := s.do(t.Context(), query)
	assert.Contains(t, errs, "invalid", "%s: %s", query, data)
}

func (s storedKeySchema) mutate(t *testing.T, mutation, expectedType string) string {
	t.Helper()
	result := executeMutation(t, s.Schema, s.executor.StandardExecutor, mutation, nil)
	require.Empty(t, result.Errors, mutation)
	data, err := json.Marshal(result.Data)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"__typename":"`+expectedType+`"`, mutation)
	return string(data)
}

type storedKeyEdge struct {
	Cursor string
	Node   struct {
		ID    string
		Label int
	}
}

func (s storedKeySchema) edges(t *testing.T, field, args string) []storedKeyEdge {
	t.Helper()
	data, errs := s.do(t.Context(), "{"+field+args+"{edges{cursor node{id label}}}}")
	require.Empty(t, errs)
	var out map[string]struct{ Edges []storedKeyEdge }
	require.NoError(t, json.Unmarshal([]byte(data), &out))
	return out[field].Edges
}

// pageLabels reads a list one row at a time. It stops after more pages than there can be rows, because a wrong cursor can repeat forever.
func (s storedKeySchema) pageLabels(t *testing.T, field, size, position, args string, limit int) []int {
	t.Helper()
	labels := []int{}
	at := ""
	for range limit + 2 {
		edges := s.edges(t, field, "("+size+":1"+at+args+")")
		if len(edges) == 0 {
			break
		}
		labels = append(labels, edges[0].Node.Label)
		at = `,` + position + `:"` + edges[0].Cursor + `"`
	}
	return labels
}

func queryStrings(t *testing.T, db *tidbcloud.TestDB, query string) []string {
	t.Helper()
	rows, err := db.DB.Query(query)
	require.NoError(t, err)
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		out = append(out, s)
	}
	require.NoError(t, rows.Err())
	return out
}

var storedKeyTypes = []struct {
	name, typ string
	keys      []string // in key order
}{
	{"int", "INT", []string{"-1", "0", "1", "2"}},
	{"boolean", "TINYINT(1)", []string{"-1", "0", "1", "2", "3"}},
	{"bit1", "BIT(1)", []string{"0", "1"}},
	{"bit8", "BIT(8)", []string{"0", "1", "2", "49", "200"}}, // 49 is the character 1
	{"bit64", "BIT(64)", []string{"1", "9223372036854775807", "9223372036854775808", "18446744073709551614", "18446744073709551615"}},
	{"unsigned", "BIGINT UNSIGNED", []string{"1", "9223372036854775807", "9223372036854775808", "18446744073709551614", "18446744073709551615"}},
	{"enum", "ENUM('z','a','m')", []string{"'z'", "'a'", "'m'"}},
	{"numeric enum", "ENUM('z','a','10','2','1')", []string{"'z'", "'a'", "'10'", "'2'", "'1'"}}, // most labels are also a position
	{"set", "SET('z','a','m')", []string{"''", "'z'", "'a'", "'z,a'", "'m'", "'z,m'"}},
}

// seedStoredKeys gives every owner two pets, one tag and one badge.
func seedStoredKeys(t *testing.T, db *tidbcloud.TestDB, typ string, keys []string) {
	t.Helper()
	execStatements(t, db.DB,
		"CREATE TABLE owners (code "+typ+" PRIMARY KEY, name VARCHAR(20) NOT NULL UNIQUE, label INT NOT NULL)",
		"CREATE TABLE pets (id INT PRIMARY KEY, owner_id "+typ+" NOT NULL, FOREIGN KEY(owner_id) REFERENCES owners(code))",
		"CREATE TABLE tags (id INT PRIMARY KEY, label INT NOT NULL)",
		"CREATE TABLE owner_tags (owner_code "+typ+" NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(owner_code,tag_id), FOREIGN KEY(owner_code) REFERENCES owners(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE badges (id INT PRIMARY KEY, label INT NOT NULL)",
		"CREATE TABLE awards (owner_code "+typ+" NOT NULL, badge_id INT NOT NULL, note VARCHAR(20) NOT NULL, PRIMARY KEY(owner_code,badge_id), FOREIGN KEY(owner_code) REFERENCES owners(code), FOREIGN KEY(badge_id) REFERENCES badges(id))")
	for i, key := range keys {
		n := i + 1
		execStatements(t, db.DB,
			fmt.Sprintf("INSERT INTO owners VALUES (%s,'name%d',%d)", key, n, 10*n),
			fmt.Sprintf("INSERT INTO pets VALUES (%d,%s),(%d,%s)", n, key, 100+n, key),
			fmt.Sprintf("INSERT INTO tags VALUES (%d,%d)", n, 10*n), fmt.Sprintf("INSERT INTO owner_tags VALUES (%s,%d)", key, n),
			fmt.Sprintf("INSERT INTO badges VALUES (%d,%d)", n, 10*n), fmt.Sprintf("INSERT INTO awards VALUES (%s,%d,'note%d')", key, n, n))
	}
}

func TestStoredKeyRelationships(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range storedKeyTypes {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			seedStoredKeys(t, db, tc.typ, tc.keys)
			// In a node, $N is the row's position, $H is 100 more, $S is their sum and $L is the label.
			nodes := func(root, node string, positions ...int) string {
				var out []string
				for _, n := range positions {
					out = append(out, strings.NewReplacer("$N", fmt.Sprint(n), "$H", fmt.Sprint(100+n), "$S", fmt.Sprint(100+2*n), "$L", fmt.Sprint(10*n)).Replace(node))
				}
				return `{"` + root + `":{"nodes":[` + strings.Join(out, ",") + `]}}`
			}
			var all []int
			for i := range tc.keys {
				all = append(all, i+1)
			}
			petsOfOwner := `{"owner":{"label":$L,"pets":{"nodes":[{"databaseId":$N},{"databaseId":$H}]}}}`
			for _, mode := range batchDriverModes {
				t.Run(mode.name, func(t *testing.T) {
					schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
					s := storedKeySchema{schema, executor}
					for _, q := range []struct {
						name, query, expected string
						batched               int // statements
					}{
						{"one to many", "{owners{nodes{label pets{nodes{databaseId}}}}}", nodes("owners", `{"label":$L,"pets":{"nodes":[{"databaseId":$N},{"databaseId":$H}]}}`, all...), 2},
						{"many to one", "{pets(first:" + fmt.Sprint(len(all)) + "){nodes{databaseId owner{label}}}}", nodes("pets", `{"databaseId":$N,"owner":{"label":$L}}`, all...), 2},
						{"many to many", "{owners{nodes{label tags{nodes{databaseId}}}}}", nodes("owners", `{"label":$L,"tags":{"nodes":[{"databaseId":$N}]}}`, all...), 2},
						{"edge list", "{owners{nodes{label awards{nodes{note badge{label}}}}}}", nodes("owners", `{"label":$L,"awards":{"nodes":[{"note":"note$N","badge":{"label":$L}}]}}`, all...), 3},
						{"nested, with shared parents", "{pets{nodes{owner{label pets{nodes{databaseId}}}}}}", nodes("pets", petsOfOwner, append(append([]int{}, all...), all...)...), 3},
						{"total", "{owners{nodes{label pets{totalCount}}}}", nodes("owners", `{"label":$L,"pets":{"totalCount":2}}`, all...), 3},
						{"aggregate", "{owners{nodes{label pets{aggregate{sum{databaseId}}}}}}", nodes("owners", `{"label":$L,"pets":{"aggregate":{"sum":{"databaseId":$S}}}}`, all...), 3},
						{"many to many aggregate", "{owners{nodes{label tags{aggregate{sum{databaseId}}}}}}", nodes("owners", `{"label":$L,"tags":{"aggregate":{"sum":{"databaseId":$N}}}}`, all...), 3},
						{"edge list aggregate", "{owners{nodes{label awards{aggregate{sum{badgeId}}}}}}", nodes("owners", `{"label":$L,"awards":{"aggregate":{"sum":{"badgeId":$N}}}}`, all...), 3},
					} {
						for _, batched := range []bool{false, true} {
							ctx := t.Context()
							if batched {
								ctx = resolver.NewBatchingContext(ctx)
							}
							data, errs := s.do(ctx, q.query)
							assert.Empty(t, errs, "%s, batched %t", q.name, batched)
							assert.JSONEq(t, q.expected, data, "%s, batched %t", q.name, batched)
							if batched {
								assert.Equal(t, q.batched, executor.statements, "%s: statements", q.name)
							}
						}
					}
					// Both pets of an owner have the same key, so the batch reads the owner once.
					executor.rows = 0
					_, errs := s.do(resolver.NewBatchingContext(t.Context()), "{pets{nodes{owner{label}}}}")
					assert.Empty(t, errs)
					assert.Equal(t, 2, executor.statements)
					assert.Equal(t, 2*len(all)+len(all), executor.rows, "rows read")
				})
			}

			// Give the owner at position n another n pets, so that a count of another owner's pets is wrong.
			var counts []string
			for _, n := range all {
				for i := range n {
					execStatements(t, db.DB, fmt.Sprintf("INSERT INTO pets VALUES (%d,%s)", 1000*n+i, tc.keys[n-1]))
				}
				counts = append(counts, fmt.Sprintf(`{"label":%d,"pets":{"totalCount":%d,"aggregate":{"count":%d}}}`, 10*n, 2+n, 2+n))
			}
			schema, executor := buildKeySchema(t, db, true, nil)
			for _, ctx := range []context.Context{t.Context(), resolver.NewBatchingContext(t.Context())} {
				data, errs := storedKeySchema{schema, executor}.do(ctx, "{owners{nodes{label pets{totalCount aggregate{count}}}}}")
				assert.Empty(t, errs)
				assert.JSONEq(t, `{"owners":{"nodes":[`+strings.Join(counts, ",")+`]}}`, data)
			}
		})
	}
}

// TestStoredKeyRows finds, pages through, updates and deletes rows by the IDs and cursors the server gives.
func TestStoredKeyRows(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range append(storedKeyTypes, struct {
		name, typ string
		keys      []string
	}{"composite", "", []string{"7,-1", "7,0", "7,1", "7,2", "8,2"}}) {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			table := "CREATE TABLE gadgets (code " + tc.typ + " PRIMARY KEY, label INT NOT NULL)"
			insert := "INSERT INTO gadgets (code,label) VALUES "
			if tc.typ == "" {
				table = "CREATE TABLE gadgets (part INT, code TINYINT(1), label INT NOT NULL, PRIMARY KEY(part,code))"
				insert = "INSERT INTO gadgets (part,code,label) VALUES "
			}
			var rows []string
			var labels, reversed []int
			for i, key := range tc.keys {
				rows = append(rows, fmt.Sprintf("(%s,%d)", key, 10*(i+1)))
				labels = append(labels, 10*(i+1))
				reversed = append([]int{10 * (i + 1)}, reversed...)
			}
			reset := func() {
				execStatements(t, db.DB, "DELETE FROM gadgets", insert+strings.Join(rows, ","))
			}
			execStatements(t, db.DB, table)
			reset()
			s := buildStoredKeySchema(t, db, nil)

			assert.Equal(t, labels, s.pageLabels(t, "gadgets", "first", "after", "", len(labels)), "forward")
			assert.Equal(t, reversed, s.pageLabels(t, "gadgets", "last", "before", "", len(labels)), "backward")

			edges := s.edges(t, "gadgets", "")
			require.Len(t, edges, len(labels))
			seen := map[string]bool{}
			for i, edge := range edges {
				id := edge.Node.ID
				assert.False(t, seen[id], "two rows have the same ID")
				seen[id] = true
				s.want(t, `{gadget(id:"`+id+`"){label}}`, fmt.Sprintf(`{"gadget":{"label":%d}}`, labels[i]))
				s.want(t, `{node(id:"`+id+`"){... on Gadgets{label}}}`, fmt.Sprintf(`{"node":{"label":%d}}`, labels[i]))

				left := func(replacement ...int) []string {
					out := []string{}
					for j, label := range labels {
						if j != i {
							out = append(out, fmt.Sprint(label))
							continue
						}
						for _, r := range replacement {
							out = append(out, fmt.Sprint(r))
						}
					}
					return out
				}
				order := "code"
				if tc.typ == "" {
					order = "part,code"
				}
				updated := s.mutate(t, `mutation{updateGadget(id:"`+id+`",set:{label:5}){__typename ... on UpdateGadgetSuccess{gadget{id label}}}}`, "UpdateGadgetSuccess")
				assert.Contains(t, updated, `"id":"`+id+`"`)
				assert.Equal(t, left(5), queryStrings(t, db, "SELECT label FROM gadgets ORDER BY "+order))
				reset()
				deleted := s.mutate(t, `mutation{deleteGadget(id:"`+id+`"){__typename ... on DeleteGadgetSuccess{id}}}`, "DeleteGadgetSuccess")
				assert.Contains(t, deleted, `"id":"`+id+`"`)
				assert.Equal(t, left(), queryStrings(t, db, "SELECT label FROM gadgets ORDER BY "+order))
				reset()
			}
		})
	}
}

func encodeStored(raw string) string { return base64.StdEncoding.EncodeToString([]byte(raw)) }

// TestStoredKeyCompatibility uses IDs and cursors written out as v0.14.0 made them.
func TestStoredKeyCompatibility(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE flags (code TINYINT(1) PRIMARY KEY, label INT NOT NULL)", "INSERT INTO flags VALUES (0,10),(1,20),(2,30)",
		"CREATE TABLE masks (code BIT(8) PRIMARY KEY, label INT NOT NULL)", "INSERT INTO masks VALUES (0,10),(1,20),(49,30)")
	s := buildStoredKeySchema(t, db, nil)
	cursor := func(table, value string) string {
		return encodeStored(`{"v":2,"t":"` + table + `","k":"code","d":["ASC"],"vals":["` + value + `"]}`)
	}

	flags := s.edges(t, "flags", "")
	require.Len(t, flags, 3)
	for i, value := range []string{"false", "true", "2"} {
		assert.Equal(t, encodeStored(`["Flags",`+value+`]`), flags[i].Node.ID)
		assert.Equal(t, cursor("Flags", value), flags[i].Cursor)
	}

	masks := s.edges(t, "masks", "")
	require.Len(t, masks, 3)
	for i, value := range []string{"0", "1", "49"} {
		assert.Equal(t, encodeStored(`["Masks",`+value+`]`), masks[i].Node.ID)
		assert.Equal(t, cursor("Masks", "unsigned:"+value), masks[i].Cursor)
	}
	// The bytes of 0 and 49. The second is the text of the number 1.
	for _, old := range []string{`\u0000`, "1"} {
		id := encodeStored(`["Masks","` + old + `"]`)
		s.refused(t, `{mask(id:"`+id+`"){label}}`)
		s.refused(t, `{node(id:"`+id+`"){id}}`)
		s.refused(t, `{masks(after:"`+cursor("Masks", old)+`"){nodes{label}}}`)
		s.mutate(t, `mutation{updateMask(id:"`+id+`",set:{label:5}){__typename}}`, "InputValidationError")
		s.mutate(t, `mutation{deleteMask(id:"`+id+`"){__typename}}`, "InputValidationError")
	}
	assert.Equal(t, []string{"10", "20", "30"}, queryStrings(t, db, "SELECT label FROM masks ORDER BY code"))
}

func TestStoredValuesShown(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE items (id INT PRIMARY KEY, label INT NOT NULL, flag TINYINT(1), mask BIT(8), sort_flag TINYINT(1) NOT NULL, sort_mask BIT(8) NOT NULL, KEY(flag), KEY(sort_flag), KEY(sort_mask))",
		"INSERT INTO items VALUES (1,10,0,0,0,49),(2,20,2,49,2,2),(3,30,1,200,1,0),(4,40,NULL,NULL,3,200),(5,50,-1,2,1,1)")
	s := buildStoredKeySchema(t, db, nil)
	s.want(t, "{items{nodes{flag mask}}}", `{"items":{"nodes":[{"flag":false,"mask":0},{"flag":true,"mask":49},{"flag":true,"mask":200},{"flag":null,"mask":null},{"flag":true,"mask":2}]}}`)
	s.want(t, "{items{aggregate{min{flag mask}max{flag mask}}}}", `{"items":{"aggregate":{"min":{"flag":true,"mask":0},"max":{"flag":true,"mask":200}}}}`)
	// A filter compares with the stored value, so true is 1 only.
	s.want(t, "{items(where:{flag:{eq:true}}){nodes{label}}}", `{"items":{"nodes":[{"label":30}]}}`)

	assert.Equal(t, []int{10, 30, 50, 20, 40}, s.pageLabels(t, "items", "first", "after", ",orderBy:{sortFlag:ASC}", 5))
	assert.Equal(t, []int{30, 50, 20, 10, 40}, s.pageLabels(t, "items", "first", "after", ",orderBy:{sortMask:ASC}", 5))
	assert.Equal(t, []int{40, 20, 50, 30, 10}, s.pageLabels(t, "items", "last", "before", ",orderBy:{sortFlag:ASC}", 5))
}

func TestStoredKeyVectorCursors(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	if _, err := db.DB.Exec("CREATE TABLE vector_docs (flag TINYINT(1), mask BIT(8), label INT NOT NULL, embedding VECTOR(3) NOT NULL, PRIMARY KEY(flag,mask))"); vectorFeatureUnavailable(err) {
		t.Skipf("vectors are not available: %v", err)
	} else {
		require.NoError(t, err)
	}
	execStatements(t, db.DB, "INSERT INTO vector_docs VALUES (0,49,10,'[1,0,0]'),(1,1,20,'[1,0,0]'),(1,49,30,'[1,0,0]'),(2,0,40,'[1,0,0]'),(3,200,50,'[1,0,0]')")
	s := buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
		cfg.VectorRequireIndex, cfg.VectorMaxTopK = false, 100
	})
	assert.Equal(t, []int{10, 20, 30, 40, 50}, s.pageLabels(t, "searchVectorDocsByEmbeddingVector", "first", "after", ",vector:[1,0,0],metric:L2", 5))
}

func TestStoredKeyWrites(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range storedKeyTypes {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			seedStoredKeys(t, db, tc.typ, tc.keys)
			execStatements(t, db.DB, "CREATE TABLE homes (id INT PRIMARY KEY)", "ALTER TABLE pets ADD COLUMN home_id INT", "ALTER TABLE pets ADD CONSTRAINT pets_home FOREIGN KEY(home_id) REFERENCES homes(id)")
			s := buildStoredKeySchema(t, db, nil)
			ownerOfPet := func(id int) []string {
				return queryStrings(t, db, fmt.Sprintf("SELECT o.label FROM pets p JOIN owners o ON o.code=p.owner_id WHERE p.id=%d", id))
			}
			for i, edge := range s.edges(t, "owners", "") {
				n := i + 1
				byID, byName := `{id:"`+edge.Node.ID+`"}`, fmt.Sprintf(`{byName:{name:"name%d"}}`, n)
				want := []string{fmt.Sprint(10 * n)}
				s.mutate(t, fmt.Sprintf(`mutation{createPet(input:{databaseId:%d,ownerConnect:%s}){__typename}}`, 1000+n, byID), "CreatePetSuccess")
				assert.Equal(t, want, ownerOfPet(1000+n), "connect by ID")
				s.mutate(t, fmt.Sprintf(`mutation{createPet(input:{databaseId:%d,ownerConnect:%s}){__typename}}`, 2000+n, byName), "CreatePetSuccess")
				assert.Equal(t, want, ownerOfPet(2000+n), "connect by name")
				s.mutate(t, fmt.Sprintf(`mutation{createHome(input:{databaseId:%d,petsCreate:[{databaseId:%d,ownerConnect:%s}]}){__typename}}`, n, 3000+n, byName), "CreateHomeSuccess")
				assert.Equal(t, want, ownerOfPet(3000+n), "connect in a nested create")
				for j, connect := range []string{byID, byName} {
					id := 1000*(j+1) + n
					s.mutate(t, fmt.Sprintf(`mutation{createTag(input:{databaseId:%d,label:1,ownersConnect:[%s]}){__typename}}`, id, connect), "CreateTagSuccess")
					assert.Equal(t, want, queryStrings(t, db, fmt.Sprintf("SELECT o.label FROM owner_tags ot JOIN owners o ON o.code=ot.owner_code WHERE ot.tag_id=%d", id)), "many to many")
				}
			}
		})
	}
	// A parent created with its children. A Boolean can only write 0 and 1, so this uses BIT.
	db := tidbcloud.NewTestDB(t)
	seedStoredKeys(t, db, "BIT(8)", []string{"1", "50"})
	s := buildStoredKeySchema(t, db, nil)
	s.mutate(t, `mutation{createOwner(input:{code:49,name:"new",label:90,petsCreate:[{databaseId:900}],tagsConnect:[{id:"`+encodeStored(`["Tags",1]`)+`"}]}){__typename ... on CreateOwnerSuccess{owner{code pets{nodes{databaseId}}}}}}`, "CreateOwnerSuccess")
	assert.Equal(t, []string{"49"}, queryStrings(t, db, "SELECT owner_id+0 FROM pets WHERE id=900"))
	assert.Equal(t, []string{"1", "49"}, queryStrings(t, db, "SELECT owner_code+0 FROM owner_tags WHERE tag_id=1 ORDER BY owner_code"))
}

// TestStoredKeyMappings covers type_mappings that differ between a key and its foreign key, or that change while clients hold IDs and cursors.
func TestStoredKeyMappings(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	seedStoredKeys(t, db, "TINYINT(1)", []string{"0", "1", "2"})
	mapped := func(ints map[string][]string) storedKeySchema {
		return buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) { cfg.TinyInt1IntColumns = ints })
	}
	owners, pets := []string{"code"}, []string{"owner_id"}
	asBoolean, asInt := mapped(nil), mapped(map[string][]string{"owners": owners, "pets": pets})
	for i, mix := range []struct {
		name   string
		schema storedKeySchema
	}{
		{"both Boolean", asBoolean}, {"both Int", asInt},
		{"foreign key Int", mapped(map[string][]string{"pets": pets})}, {"key Int", mapped(map[string][]string{"owners": owners})},
	} {
		for _, ctx := range []context.Context{t.Context(), resolver.NewBatchingContext(t.Context())} {
			data, errs := mix.schema.do(ctx, "{owners{nodes{label pets{nodes{databaseId}}}}}")
			assert.Empty(t, errs, mix.name)
			assert.JSONEq(t, `{"owners":{"nodes":[{"label":10,"pets":{"nodes":[{"databaseId":1},{"databaseId":101}]}},{"label":20,"pets":{"nodes":[{"databaseId":2},{"databaseId":102}]}},{"label":30,"pets":{"nodes":[{"databaseId":3},{"databaseId":103}]}}]}}`, data, mix.name)
			data, errs = mix.schema.do(ctx, "{pets(first:3){nodes{owner{label}}}}")
			assert.Empty(t, errs, mix.name)
			assert.JSONEq(t, `{"pets":{"nodes":[{"owner":{"label":10}},{"owner":{"label":20}},{"owner":{"label":30}}]}}`, data, mix.name)
		}
		id := 5000 + i
		mix.schema.mutate(t, fmt.Sprintf(`mutation{createPet(input:{databaseId:%d,ownerConnect:{byName:{name:"name3"}}}){__typename}}`, id), "CreatePetSuccess")
		assert.Equal(t, []string{"2"}, queryStrings(t, db, fmt.Sprintf("SELECT owner_id FROM pets WHERE id=%d", id)), mix.name)
		execStatements(t, db.DB, fmt.Sprintf("DELETE FROM pets WHERE id=%d", id))
	}

	rest := []string{`{"label":20},{"label":30}`, `{"label":30}`, ``}
	works := func(s storedKeySchema, i int, edge storedKeyEdge) {
		s.want(t, `{owner(id:"`+edge.Node.ID+`"){label}}`, fmt.Sprintf(`{"owner":{"label":%d}}`, 10*(i+1)))
		s.want(t, `{owners(after:"`+edge.Cursor+`"){nodes{label}}}`, `{"owners":{"nodes":[`+rest[i]+`]}}`)
	}
	for i, edge := range asInt.edges(t, "owners", "") {
		works(asBoolean, i, edge)
	}
	for i, edge := range asBoolean.edges(t, "owners", "") {
		if i == 2 {
			works(asInt, i, edge)
			continue
		}
		asInt.refused(t, `{owner(id:"`+edge.Node.ID+`"){label}}`)
		asInt.refused(t, `{owners(after:"`+edge.Cursor+`"){nodes{label}}}`)
	}
}

// TestStoredKeysHiddenColumns checks that a column hidden by a filter stays hidden, and that relationships which need it aren't offered.
func TestStoredKeysHiddenColumns(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	seedStoredKeys(t, db, "TINYINT(1)", []string{"0", "1", "2"})
	s := buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
		cfg.GlobalFilters = schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}, DenyColumns: map[string][]string{"pets": {"owner_id"}}}
	})
	for _, query := range []string{"{pets{nodes{ownerId}}}", "{pets{nodes{owner{label}}}}", "{owners{nodes{pets{nodes{databaseId}}}}}"} {
		_, errs := s.do(t.Context(), query)
		assert.Contains(t, errs, "Cannot query field", query)
	}
	s.want(t, "{pets(first:1){nodes{databaseId}}}", `{"pets":{"nodes":[{"databaseId":1}]}}`)
	s.want(t, "{owners{nodes{label tags{nodes{databaseId}}}}}", `{"owners":{"nodes":[{"label":10,"tags":{"nodes":[{"databaseId":1}]}},{"label":20,"tags":{"nodes":[{"databaseId":2}]}},{"label":30,"tags":{"nodes":[{"databaseId":3}]}}]}}`)
}

// TestStoredKeysRoleColumns uses database roles that can't read one side of a key. The key must not be used on their behalf.
func TestStoredKeysRoleColumns(t *testing.T) {
	requireDisposableTiDB(t)
	db := tidbcloud.NewTestDB(t)
	seedStoredKeys(t, db, "TINYINT(1)", []string{"0", "1", "2"})
	const user, all, noKey, noForeignKey = "stored_keys", "stored_keys_all", "stored_keys_no_key", "stored_keys_no_foreign_key"
	cleanUp := []string{"DROP USER IF EXISTS " + user, "DROP ROLE IF EXISTS " + all, "DROP ROLE IF EXISTS " + noKey, "DROP ROLE IF EXISTS " + noForeignKey}
	runSQL(t, db, cleanUp...)
	t.Cleanup(func() { runSQL(t, db, cleanUp...) })
	owners, pets := "`"+db.DatabaseName+"`.owners", "`"+db.DatabaseName+"`.pets"
	runSQL(t, db, "CREATE USER "+user, "CREATE ROLE "+all+","+noKey+","+noForeignKey,
		"GRANT SELECT ON "+owners+" TO "+all+","+noForeignKey, "GRANT SELECT ON "+pets+" TO "+all+","+noKey,
		"GRANT SELECT(name,label) ON "+owners+" TO "+noKey, "GRANT SELECT(id) ON "+pets+" TO "+noForeignKey,
		"GRANT "+all+","+noKey+","+noForeignKey+" TO "+user)
	pool := openPool(t, limitedConnector(t, db, 10*time.Second, func(cfg *mysql.Config) { cfg.User, cfg.Passwd, cfg.DBName = user, "", "" }))

	// Before v8.5.6, TiDB refuses a role even the columns that it was granted. Everything else below is the same in both.
	runSQL(t, &tidbcloud.TestDB{DB: pool}, "SET ROLE "+noForeignKey)
	var id int
	err := pool.QueryRow("SELECT id FROM " + pets + " LIMIT 1").Scan(&id)
	columnGrants := err == nil
	if !columnGrants {
		require.ErrorContains(t, err, "SELECT command denied")
	}
	runSQL(t, &tidbcloud.TestDB{DB: pool}, "SET ROLE NONE")

	type roleKey struct{}
	executor := dbexec.NewRoleExecutor(dbexec.RoleExecutorConfig{
		DB: pool, DatabaseName: db.DatabaseName, AllowedRoles: []string{all, noKey, noForeignKey},
		RoleFromCtx: func(ctx context.Context) (string, bool) {
			role, ok := ctx.Value(roleKey{}).(string)
			return role, ok
		},
	})
	built, err := schemarefresh.BuildSchema(t.Context(), schemarefresh.BuildSchemaConfig{
		Queryer: db.DB, Executor: executor, Databases: []schemarefresh.DatabaseBuildEntry{{Name: db.DatabaseName}},
		Naming: naming.DefaultConfig(), DefaultLimit: 100,
	})
	require.NoError(t, err)

	ownerID := encodeStored(`["Owners",2]`)
	for _, q := range []struct {
		query           string
		key, foreignKey bool // which roles may run it
		expected        string
	}{
		{"{pets(first:1){nodes{databaseId}}}", true, columnGrants, `{"pets":{"nodes":[{"databaseId":1}]}}`},
		{"{pets(first:3){nodes{owner{label}}}}", false, false, `{"pets":{"nodes":[{"owner":{"label":10}},{"owner":{"label":20}},{"owner":{"label":30}}]}}`},
		{"{owners{nodes{label pets(first:1){nodes{databaseId}}}}}", false, false, `{"owners":{"nodes":[{"label":10,"pets":{"nodes":[{"databaseId":1}]}},{"label":20,"pets":{"nodes":[{"databaseId":2}]}},{"label":30,"pets":{"nodes":[{"databaseId":3}]}}]}}`},
		{`{owner(id:"` + ownerID + `"){label}}`, false, true, `{"owner":{"label":30}}`},
		{`{node(id:"` + ownerID + `"){... on Owners{label}}}`, false, true, `{"node":{"label":30}}`},
		{"{owners{nodes{id}}}", false, true, `{"owners":{"nodes":[{"id":"` + encodeStored(`["Owners",false]`) + `"},{"id":"` + encodeStored(`["Owners",true]`) + `"},{"id":"` + ownerID + `"}]}}`},
	} {
		for role, allowed := range map[string]bool{all: true, noKey: q.key, noForeignKey: q.foreignKey} {
			for _, batched := range []bool{false, true} {
				ctx := context.WithValue(t.Context(), roleKey{}, role)
				if batched {
					ctx = resolver.NewBatchingContext(ctx)
				}
				result := graphql.Do(graphql.Params{Schema: built.GraphQLSchema, RequestString: q.query, Context: ctx})
				data, err := json.Marshal(result.Data)
				require.NoError(t, err)
				if allowed {
					assert.Empty(t, result.Errors, "%s as %s", q.query, role)
					assert.JSONEq(t, q.expected, string(data), "%s as %s", q.query, role)
					continue
				}
				assert.NotEmpty(t, result.Errors, "%s as %s", q.query, role)
				for _, related := range []string{`"owner":{`, `"pets":{"nodes":[{"databaseId"`, `"id":"`, `"label":30`} {
					if strings.HasPrefix(q.query, "{owners{nodes{label") && related == `"label":30` {
						continue // this role may read the owners themselves
					}
					assert.NotContains(t, string(data), related, "%s as %s", q.query, role)
				}
			}
		}
	}
}
