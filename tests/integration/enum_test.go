//go:build integration
// +build integration

package integration

import (
	"encoding/json"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The case tables in stored_keys_test.go and key_formats_test.go have ENUM keys too. These tests cover what only an ENUM can get wrong.

func TestEnumPagingWithOtherColumns(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	const kind = "ENUM('z','a','10','2')"
	execStatements(t, db.DB,
		"CREATE TABLE items (id INT PRIMARY KEY, kind "+kind+" NOT NULL, label INT NOT NULL, KEY(kind,label))",
		"INSERT INTO items VALUES (1,'z',10),(2,'z',20),(3,'a',30),(4,'a',40),(5,'10',50),(6,'2',60),(7,'2',70)",
		"CREATE TABLE owners (id INT PRIMARY KEY)", "INSERT INTO owners VALUES (1),(2)",
		"CREATE TABLE kinds (code "+kind+" PRIMARY KEY, label INT NOT NULL)", "INSERT INTO kinds VALUES ('z',10),('a',20),('10',30),('2',40)",
		"CREATE TABLE owner_kinds (owner_id INT NOT NULL, kind_code "+kind+" NOT NULL, PRIMARY KEY(owner_id,kind_code), FOREIGN KEY(owner_id) REFERENCES owners(id), FOREIGN KEY(kind_code) REFERENCES kinds(code))",
		"INSERT INTO owner_kinds SELECT 1, code FROM kinds", "INSERT INTO owner_kinds VALUES (2,'2')")
	for _, mode := range batchDriverModes {
		t.Run(mode.name, func(t *testing.T) {
			schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
			s := storedKeySchema{schema, executor}
			for _, tc := range []struct {
				order              string
				forward, backwards []int
			}{
				{"{kind:ASC},{label:ASC}", []int{10, 20, 30, 40, 50, 60, 70}, []int{70, 60, 50, 40, 30, 20, 10}},
				{"{kind:DESC},{label:DESC}", []int{70, 60, 50, 40, 30, 20, 10}, []int{10, 20, 30, 40, 50, 60, 70}},
				{"{kind:ASC},{label:DESC}", []int{20, 10, 40, 30, 50, 70, 60}, []int{60, 70, 50, 30, 40, 10, 20}},
				{"{kind:DESC},{label:ASC}", []int{60, 70, 50, 30, 40, 10, 20}, []int{20, 10, 40, 30, 50, 70, 60}},
			} {
				args := ",orderBy:[" + tc.order + "],orderByPolicy:ALLOW_NON_PREFIX"
				assert.Equal(t, tc.forward, s.pageLabels(t, "items", "first", "after", args, 7), "%s forward", tc.order)
				assert.Equal(t, tc.backwards, s.pageLabels(t, "items", "last", "before", args, 7), "%s backward", tc.order)
			}

			for _, list := range []struct {
				size, position string
				expected       []int
			}{{"first", "after", []int{10, 20, 30, 40}}, {"last", "before", []int{40, 30, 20, 10}}} {
				labels, at := []int{}, ""
				for range 6 {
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

func TestEnumValuesShown(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	const values = `{"nodes":[{"code":"Z","kind":"VALUE_2"},{"code":"A","kind":"A"},{"code":"VALUE_2","kind":null},{"code":"VALUE_1","kind":"Y"}]}`
	columns := "code ENUM('z','a','2','1') PRIMARY KEY, kind ENUM('y','b','2',' a')"
	execStatements(t, db.DB, "CREATE TABLE docs ("+columns+")", "INSERT INTO docs VALUES ('z','2'),('a',' a'),('2',NULL),('1','y')")
	_, err := db.DB.Exec("CREATE TABLE vector_docs (" + columns + ", embedding VECTOR(3) NOT NULL)")
	vectors := !vectorFeatureUnavailable(err)
	if vectors {
		require.NoError(t, err)
		execStatements(t, db.DB, "INSERT INTO vector_docs SELECT code, kind, '[1,0,0]' FROM docs")
	}
	for _, mode := range batchDriverModes {
		s := buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
			pool := db.OpenBinaryCollationPool(t, mode.interpolate)
			cfg.Queryer, cfg.Executor = pool, dbexec.NewStandardExecutor(pool)
			cfg.VectorRequireIndex, cfg.VectorMaxTopK = false, 100
		})
		s.want(t, "{docs{nodes{code kind}}}", `{"docs":`+values+`}`)
		s.want(t, "{docs(where:{code:{eq:VALUE_2}}){nodes{code}}}", `{"docs":{"nodes":[{"code":"VALUE_2"}]}}`)
		if vectors {
			s.want(t, "{searchVectorDocsByEmbeddingVector(first:9,vector:[1,0,0],metric:L2){nodes{code kind}}}", `{"searchVectorDocsByEmbeddingVector":`+values+`}`)
		}
	}
	if !vectors {
		t.Skipf("vectors are not available: %v", err)
	}
}

// TestEnumCompatibility uses IDs and cursors written out as v0.14.0 made them.
func TestEnumCompatibility(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE plains (code ENUM('z','a','m') PRIMARY KEY, label INT NOT NULL)", "INSERT INTO plains VALUES ('z',10),('a',20),('m',30)",
		"CREATE TABLE numbers (code ENUM('z','a','2') PRIMARY KEY, label INT NOT NULL)", "INSERT INTO numbers VALUES ('z',10),('a',20),('2',30)",
		"CREATE TABLE spaces (code ENUM('z','a',' a') PRIMARY KEY, label INT NOT NULL)", "INSERT INTO spaces VALUES ('z',10),('a',20),(' a',30)")
	s := buildStoredKeySchema(t, db, nil)
	id := func(table, value string) string { return encodeStored(`["` + table + `","` + value + `"]`) }
	cursor := func(table, value string) string {
		return encodeStored(`{"v":2,"t":"` + table + `","k":"code","d":["ASC"],"vals":["` + value + `"]}`)
	}

	for _, tc := range []struct {
		list, one, table string
		values           []string
	}{{"plains", "plain", "Plains", []string{"z", "a", "m"}}, {"numbers", "number", "Numbers", []string{"z", "a", "2"}}, {"spaces", "space", "Spaces", []string{"z", "a", " a"}}} {
		edges := s.edges(t, tc.list, "")
		require.Len(t, edges, 3)
		for i, value := range tc.values {
			assert.Equal(t, id(tc.table, value), edges[i].Node.ID)
			assert.Equal(t, cursor(tc.table, value), edges[i].Cursor)
		}
		// In v0.14.0, the last number and the last space also had the ID and cursor of 'a'. They still mean 'a'.
		s.want(t, `{`+tc.one+`(id:"`+id(tc.table, "a")+`"){label}}`, `{"`+tc.one+`":{"label":20}}`)
		s.want(t, `{`+tc.list+`(after:"`+cursor(tc.table, "a")+`"){nodes{label}}}`, `{"`+tc.list+`":{"nodes":[{"label":30}]}}`)
	}
}

// TestEnumWithoutLabel has values that have no position: null, and the empty value that TiDB stores for invalid input. Paging by a column
// with nulls doesn't work yet for any type. An enum must do the same whatever the order of its labels.
func TestEnumWithoutLabel(t *testing.T) {
	requireIntegrationEnv(t)
	for _, labels := range []string{"'a','m','z'", "'z','a','m'"} {
		t.Run(labels, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			conn, err := db.DB.Conn(t.Context())
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			for _, statement := range []string{
				"SET SESSION sql_mode=''",
				"CREATE TABLE empties (id INT PRIMARY KEY, code ENUM(" + labels + ") NOT NULL, label INT NOT NULL, KEY(code))",
				"INSERT INTO empties VALUES (1,'bogus',10),(2,'bogus',20),(3,1,30),(4,2,40),(5,3,50)",
				"CREATE TABLE nullables (id INT PRIMARY KEY, code ENUM(" + labels + "), label INT NOT NULL, KEY(code))",
				"INSERT INTO nullables VALUES (1,NULL,10),(2,NULL,20),(3,1,30),(4,2,40),(5,3,50)",
			} {
				_, err := conn.ExecContext(t.Context(), statement)
				require.NoError(t, err, statement)
			}
			s := buildStoredKeySchema(t, db, nil)
			for _, tc := range []struct {
				list, direction string
				expected        []int
			}{
				{"empties", "ASC", []int{10, 20, 30, 40, 50}}, {"empties", "DESC", []int{50, 40, 30, 10, 20}},
				{"nullables", "ASC", []int{10, 30, 40, 50}}, {"nullables", "DESC", []int{50, 40, 30}},
			} {
				assert.Equal(t, tc.expected, s.pageLabels(t, tc.list, "first", "after", ",orderBy:{code:"+tc.direction+"}", 5), "%s %s", tc.list, tc.direction)
			}
		})
	}
}
