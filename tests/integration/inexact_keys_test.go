//go:build integration
// +build integration

package integration

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/schemasnapshot"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A FLOAT or DOUBLE doesn't identify a row, so keys with such a column aren't used. inexactKeyTables has each kind of key with a column of typ.
func inexactKeyTables(typ string) []string {
	return []string{
		"CREATE TABLE orgs (id INT PRIMARY KEY)", "CREATE TABLE tags (id INT PRIMARY KEY)",
		// The primary key: one column, a column called id, one of two columns, and next to another column called id.
		"CREATE TABLE prices (code " + typ + " PRIMARY KEY, n INT NOT NULL UNIQUE, label INT, emb VECTOR(2))",
		"CREATE TABLE meters (id " + typ + " PRIMARY KEY, n INT UNIQUE)",
		"CREATE TABLE parts (org_id INT NOT NULL, code " + typ + " NOT NULL, label INT, PRIMARY KEY(org_id,code), FOREIGN KEY(org_id) REFERENCES orgs(id))",
		"CREATE TABLE odds (code " + typ + " PRIMARY KEY, id INT NOT NULL UNIQUE, label INT)",
		// A unique index, and foreign keys of one and two columns. The org of a deal can also be set through its other foreign key.
		"CREATE TABLE boxes (id INT PRIMARY KEY, code " + typ + " UNIQUE, n INT UNIQUE)",
		"CREATE TABLE kids (id INT PRIMARY KEY, price_code " + typ + ", box_code " + typ + " NOT NULL, price_n INT, FOREIGN KEY(price_code) REFERENCES prices(code), FOREIGN KEY(box_code) REFERENCES boxes(code), FOREIGN KEY(price_n) REFERENCES prices(n))",
		"CREATE TABLE offers (id INT PRIMARY KEY, org INT NOT NULL, price " + typ + " NOT NULL, UNIQUE(org,price))",
		"CREATE TABLE sales (id INT PRIMARY KEY, org_id INT NOT NULL, price " + typ + " NOT NULL, FOREIGN KEY(org_id,price) REFERENCES offers(org,price))",
		"CREATE TABLE deals (id INT PRIMARY KEY, org_id INT NOT NULL, price " + typ + " NOT NULL, FOREIGN KEY(org_id,price) REFERENCES offers(org,price), FOREIGN KEY(org_id) REFERENCES orgs(id))",
		// Junction tables: pure, with an attribute, with a key of its own, and with three foreign keys.
		"CREATE TABLE price_tags (price_code " + typ + " NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(price_code,tag_id), FOREIGN KEY(price_code) REFERENCES prices(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE price_marks (price_code " + typ + " NOT NULL, tag_id INT NOT NULL, note INT, PRIMARY KEY(price_code,tag_id), FOREIGN KEY(price_code) REFERENCES prices(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE box_marks (id INT PRIMARY KEY, box_code " + typ + " NOT NULL, tag_id INT NOT NULL, UNIQUE(box_code,tag_id), FOREIGN KEY(box_code) REFERENCES boxes(code), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		"CREATE TABLE trios (box_code " + typ + " NOT NULL, org_id INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(box_code,org_id,tag_id), FOREIGN KEY(box_code) REFERENCES boxes(code), FOREIGN KEY(org_id) REFERENCES orgs(id), FOREIGN KEY(tag_id) REFERENCES tags(id))",
		// Both types are always in the schema, so that the filters for both are compared.
		"CREATE TABLE exacts (code DECIMAL(9,2) PRIMARY KEY, ordinary FLOAT)",
	}
}

// inexactKeySchema returns each field, argument and Node of the schema. A field of type Decimal counts as a Float, so that the same tables with
// either type of key can be compared.
func inexactKeySchema(t *testing.T, db *tidbcloud.TestDB, filters schemafilter.Config) map[string]string {
	t.Helper()
	s := buildFilteredSchema(t, db, filters)
	all := s.signatures()
	for _, name := range s.nodes() {
		all[name+" implements Node"] = "yes"
	}
	for name, typ := range s.TypeMap() {
		if object, ok := typ.(*graphql.Object); ok && !strings.HasPrefix(name, "__") {
			for field, def := range object.Fields() {
				for _, arg := range def.Args {
					all[name+"."+field+"("+arg.Name()+")"] = arg.Type.String()
				}
			}
		}
	}
	require.Contains(t, all, "DecimalFilter.eq")
	require.Contains(t, all, "FloatFilter.eq")
	for key, typ := range all {
		all[key] = strings.ReplaceAll(typ, "Decimal", "Float")
	}
	return all
}

// schemaDifferences lists what is gone, changed or new. For a type that is gone it doesn't list the fields.
func schemaDifferences(before, after map[string]string) string {
	types := map[string]bool{}
	for key := range after {
		types[strings.FieldsFunc(key, func(r rune) bool { return r == '.' || r == ' ' })[0]] = true
	}
	lines := map[string]bool{}
	for key, typ := range before {
		typeName := strings.FieldsFunc(key, func(r rune) bool { return r == '.' || r == ' ' })[0]
		field, _, isArgument := strings.Cut(key, "(")
		switch now, stays := after[key]; {
		case !types[typeName]:
			lines["- type "+typeName] = true
		case !stays && (!isArgument || after[field] != ""):
			lines["- "+key] = true
		case stays && now != typ:
			lines["~ "+key+": "+typ+" -> "+now] = true
		}
	}
	for key, typ := range after {
		if before[key] == "" {
			lines["+ "+key+": "+typ] = true
		}
	}
	return strings.Join(slices.Sorted(maps.Keys(lines)), "\n") + "\n"
}

// TestInexactKeysSchema compares tables that have a FLOAT or DOUBLE in their keys with the same tables with a DECIMAL. In v0.14.2, the
// schemas only differed in the types Float and Decimal. The differences are in testdata, for each filter setting. `just update-schema-snapshot` writes them again.
func TestInexactKeysSchema(t *testing.T) {
	requireIntegrationEnv(t)
	exact := tidbcloud.NewTestDB(t)
	execStatements(t, exact.DB, inexactKeyTables("DECIMAL(9,2)")...)
	settings := map[string]schemafilter.Config{
		"no_filters": {},
		"part_of_the_keys_hidden": denyColumns(map[string][]string{
			"parts": {"org_id"}, "offers": {"org"}, "price_tags": {"tag_id"}, "price_marks": {"price_code"}, "trios": {"box_code"}}),
		"writes_denied": {DenyMutationTables: []string{"odds", "price_tags"}, DenyMutationColumns: map[string][]string{"*": {"*_id", "box_code"}}},
		"whole_keys_hidden": denyColumns(map[string][]string{
			"prices": {"code"}, "meters": {"id"}, "parts": {"org_id", "code"}, "odds": {"code"}, "boxes": {"code"}, "kids": {"*_code"}, "offers": {"price"},
			"sales": {"price"}, "deals": {"price"}, "price_tags": {"price_code"}, "price_marks": {"price_code"}, "box_marks": {"box_code"}, "trios": {"box_code"}}),
	}
	twins := map[string]map[string]string{}
	for name, filters := range settings {
		twins[name] = inexactKeySchema(t, exact, filters)
	}
	for _, typ := range []string{"FLOAT", "DOUBLE", "REAL", "FLOAT(9,2)", "DOUBLE UNSIGNED"} {
		t.Run(typ, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			execStatements(t, db.DB, inexactKeyTables(typ)...)
			for name, filters := range settings {
				differences := schemaDifferences(twins[name], inexactKeySchema(t, db, filters))
				if name == "whole_keys_hidden" {
					assert.Equal(t, "\n", differences, "a key that is hidden completely loses nothing more")
					continue
				}
				update := typ == "FLOAT" && os.Getenv("UPDATE_SCHEMA_SNAPSHOT") == "1"
				assert.NoError(t, schemasnapshot.Compare(filepath.Join("testdata", "inexact_keys", name+".txt"), differences, update))
			}
		})
	}
}

// TestInexactKeysWarnings has keys that a filter also hides a part of. Each key has one warning, for the first reason.
func TestInexactKeysWarnings(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB,
		"CREATE TABLE prices (code FLOAT PRIMARY KEY, n DOUBLE, m INT, UNIQUE KEY n(n), UNIQUE KEY nm(n,m), KEY plain(n))",
		"CREATE TABLE parts (org INT NOT NULL, code FLOAT NOT NULL, PRIMARY KEY(org,code))",
		"CREATE TABLE gone (code FLOAT PRIMARY KEY)",
		"CREATE TABLE kids (id INT PRIMARY KEY, org INT, code FLOAT, n DOUBLE, CONSTRAINT kid_part FOREIGN KEY(org,code) REFERENCES parts(org,code), CONSTRAINT kid_price FOREIGN KEY(n) REFERENCES prices(n))")
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	buildFilteredSchema(t, db, denyColumns(map[string][]string{"parts": {"org"}, "gone": {"code"}}))
	var got []string
	for line := range strings.Lines(logs.String()) {
		var entry struct{ Msg, Database, Table, Key string }
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		if reason, ok := strings.CutPrefix(entry.Msg, "key is not used because "); ok {
			assert.Equal(t, db.DatabaseName, entry.Database)
			got = append(got, entry.Table+" "+entry.Key+": "+reason)
		}
	}
	const inexact, hidden = ": it has a FLOAT or DOUBLE column", ": schema_filters hides some of its columns"
	assert.ElementsMatch(t, []string{"prices PRIMARY" + inexact, "prices n" + inexact, "prices nm" + inexact, "kids kid_price" + inexact, "parts PRIMARY" + hidden, "kids kid_part" + hidden}, got)
}

// TestInexactKeysSelector has two unique indexes that want the same name in a connect. In v0.14.2 neither could be used, because the schema
// had the fields of one and the server read those of the other. Now the one that is left works, whatever the order of the indexes is.
func TestInexactKeysSelector(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE rates (id INT PRIMARY KEY, tax FLOAT, rate INT, tax_rate INT, UNIQUE(tax,rate), UNIQUE(tax_rate))", "INSERT INTO rates VALUES (1,1.5,2,3),(2,2.5,3,2)",
		"CREATE TABLE bills (id INT PRIMARY KEY AUTO_INCREMENT, rate_id INT, FOREIGN KEY(rate_id) REFERENCES rates(id))")
	for range 8 { // the order of the indexes differs between builds
		s := buildStoredKeySchema(t, db, nil)
		s.mutate(t, "mutation{createBill(input:{rateConnect:{byTaxRate:{taxRate:3}}}){__typename}}", "CreateBillSuccess")
		_, errs := s.do(t.Context(), "mutation{createBill(input:{rateConnect:{byTaxRate:{tax:1.5,rate:2}}}){__typename}}")
		assert.Contains(t, errs, "invalid value")
	}
	assert.Equal(t, []string{"1"}, queryStrings(t, db, "SELECT DISTINCT rate_id FROM bills"))
}

// TestInexactKeysUse checks what still works for tables with such keys, and what an old request for the rest gets.
func TestInexactKeysUse(t *testing.T) {
	requireIntegrationEnv(t)
	for _, typ := range []string{"FLOAT", "DOUBLE"} {
		for _, mode := range batchDriverModes {
			t.Run(typ+"/"+mode.name, func(t *testing.T) {
				db := tidbcloud.NewTestDB(t)
				execStatements(t, db.DB, inexactKeyTables(typ)...)
				execStatements(t, db.DB, "INSERT INTO orgs VALUES (1)", "INSERT INTO prices (code,n,label) VALUES (0.1,1,10),(0.3,2,20)", "INSERT INTO odds VALUES (1.5,7,70)",
					"INSERT INTO boxes VALUES (1,0.1,1),(2,0.3,2)", "INSERT INTO kids VALUES (1,0.1,0.1,1),(2,NULL,0.3,2)")
				schema, executor := buildKeySchema(t, db, mode.interpolate, nil)
				s := storedKeySchema{schema, executor}

				data, errs := s.do(t.Context(), `{node(id:"`+encodeStored(`["Prices",0.1]`)+`"){id}}`)
				assert.Equal(t, `{"node":null}`, data)
				assert.Equal(t, "table prices has no primary key", errs)

				s.want(t, `{price_by_n(n:1){code label}}`, `{"price_by_n":{"code":0.1,"label":10}}`)
				s.want(t, `{odd_by_id(id:7){code label}}`, `{"odd_by_id":{"code":1.5,"label":70}}`)
				s.want(t, `{kids{nodes{databaseId boxCode priceNRef{label}}}}`,
					`{"kids":{"nodes":[{"databaseId":1,"boxCode":0.1,"priceNRef":{"label":10}},{"databaseId":2,"boxCode":0.3,"priceNRef":{"label":20}}]}}`)
				s.want(t, `{boxes(where:{code:{gt:0.2}}){nodes{databaseId}}}`, `{"boxes":{"nodes":[{"databaseId":2}]}}`)
				s.want(t, `{boxes(orderBy:{code:DESC},orderByPolicy:ALLOW_NON_PREFIX){nodes{code} aggregate{max{code}}}}`, `{"boxes":{"nodes":[{"code":0.3},{"code":0.1}],"aggregate":{"max":{"code":0.3}}}}`)

				s.mutate(t, `mutation{createKid(input:{databaseId:3,boxCode:0.3,priceNRefConnect:{byN:{n:1}}}){__typename}}`, "CreateKidSuccess")
				assert.Equal(t, []string{"1"}, queryStrings(t, db, "SELECT price_n FROM kids WHERE id=3 AND box_code=(SELECT code FROM boxes WHERE id=2)"))
				s.mutate(t, `mutation{updateBox(id:"`+encodeStored(`["Boxes",2]`)+`",set:{n:5}){__typename}}`, "UpdateBoxSuccess")
				s.mutate(t, `mutation{createBox(input:{databaseId:3,code:1e20}){__typename}}`, "CreateBoxSuccess")
				s.mutate(t, `mutation{createOrg(input:{databaseId:2,partsCreate:[{code:1e20,label:1},{code:0.1,label:2}]}){__typename}}`, "CreateOrgSuccess")
				assert.Equal(t, []string{"2", "1"}, queryStrings(t, db, "SELECT label FROM parts WHERE org_id=2 ORDER BY code"))
			})
		}
	}
}

// TestInexactKeysNames has two relationships that want the same name. The one that stays keeps the name that it has today, and its rows.
func TestInexactKeysNames(t *testing.T) {
	requireIntegrationEnv(t)
	for _, typ := range []string{"FLOAT", "DOUBLE"} {
		t.Run(typ, func(t *testing.T) {
			main, other := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
			execStatements(t, main.DB,
				"CREATE TABLE stalls (id INT PRIMARY KEY, code "+typ+" UNIQUE, n INT UNIQUE)", "INSERT INTO stalls VALUES (1,1.5,10),(2,2.5,20)",
				"CREATE TABLE clash (id INT PRIMARY KEY, stall_id "+typ+", stall_fk INT, CONSTRAINT a1 FOREIGN KEY(stall_id) REFERENCES stalls(code), CONSTRAINT a2 FOREIGN KEY(stall_fk) REFERENCES stalls(n))",
				"INSERT INTO clash VALUES (1,1.5,20)",
				// The stalls of a gem and the table gem both want to be called gems.
				"CREATE TABLE gems (id INT PRIMARY KEY, label INT)", "INSERT INTO gems VALUES (1,100),(2,200)",
				"CREATE TABLE stall_gems (stall_id INT NOT NULL, gem_id INT NOT NULL, PRIMARY KEY(stall_id,gem_id), FOREIGN KEY(stall_id) REFERENCES stalls(id), FOREIGN KEY(gem_id) REFERENCES gems(id))",
				"INSERT INTO stall_gems VALUES (1,2)",
				"CREATE TABLE gem (id INT PRIMARY KEY, label INT, stall_code "+typ+", FOREIGN KEY(stall_code) REFERENCES stalls(code))", "INSERT INTO gem VALUES (1,300,1.5)")
			stalls := quoteDatabaseName(main.DatabaseName) + ".stalls"
			execStatements(t, other.DB, "CREATE TABLE far (id INT PRIMARY KEY, stall_id "+typ+", stall_fk INT, CONSTRAINT b1 FOREIGN KEY(stall_id) REFERENCES "+stalls+"(code), CONSTRAINT b2 FOREIGN KEY(stall_fk) REFERENCES "+stalls+"(n))",
				"INSERT INTO far VALUES (1,1.5,20)")
			s := buildStoredKeySchema(t, main, func(cfg *schemarefresh.BuildSchemaConfig) {
				cfg.Databases = []schemarefresh.DatabaseBuildEntry{{Name: main.DatabaseName, Namespace: "main"}, {Name: other.DatabaseName, Namespace: "other"}}
			})
			for _, query := range [][2]string{
				{"{main{clashes{nodes{stallRef{n}}}}}", `{"main":{"clashes":{"nodes":[{"stallRef":{"n":20}}]}}}`},
				{"{main{stall_by_n(n:20){stallClashesRel{nodes{databaseId}}}}}", `{"main":{"stall_by_n":{"stallClashesRel":{"nodes":[{"databaseId":1}]}}}}`},
				{"{other{fars{nodes{stallRef{n}}}}}", `{"other":{"fars":{"nodes":[{"stallRef":{"n":20}}]}}}`},
				{"{main{stall_by_n(n:10){gemsRel{nodes{label}}}}}", `{"main":{"stall_by_n":{"gemsRel":{"nodes":[{"label":200}]}}}}`},
			} {
				s.want(t, query[0], query[1])
			}
			for _, query := range []string{"{main{clashes{nodes{stall{n}}}}}", "{main{stall_by_n(n:20){stallClashes{nodes{databaseId}}}}}", "{other{fars{nodes{stall{n}}}}}", "{main{stall_by_n(n:10){gems{nodes{label}}}}}"} {
				_, errs := s.do(t.Context(), query)
				assert.Contains(t, errs, "Cannot query field", query)
			}
		})
	}
}

// TestInexactKeysHiddenNames has the two names that were hidden behind a field that goes. Requests for the old field fail validation.
func TestInexactKeysHiddenNames(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE refs (id INT PRIMARY KEY, a FLOAT UNIQUE, label INT)", "INSERT INTO refs VALUES (1,1.5,5)",
		"CREATE TABLE things (id INT PRIMARY KEY, database_id_id FLOAT, FOREIGN KEY(database_id_id) REFERENCES refs(a))", "INSERT INTO things VALUES (1,1.5)")
	s := buildStoredKeySchema(t, db, nil)
	_, errs := s.do(t.Context(), "{things{nodes{databaseId{label}}}}")
	assert.Contains(t, errs, "must not have a sub selection")

	db = tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE refs (a FLOAT PRIMARY KEY, label INT, serial INT UNIQUE)", "INSERT INTO refs VALUES (1.5,5,1)")
	s = buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
		cfg.Databases = []schemarefresh.DatabaseBuildEntry{{Name: db.DatabaseName, Namespace: "node"}}
	})
	_, errs = s.do(t.Context(), `{node(id:"`+encodeStored(`["Node_Refs",1.5]`)+`"){id}}`)
	assert.Contains(t, errs, `Unknown argument "id" on field "node"`)
	s.want(t, "{node{ref_by_serial(serial:1){label}}}", `{"node":{"ref_by_serial":{"label":5}}}`)
}

// TestInexactKeysOnly has no other table, so the schema only has its placeholder.
func TestInexactKeysOnly(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE prices (code DOUBLE PRIMARY KEY, label INT)")
	s := buildStoredKeySchema(t, db, nil)
	assert.Equal(t, []string{"_schema"}, slices.Collect(maps.Keys(s.QueryType().Fields())))
	assert.Nil(t, s.MutationType())
	_, err := schemasnapshot.Print(s.Schema)
	require.NoError(t, err)
}
