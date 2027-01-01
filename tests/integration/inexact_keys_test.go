//go:build integration
// +build integration

package integration

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/schemasnapshot"
	"tidb-graphql/internal/testutil/tidbcloud"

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
		"CREATE TABLE exacts (code DECIMAL(9,2) PRIMARY KEY, label INT)",
	}
}

// buildInexactSchema returns the signatures with each Decimal as a Float, so that the same tables with either type of key can be compared.
func buildInexactSchema(t *testing.T, db *tidbcloud.TestDB, filters schemafilter.Config) (storedKeySchema, map[string]string) {
	t.Helper()
	s := buildFilteredSchema(t, db, filters)
	out := map[string]string{}
	for field, typ := range s.signatures() {
		out[strings.ReplaceAll(field, "Decimal", "Float")] = strings.ReplaceAll(typ, "Decimal", "Float")
	}
	return s, out
}

// TestInexactKeysSchema compares tables that have a FLOAT or DOUBLE in their keys with the same tables with a DECIMAL.
func TestInexactKeysSchema(t *testing.T) {
	requireIntegrationEnv(t)
	exact := tidbcloud.NewTestDB(t)
	execStatements(t, exact.DB, inexactKeyTables("DECIMAL(9,2)")...)
	settings := map[string]schemafilter.Config{
		"none": {},
		"part of the keys hidden": denyColumns(map[string][]string{
			"parts": {"org_id"}, "offers": {"org"}, "price_tags": {"tag_id"}, "price_marks": {"price_code"}, "trios": {"box_code"}}),
		"writes denied": {DenyMutationTables: []string{"odds", "price_tags"}, DenyMutationColumns: map[string][]string{"*": {"*_id", "box_code"}}},
		"whole keys hidden": denyColumns(map[string][]string{
			"prices": {"code"}, "meters": {"id"}, "parts": {"org_id", "code"}, "odds": {"code"}, "boxes": {"code"}, "kids": {"*_code"}, "offers": {"price"},
			"sales": {"price"}, "deals": {"price"}, "price_tags": {"price_code"}, "price_marks": {"price_code"}, "box_marks": {"box_code"}, "trios": {"box_code"}}),
	}
	twins := map[string]map[string]string{}
	for name, filters := range settings {
		_, twins[name] = buildInexactSchema(t, exact, filters)
	}
	for _, typ := range []string{"FLOAT", "DOUBLE", "REAL", "FLOAT(9,2)", "DOUBLE UNSIGNED"} {
		t.Run(typ, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			execStatements(t, db.DB, inexactKeyTables(typ)...)
			for name, filters := range settings {
				s, got := buildInexactSchema(t, db, filters)
				changed := map[string]string{}
				for field, fieldType := range got {
					if want := twins[name][field]; want != fieldType {
						changed[field] = want + " -> " + fieldType
					}
				}
				for field, change := range changed {
					assert.Contains(t, []string{"Float -> Float!", "Int -> Int!"}, change, "%s: %s", name, field)
				}
				if name == "whole keys hidden" {
					assert.Empty(t, without(got, slices.Sorted(maps.Keys(twins[name]))), "a key that is hidden completely loses nothing more")
					assert.Empty(t, changed)
				}
				if name != "none" {
					continue
				}
				assert.Equal(t, map[string]string{
					"CreateBoxMarkInput.boxCode": "Float -> Float!", "CreateDealInput.price": "Float -> Float!", "CreateKidInput.boxCode": "Float -> Float!",
					"CreateSaleInput.orgId": "Int -> Int!", "CreateSaleInput.price": "Float -> Float!", "CreateOrgDealsNestedInput.price": "Float -> Float!",
					"CreateOrgTriosNestedInput.boxCode": "Float -> Float!", "CreateTagBoxMarksNestedInput.boxCode": "Float -> Float!",
					"CreateTagPriceMarksNestedInput.priceCode": "Float -> Float!", "CreateTagTriosNestedInput.boxCode": "Float -> Float!",
				}, changed)
				types := map[string]bool{}
				for field := range got {
					typeName, _, _ := strings.Cut(field, ".")
					types[typeName] = true
				}
				goneTypes, lost := map[string]bool{}, []string{}
				for _, field := range without(got, slices.Sorted(maps.Keys(twins[name]))) {
					if typeName, _, _ := strings.Cut(field, "."); types[typeName] {
						lost = append(lost, field)
					} else {
						goneTypes[typeName] = true
					}
				}
				assert.Equal(t, strings.Fields(inexactKeyLostFields), lost)
				assert.Equal(t, strings.Fields(inexactKeyGoneTypes), slices.Sorted(maps.Keys(goneTypes)))
				assert.Equal(t, []string{"BoxMarks", "Boxes", "Deals", "Exacts", "Kids", "Offers", "Orgs", "Sales", "Tags"}, s.nodes())
			}
		})
	}
}

// Fields that go from types that stay, and types that go.
const inexactKeyLostFields = `BoxMarks.box BoxMarksWhere.box Boxes.boxMarks Boxes.kids Boxes.trios BoxesWhere.boxMarks BoxesWhere.kids BoxesWhere.trios
	ConnectPriceInput.id CreateBoxInput.boxMarksCreate CreateBoxInput.kidsCreate CreateBoxInput.triosCreate CreateBoxMarkInput.boxConnect
	CreateDealInput.orgConnect CreateKidInput.boxCodeRefConnect CreateKidInput.priceCodeRefConnect CreateOrgDealsNestedInput.orgConnect
	CreateOrgTriosNestedInput.boxCodeRefConnect CreateSaleInput.orgConnect CreateTagBoxMarksNestedInput.boxConnect CreateTagInput.pricesConnect
	CreateTagPriceMarksNestedInput.priceConnect CreateTagTriosNestedInput.boxCodeRefConnect Deals.org DealsWhere.org Kids.boxCodeRef
	Kids.priceCodeRef KidsWhere.boxCodeRef KidsWhere.priceCodeRef Meters.id Mutation.createMeter Mutation.createOdd Mutation.createPart
	Mutation.createPrice Mutation.createPriceMark Mutation.createTrio Mutation.deleteMeter Mutation.deleteOdd Mutation.deletePart
	Mutation.deletePrice Mutation.deletePriceMark Mutation.deleteTrio Mutation.updateMeter Mutation.updateOdd Mutation.updatePart
	Mutation.updatePrice Mutation.updatePriceMark Odds.id Orgs.parts Orgs.trios Parts.id PriceMarks.id PriceMarks.price Prices.id
	Prices.priceCodeKids Prices.priceMarks Prices.tags Query.boxMark_by_boxCode_tagId Query.box_by_code Query.meter Query.meter_by_databaseId
	Query.meters Query.odd Query.odd_by_code Query.odds Query.offer_by_org_price Query.part Query.part_by_orgId_code Query.parts Query.price
	Query.priceMark Query.priceMark_by_priceCode_tagId Query.priceMarks Query.price_by_code Query.prices Query.searchPricesByEmbVector
	Query.trio Query.trio_by_boxCode_orgId_tagId Query.trios Sales.org SalesWhere.org Tags.priceMarks Tags.prices Tags.trios TagsWhere.prices
	Trios.boxCodeRef Trios.id`

const inexactKeyGoneTypes = `BoxesScalarWhere BoxesWhereToOneRelationFilter ConnectBoxByCodeInput ConnectBoxByNInput ConnectBoxInput ConnectOfferByOrgPriceInput
	ConnectOfferInput CreateBoxBoxMarksNestedInput CreateBoxKidsNestedInput CreateBoxTriosNestedInput CreateMeterInput CreateMeterSuccess
	CreateOddInput CreateOddSuccess CreatePartInput CreatePartSuccess CreatePriceInput CreatePriceMarkInput CreatePriceMarkSuccess
	CreatePricePriceCodeKidsNestedInput CreatePricePriceMarksNestedInput CreatePricePriceNKidsNestedInput CreatePriceSuccess CreateTrioInput
	CreateTrioSuccess DeleteMeterSuccess DeleteOddSuccess DeletePartSuccess DeletePriceMarkSuccess DeletePriceSuccess DeleteTrioSuccess
	KidsScalarWhere KidsWhereToManyRelationFilter MetersAggregateFields MetersAvgFields MetersConnection MetersCountDistinctFields MetersEdge
	MetersMaxFields MetersMinFields MetersOrderByClauseInput MetersSumFields MetersWhere OddsAggregateFields OddsAvgFields OddsConnection
	OddsCountDistinctFields OddsEdge OddsMaxFields OddsMinFields OddsOrderByClauseInput OddsSumFields OddsWhere OffersScalarWhere
	OffersWhereToOneRelationFilter PartsAggregateFields PartsAvgFields PartsConnection PartsCountDistinctFields PartsEdge PartsMaxFields
	PartsMinFields PartsOrderByClauseInput PartsSumFields PartsWhere PriceMarksAggregateFields PriceMarksAvgFields PriceMarksConnection
	PriceMarksCountDistinctFields PriceMarksEdge PriceMarksMaxFields PriceMarksMinFields PriceMarksOrderByClauseInput PriceMarksSumFields
	PriceMarksWhere PricesAggregateFields PricesAvgFields PricesConnection PricesCountDistinctFields PricesEdge PricesEmbVectorConnection
	PricesEmbVectorEdge PricesMaxFields PricesMinFields PricesOrderByClauseInput PricesSumFields PricesWhere PricesWhereToManyRelationFilter
	TagsWhereToManyRelationFilter TriosAggregateFields TriosAvgFields TriosConnection TriosCountDistinctFields TriosEdge TriosMaxFields
	TriosMinFields TriosOrderByClauseInput TriosSumFields TriosWhere UpdateMeterSetInput UpdateMeterSuccess UpdateOddSetInput UpdateOddSuccess
	UpdatePartSetInput UpdatePartSuccess UpdatePriceMarkSetInput UpdatePriceMarkSuccess UpdatePriceSetInput UpdatePriceSuccess`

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
