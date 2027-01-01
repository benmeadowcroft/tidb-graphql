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

	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Column filters apply to a key as a whole, so a key with a hidden column isn't used. parts has a key of two columns, and the other tables
// refer to it in different ways.
var filteredKeyTables = []string{
	"CREATE TABLE orgs (id INT PRIMARY KEY, name VARCHAR(9))",
	"CREATE TABLE tags (id INT PRIMARY KEY, name VARCHAR(9))",
	// extra isn't part of any key. The column id isn't part of the primary key.
	`CREATE TABLE parts (org_id INT, code INT, id INT, label INT, extra INT, serial INT, emb VECTOR(2), PRIMARY KEY(org_id,code), UNIQUE KEY(serial),
		FOREIGN KEY(org_id) REFERENCES orgs(id))`,
	// Both relationships of kids would be called org.
	`CREATE TABLE kids (id INT PRIMARY KEY, org_id INT, code INT, CONSTRAINT kids_1 FOREIGN KEY(org_id,code) REFERENCES parts(org_id,code),
		CONSTRAINT kids_2 FOREIGN KEY(org_id) REFERENCES orgs(id))`,
	`CREATE TABLE loans (id INT PRIMARY KEY, org_id INT NOT NULL, code INT NOT NULL DEFAULT 1, FOREIGN KEY(org_id,code) REFERENCES parts(org_id,code))`,
	"CREATE TABLE labels (id INT PRIMARY KEY, serial INT, FOREIGN KEY(serial) REFERENCES parts(serial))",
	// A pure and an attribute junction.
	`CREATE TABLE part_tags (org_id INT NOT NULL, code INT NOT NULL, tag_id INT NOT NULL, PRIMARY KEY(org_id,code,tag_id),
		FOREIGN KEY(org_id,code) REFERENCES parts(org_id,code), FOREIGN KEY(tag_id) REFERENCES tags(id))`,
	`CREATE TABLE part_marks (org_id INT NOT NULL, code INT NOT NULL, tag_id INT NOT NULL, note VARCHAR(9), PRIMARY KEY(org_id,code,tag_id),
		FOREIGN KEY(org_id,code) REFERENCES parts(org_id,code), FOREIGN KEY(tag_id) REFERENCES tags(id))`,
	// The key of pages contains a column called id.
	"CREATE TABLE pages (tenant INT, id INT, serial INT, body VARCHAR(9), PRIMARY KEY(tenant,id), UNIQUE KEY(serial))",
	"INSERT INTO orgs VALUES (1,'a'),(2,'b')", "INSERT INTO tags VALUES (1,'x'),(2,'y')",
	"INSERT INTO parts VALUES (1,1,71,11,0,1,'[1,0]'),(1,2,72,12,0,2,'[1,0]'),(2,1,73,21,0,3,'[1,0]')",
	"INSERT INTO kids VALUES (1,1,1),(2,1,2),(3,2,1)", "INSERT INTO loans VALUES (1,1,2)", "INSERT INTO labels VALUES (1,2)",
	"INSERT INTO part_tags VALUES (1,1,1),(1,2,2)", "INSERT INTO part_marks VALUES (1,1,1,'n'),(1,2,2,'o')", "INSERT INTO pages VALUES (1,5,1,'p'),(2,5,2,'q')",
}

func newFilteredKeyDB(t *testing.T) *tidbcloud.TestDB {
	t.Helper()
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	if _, err := db.DB.Exec("CREATE TABLE vector_check (v VECTOR(2))"); vectorFeatureUnavailable(err) {
		t.Skipf("vectors are not available: %v", err)
	}
	execStatements(t, db.DB, "DROP TABLE IF EXISTS vector_check")
	execStatements(t, db.DB, filteredKeyTables...)
	return db
}

func buildFilteredSchema(t *testing.T, db *tidbcloud.TestDB, filters schemafilter.Config) storedKeySchema {
	t.Helper()
	return buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
		cfg.GlobalFilters, cfg.VectorMaxTopK = filters, 100
	})
}

// signatures returns the type of every field of every object and input, such as "Kids.org": "Parts".
func (s storedKeySchema) signatures() map[string]string {
	out := map[string]string{}
	for name, typ := range s.TypeMap() {
		if strings.HasPrefix(name, "__") {
			continue
		}
		switch typ := typ.(type) {
		case *graphql.Object:
			for field, def := range typ.Fields() {
				out[name+"."+field] = def.Type.String()
			}
		case *graphql.InputObject:
			for field, def := range typ.Fields() {
				out[name+"."+field] = def.Type.String()
			}
		}
	}
	return out
}

// without returns the fields that got doesn't have.
func without(got map[string]string, fields []string) []string {
	return slices.DeleteFunc(slices.Clone(fields), func(field string) bool { _, ok := got[field]; return ok })
}

// nodes returns the types that implement Node.
func (s storedKeySchema) nodes() []string {
	var out []string
	for name, typ := range s.TypeMap() {
		if object, ok := typ.(*graphql.Object); ok && slices.ContainsFunc(object.Interfaces(), func(i *graphql.Interface) bool { return i.Name() == "Node" }) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// partTagsField reports whether the field is only there if part_tags is an attribute junction.
func partTagsField(field string) bool {
	typ, name, _ := strings.Cut(field, ".")
	switch typ {
	case "CreatePartTagInput", "CreatePartTagSuccess", "CreateTagPartTagsNestedInput", "DeletePartTagSuccess", "PartTags", "PartTagsAggregateFields", "PartTagsAvgFields",
		"PartTagsConnection", "PartTagsCountDistinctFields", "PartTagsEdge", "PartTagsMaxFields", "PartTagsMinFields", "PartTagsOrderByClauseInput", "PartTagsScalarWhere",
		"PartTagsSumFields", "PartTagsWhere", "PartTagsWhereToManyRelationFilter":
		return true
	case "Query":
		return name == "partTag" || name == "partTag_by_orgId_code_tagId" || name == "partTags"
	case "Mutation":
		return name == "createPartTag" || name == "deletePartTag"
	case "Tags", "TagsWhere":
		return name == "partTags"
	}
	return field == "CreateTagInput.partTagsCreate"
}

func merged(a, b map[string]string) map[string]string {
	out := maps.Clone(a)
	maps.Copy(out, b)
	return out
}

func denyColumns(columns map[string][]string) schemafilter.Config {
	return schemafilter.Config{DenyColumns: columns}
}

func TestFilteredKeys(t *testing.T) {
	db := newFilteredKeyDB(t)
	unfiltered := buildFilteredSchema(t, db, schemafilter.Config{})
	full := unfiltered.signatures()

	// What depends on the key of parts as a whole.
	needsPartsKey := []string{
		"Query.parts", "Query.part", "Query.searchPartsByEmbVector", "Mutation.createPart", "Mutation.updatePart", "Mutation.deletePart", "Parts.id", "Orgs.parts",
		"Parts.tags", "Parts.partMarks", "Tags.parts", "Kids.org", "Loans.org", "PartMarks.part", "KidsWhere.org", "CreateTagInput.partsConnect",
		"CreateKidInput.orgConnect", "CreateLoanInput.orgConnect", "CreateTagPartMarksNestedInput.partConnect", "ConnectPartInput.id",
		"Query.part_by_orgId_code", "LoansWhere.org", "PartMarksWhere.part", "TagsWhere.parts", "CreateOrgKidsNestedInput.orgConnect", "CreatePartMarkInput.partConnect",
	}
	stays := []string{
		"Query.part_by_serial", "Query.kids", "Kids.orgRef", "Query.tags", "Query.labels", "Query.node", "Parts.label", "Parts.serial", "Parts.org", "Orgs.kids", "Tags.partMarks",
		"Labels.serialRef", "CreateLabelInput.serialRefConnect", "ConnectPartInput.bySerial", "CreateOrgInput.partsCreate", "CreateTagInput.partMarksCreate",
		"Mutation.createKid", "Mutation.createLabel", "Query.pages",
	}
	required := map[string]string{
		"CreateLoanInput.orgId": "Int!", "CreatePartMarkInput.orgId": "Int!", "CreatePartMarkInput.code": "Int!",
		"CreateTagPartMarksNestedInput.orgId": "Int!", "CreateTagPartMarksNestedInput.code": "Int!",
	}

	partsCode := []string{"Parts.code", "PartsScalarWhere.code", "CreateOrgPartsNestedInput.code"}
	const partsTypes = `CreatePartInput CreatePartLabelsNestedInput CreatePartPartMarksNestedInput CreatePartResult CreatePartSuccess DeletePartResult
		DeletePartSuccess LabelsScalarWhere LabelsWhereToManyRelationFilter PartsAggregateFields PartsAvgFields PartsConnection
		PartsCountDistinctFields PartsEdge PartsEmbVectorConnection PartsEmbVectorEdge PartsMaxFields PartsMinFields
		PartsOrderByClauseInput PartsSumFields PartsWhere TagsWhereToManyRelationFilter UpdatePartResult UpdatePartSetInput
		UpdatePartSuccess VectorDistanceMetric`
	const partMarksTypes = `CreatePartMarkInput CreatePartMarkResult CreatePartMarkSuccess CreatePartPartMarksNestedInput CreateTagPartMarksNestedInput
		DeletePartMarkResult DeletePartMarkSuccess PartMarksAggregateFields PartMarksAvgFields PartMarksConnection
		PartMarksCountDistinctFields PartMarksEdge PartMarksMaxFields PartMarksMinFields PartMarksOrderByClauseInput
		PartMarksScalarWhere PartMarksSumFields PartMarksWhere PartMarksWhereToManyRelationFilter TagsWhereToOneRelationFilter
		UpdatePartMarkResult UpdatePartMarkSetInput UpdatePartMarkSuccess`

	for _, tc := range []struct {
		name        string
		filters     schemafilter.Config
		gone, stays []string
		changed     map[string]string // inputs that are required without a connect
		hidden      []string          // the fields of the hidden column
		goneTypes   string
		partTags    bool     // part_tags is an attribute junction with this filter
		nodes       []string // types that are no longer a Node
	}{
		{"last column denied", denyColumns(map[string][]string{"parts": {"code"}}), needsPartsKey, stays, required, partsCode, partsTypes, true, []string{"Parts"}},
		{"last column not allowed", schemafilter.Config{AllowColumns: map[string][]string{"*": {}, "parts": {"org_id", "id", "label", "extra", "serial", "emb"}}}, needsPartsKey, stays, required, partsCode, partsTypes, true, []string{"Parts"}},
		{
			// The foreign key of kids is named after its first visible column, so the other one is called org with this filter.
			"first column denied", denyColumns(map[string][]string{"parts": {"org_id"}}),
			append(slices.DeleteFunc(slices.Clone(needsPartsKey), func(s string) bool {
				return s == "Kids.org" || s == "KidsWhere.org" || s == "CreateKidInput.orgConnect"
			}), "Kids.orgRef", "KidsWhere.orgRef", "CreateKidInput.orgRefConnect", "Parts.org", "OrgsWhere.parts", "CreateOrgInput.partsCreate"),
			slices.DeleteFunc(slices.Clone(stays), func(s string) bool {
				return s == "Parts.org" || s == "CreateOrgInput.partsCreate" || s == "Kids.orgRef"
			}),
			merged(required, map[string]string{"Kids.org": "Orgs", "KidsWhere.org": "OrgsWhereToOneRelationFilter", "CreateKidInput.orgConnect": "ConnectOrgInput"}),
			[]string{"Parts.orgId", "PartsScalarWhere.orgId"}, partsTypes + " CreateOrgPartsNestedInput PartsWhereToManyRelationFilter", true, []string{"Parts"},
		},
		{
			"referring column denied", denyColumns(map[string][]string{"kids": {"code"}}),
			// Without the index on both columns, kids can't be ordered by org_id.
			[]string{"Kids.org", "KidsWhere.org", "CreateKidInput.orgConnect", "CreateOrgKidsNestedInput.orgConnect", "KidsOrderByClauseInput.orgId"},
			append(slices.Clone(stays), "Query.parts", "Parts.id", "Loans.org", "PartMarks.part", "Tags.parts", "Mutation.deletePart"), nil,
			[]string{"Kids.code", "KidsAvgFields.code", "KidsCountDistinctFields.code", "KidsMaxFields.code", "KidsMinFields.code", "KidsSumFields.code",
				"KidsOrderByClauseInput.code", "KidsScalarWhere.code", "KidsWhere.code", "CreateKidInput.code", "CreateOrgKidsNestedInput.code", "UpdateKidSetInput.code"},
			"", false, nil,
		},
		{
			"junction column denied", denyColumns(map[string][]string{"part_marks": {"code"}}),
			[]string{"Query.partMarks", "PartMarks.id", "PartMarks.part", "Tags.partMarks", "Parts.partMarks", "Mutation.updatePartMark", "Mutation.deletePartMark",
				"Mutation.createPartMark", "Query.partMark", "Query.partMark_by_orgId_code_tagId", "PartsWhere.partMarks", "TagsWhere.partMarks",
				"CreatePartInput.partMarksCreate", "CreateTagInput.partMarksCreate"},
			append(slices.DeleteFunc(slices.Clone(stays), func(s string) bool {
				return s == "Tags.partMarks" || s == "CreateTagInput.partMarksCreate"
			}), "Query.parts", "Kids.org", "Tags.parts"), nil, []string{"PartMarks.code"}, partMarksTypes, false, []string{"PartMarks"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := buildFilteredSchema(t, db, tc.filters)
			got := s.signatures()
			assert.Empty(t, without(full, tc.gone), "not in the schema without filters")
			assert.Equal(t, tc.gone, without(got, tc.gone), "should be gone")
			assert.Empty(t, without(got, tc.stays), "should stay")
			// Every field has the type that it has without filters. Only the fields of part_tags can be new.
			changed := map[string]string{}
			for field, typ := range got {
				if full[field] != typ && !(tc.partTags && partTagsField(field)) {
					changed[field] = typ
				}
			}
			if tc.changed == nil {
				tc.changed = map[string]string{}
			}
			assert.Equal(t, tc.changed, changed)
			// Every other field that is lost belongs to a type that is expected to go.
			types := s.TypeMap()
			goneTypes := slices.DeleteFunc(slices.Sorted(maps.Keys(unfiltered.TypeMap())), func(name string) bool { return types[name] != nil })
			assert.ElementsMatch(t, strings.Fields(tc.goneTypes), goneTypes)
			lost := slices.DeleteFunc(without(got, slices.Sorted(maps.Keys(full))), func(field string) bool {
				typ, _, _ := strings.Cut(field, ".")
				return types[typ] == nil || slices.Contains(tc.gone, field) || slices.Contains(tc.hidden, field)
			})
			assert.Empty(t, lost)
			assert.ElementsMatch(t, tc.nodes, slices.DeleteFunc(unfiltered.nodes(), func(name string) bool { return slices.Contains(s.nodes(), name) }))
			name := "orgRef"
			if !slices.Contains(tc.stays, "Kids.orgRef") {
				name = "org"
			}
			s.want(t, "{kids{nodes{databaseId orgRef:"+name+"{name}}}}", `{"kids":{"nodes":[{"databaseId":1,"orgRef":{"name":"a"}},{"databaseId":2,"orgRef":{"name":"a"}},{"databaseId":3,"orgRef":{"name":"b"}}]}}`)
			s.want(t, "{part_by_serial(serial:2){label}}", `{"part_by_serial":{"label":12}}`)
			s.want(t, "{labels{nodes{serialRef{label}}}}", `{"labels":{"nodes":[{"serialRef":{"label":12}}]}}`)
			if slices.Contains(tc.stays, "Tags.partMarks") {
				s.want(t, "{tags{nodes{databaseId partMarks{nodes{note}}}}}", `{"tags":{"nodes":[{"databaseId":1,"partMarks":{"nodes":[{"note":"n"}]}},{"databaseId":2,"partMarks":{"nodes":[{"note":"o"}]}}]}}`)
			}
			if slices.Contains(tc.stays, "Tags.parts") {
				s.want(t, "{tags{nodes{databaseId parts{nodes{label}}}}}", `{"tags":{"nodes":[{"databaseId":1,"parts":{"nodes":[{"label":11}]}},{"databaseId":2,"parts":{"nodes":[{"label":12}]}}]}}`)
			}
		})
	}
}

// TestFilteredKeysNames checks that a field doesn't get another meaning when a key isn't used.
func TestFilteredKeysNames(t *testing.T) {
	db := newFilteredKeyDB(t)
	s := buildFilteredSchema(t, db, denyColumns(map[string][]string{"parts": {"code"}, "pages": {"tenant"}}))
	got := s.signatures()
	assert.NotContains(t, got, "Parts.id", "the column id isn't the node ID")
	assert.NotContains(t, got, "Pages.id")
	s.want(t, "{page_by_serial(serial:2){databaseId body}}", `{"page_by_serial":{"databaseId":5,"body":"q"}}`)

	// The vector searches of these tables would have the same name, so the second one gets a number. It keeps that.
	execStatements(t, db.DB, "CREATE TABLE books (a INT, b INT, items_by_emb VECTOR(2), PRIMARY KEY(a,b))", "CREATE TABLE books_by_items (id INT PRIMARY KEY, emb VECTOR(2))",
		"INSERT INTO books VALUES (1,1,'[1,0]')", "INSERT INTO books_by_items VALUES (8,'[1,0]')")
	const search = "searchBooksByItemsByEmbVector"
	assert.Empty(t, without(buildFilteredSchema(t, db, schemafilter.Config{}).signatures(), []string{"Query." + search, "Query." + search + "2"}))
	s = buildFilteredSchema(t, db, denyColumns(map[string][]string{"books": {"b"}}))
	assert.NotContains(t, s.signatures(), "Query."+search)
	s.want(t, "{"+search+"2(vector:[1,0],first:1){edges{node{databaseId}}}}", `{"`+search+`2":{"edges":[{"node":{"databaseId":8}}]}}`)

	// A lookup by key that goes keeps its name from a vector search, whichever table comes first.
	execStatements(t, db.DB, "CREATE TABLE cats (id INT PRIMARY KEY, emb VECTOR(2))", "CREATE TABLE search_cats_by_emb_vectors (a INT, b INT, PRIMARY KEY(a,b))",
		"CREATE TABLE search_wolves_by_emb_vectors (a INT, b INT, PRIMARY KEY(a,b))", "CREATE TABLE wolves (id INT PRIMARY KEY, emb VECTOR(2))", "INSERT INTO wolves VALUES (9,'[1,0]')")
	full := buildFilteredSchema(t, db, schemafilter.Config{}).signatures()
	assert.Equal(t, "SearchCatsByEmbVectors", full["Query.searchCatsByEmbVector"])
	assert.Equal(t, "SearchWolvesByEmbVectors", full["Query.searchWolvesByEmbVector"])
	assert.Contains(t, full, "Query.searchWolvesByEmbVector2")
	s = buildFilteredSchema(t, db, denyColumns(map[string][]string{"search_cats_by_emb_vectors": {"b"}, "search_wolves_by_emb_vectors": {"b"}}))
	got = s.signatures()
	assert.NotContains(t, got, "Query.searchCatsByEmbVector")
	assert.NotContains(t, got, "Query.searchWolvesByEmbVector")
	s.want(t, "{searchWolvesByEmbVector2(vector:[1,0],first:1){edges{node{databaseId}}}}", `{"searchWolvesByEmbVector2":{"edges":[{"node":{"databaseId":9}}]}}`)

	// Without any key column left, parts is an ordinary table without a key.
	s = buildFilteredSchema(t, db, denyColumns(map[string][]string{"parts": {"code", "org_id"}}))
	s.want(t, "{part_by_serial(serial:2){id label}}", `{"part_by_serial":{"id":72,"label":12}}`)
}

// TestFilteredKeysUnaffected checks that filters on other columns only hide those columns.
func TestFilteredKeysUnaffected(t *testing.T) {
	db := newFilteredKeyDB(t)
	full := buildFilteredSchema(t, db, schemafilter.Config{}).signatures()
	maps.DeleteFunc(full, func(field, _ string) bool { return strings.HasSuffix(field, ".extra") })
	got := buildFilteredSchema(t, db, denyColumns(map[string][]string{"parts": {"extra"}})).signatures()
	assert.Equal(t, full, got)
}

func TestFilteredKeysOnlyTable(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE parts (org_id INT, code INT, label INT, PRIMARY KEY(org_id,code))")
	s := buildFilteredSchema(t, db, denyColumns(map[string][]string{"parts": {"code"}}))
	assert.Equal(t, []string{"_schema"}, slices.Collect(maps.Keys(s.QueryType().Fields())))
	assert.Nil(t, s.MutationType())
	_, err := schemasnapshot.Print(s.Schema)
	require.NoError(t, err)
}

// TestFilteredKeysConnects checks that a connect needs something to select a row by.
func TestFilteredKeysConnects(t *testing.T) {
	requireIntegrationEnv(t)
	db := tidbcloud.NewTestDB(t)
	execStatements(t, db.DB, "CREATE TABLE zones (region INT, zone INT, label INT, PRIMARY KEY(region,zone))",
		"CREATE TABLE shops (id INT PRIMARY KEY, region INT, FOREIGN KEY(region) REFERENCES zones(region))", "INSERT INTO zones VALUES (1,1,11)", "INSERT INTO shops VALUES (1,1)")
	assert.Contains(t, buildFilteredSchema(t, db, schemafilter.Config{}).signatures(), "CreateShopInput.regionRefConnect")
	s := buildFilteredSchema(t, db, denyColumns(map[string][]string{"zones": {"zone"}}))
	assert.NotContains(t, s.signatures(), "CreateShopInput.regionRefConnect")
	assert.NotContains(t, s.TypeMap(), "ConnectZoneInput")
	s.want(t, "{shops{nodes{regionRef{label}}}}", `{"shops":{"nodes":[{"regionRef":{"label":11}}]}}`)
	s.mutate(t, "mutation{createShop(input:{databaseId:2,region:1}){__typename}}", "CreateShopSuccess")
}

func TestFilteredKeysAcrossDatabases(t *testing.T) {
	requireIntegrationEnv(t)
	store, other := tidbcloud.NewTestDB(t), tidbcloud.NewTestDB(t)
	execStatements(t, store.DB, "CREATE TABLE parts (org_id INT, code INT, label INT, serial INT, PRIMARY KEY(org_id,code), UNIQUE KEY(serial))",
		"INSERT INTO parts VALUES (1,1,11,1),(1,2,12,2)")
	execStatements(t, other.DB, "CREATE TABLE kids (id INT PRIMARY KEY, org_id INT, code INT, CONSTRAINT kids_1 FOREIGN KEY(org_id,code) REFERENCES "+
		quoteDatabaseName(store.DatabaseName)+".parts(org_id,code))", "INSERT INTO kids VALUES (1,1,1),(2,1,2)")
	build := func(storeFilters, otherFilters schemafilter.Config) storedKeySchema {
		return buildStoredKeySchema(t, store, func(cfg *schemarefresh.BuildSchemaConfig) {
			cfg.Databases = []schemarefresh.DatabaseBuildEntry{
				{Name: store.DatabaseName, Namespace: "store", Filters: &storeFilters}, {Name: other.DatabaseName, Namespace: "other", Filters: &otherFilters},
			}
		})
	}
	const query, rows = "{other{kids{nodes{databaseId org{label}}}}}", `{"other":{"kids":{"nodes":[{"databaseId":1,"org":{"label":11}},{"databaseId":2,"org":{"label":12}}]}}}`
	s := build(schemafilter.Config{}, schemafilter.Config{})
	s.want(t, query, rows)
	all := s.signatures()

	// The relationship uses the whole foreign key, so it stays. The key of parts isn't used.
	s = build(denyColumns(map[string][]string{"parts": {"code"}}), schemafilter.Config{})
	s.want(t, query, rows)
	got := s.signatures()
	assert.Empty(t, without(all, []string{"Store_Query.parts", "ConnectStore_PartInput.id", "Other_Kid.org", "CreateOther_KidInput.orgConnect"}))
	assert.NotContains(t, got, "Store_Query.parts")
	assert.NotContains(t, got, "ConnectStore_PartInput.id")
	assert.Contains(t, got, "Store_Query.part_by_serial")

	s = build(schemafilter.Config{}, denyColumns(map[string][]string{"kids": {"code"}}))
	got = s.signatures()
	assert.NotContains(t, got, "Other_Kid.org")
	for field, typ := range got {
		assert.Equal(t, all[field], typ, field)
	}
	assert.NotContains(t, got, "CreateOther_KidInput.orgConnect")
	s.want(t, "{other{kids{nodes{databaseId orgId}}} store{parts{nodes{label}}}}",
		`{"other":{"kids":{"nodes":[{"databaseId":1,"orgId":1},{"databaseId":2,"orgId":1}]}},"store":{"parts":{"nodes":[{"label":11},{"label":12}]}}}`)
}

// TestFilteredNestedCreates checks that deny_mutation_columns also applies to the column that a nested create fills in from the parent.
func TestFilteredNestedCreates(t *testing.T) {
	requireIntegrationEnv(t)
	for _, tc := range []struct {
		name, table, denied, nested, mutation, success, count string
		offered                                               bool
	}{
		{"required", "notes", "author_id", "CreateOrgInput.authorNotesCreate", `createOrg(input:{databaseId:7,authorNotesCreate:[{databaseId:5,name:"x"}]})`, "CreateOrgSuccess", "notes WHERE author_id=7", false},
		{"nullable", "notes", "editor_id", "CreateOrgInput.editorNotesCreate", `createOrg(input:{databaseId:7,editorNotesCreate:[{databaseId:5,authorId:1}]})`, "CreateOrgSuccess", "notes WHERE editor_id=7", false},
		{"other column", "notes", "name", "CreateOrgInput.authorNotesCreate", `createOrg(input:{databaseId:7,authorNotesCreate:[{databaseId:5}]})`, "CreateOrgSuccess", "notes WHERE author_id=7", true},
		{"edge list", "org_tags", "tag_id", "CreateTagInput.orgTagsCreate", `createTag(input:{databaseId:7,orgTagsCreate:[{orgId:1,note:"n"}]})`, "CreateTagSuccess", "org_tags WHERE tag_id=7", false},
		{"edge list, other column", "org_tags", "note", "CreateTagInput.orgTagsCreate", `createTag(input:{databaseId:7,orgTagsCreate:[{orgId:1}]})`, "CreateTagSuccess", "org_tags WHERE tag_id=7", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := tidbcloud.NewTestDB(t)
			execStatements(t, db.DB, filteredKeyTables[0], filteredKeyTables[1], "INSERT INTO orgs VALUES (1,'a')",
				"CREATE TABLE notes (id INT PRIMARY KEY, author_id INT NOT NULL, editor_id INT, name VARCHAR(9), FOREIGN KEY(author_id) REFERENCES orgs(id), FOREIGN KEY(editor_id) REFERENCES orgs(id))",
				"CREATE TABLE org_tags (org_id INT NOT NULL, tag_id INT NOT NULL, note VARCHAR(9), PRIMARY KEY(org_id,tag_id), FOREIGN KEY(org_id) REFERENCES orgs(id), FOREIGN KEY(tag_id) REFERENCES tags(id))")
			s := buildFilteredSchema(t, db, schemafilter.Config{DenyMutationColumns: map[string][]string{tc.table: {tc.denied}}})
			rows := 0
			if tc.offered {
				assert.Contains(t, s.signatures(), tc.nested)
				s.mutate(t, "mutation{"+tc.mutation+"{__typename}}", tc.success)
				rows = 1
			} else {
				assert.NotContains(t, s.signatures(), tc.nested)
				_, field, _ := strings.Cut(tc.nested, ".")
				result := executeMutation(t, s.Schema, s.executor.StandardExecutor, "mutation{"+tc.mutation+"{__typename}}", nil)
				require.Len(t, result.Errors, 1)
				assert.Contains(t, result.Errors[0].Message, `In field "`+field+`": Unknown field.`)
			}
			count := func(from string) (n int) {
				require.NoError(t, db.DB.QueryRow("SELECT COUNT(*) FROM "+from).Scan(&n))
				return n
			}
			parent := "orgs WHERE id=7"
			if strings.HasPrefix(tc.nested, "CreateTag") {
				parent = "tags WHERE id=7"
			}
			assert.Equal(t, rows, count(tc.count))
			assert.Equal(t, rows, count(parent))
			if !tc.offered {
				// The same request works without the filter.
				buildFilteredSchema(t, db, schemafilter.Config{}).mutate(t, "mutation{"+tc.mutation+"{__typename}}", tc.success)
				assert.Equal(t, 1, count(tc.count))
			}
		})
	}
}
