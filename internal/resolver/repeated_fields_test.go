package resolver

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/gqlvalidate"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/junction"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/nodeid"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemanaming"
	"tidb-graphql/internal/tablekey"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/printer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// onesDB answers every query with one row of ones, so a column that isn't fetched is null in the response. It records
// each statement, with the time it reads at.
type onesDB struct {
	mu         sync.Mutex
	statements []string
	failWrites bool
	failReads  bool
	rows       int // how many rows each query returns, or 1 if zero
	finished   string
}

func (db *onesDB) record(ctx context.Context, statement string, args []any) {
	db.mu.Lock()
	defer db.mu.Unlock()
	at := snapshotIdentityFromContext(ctx)
	if at == "" {
		at = "current"
	}
	db.statements = append(db.statements, fmt.Sprintf("%s %v at %s", statement, args, at))
}

// take returns the statements so far in a fixed order, because graphql-go runs fields in a random one.
func (db *onesDB) take() []string {
	db.mu.Lock()
	defer db.mu.Unlock()
	statements := db.statements
	db.statements = nil
	sort.Strings(statements)
	return statements
}

func (db *onesDB) QueryContext(ctx context.Context, statement string, args ...any) (dbexec.Rows, error) {
	db.record(ctx, statement, args)
	if db.failReads {
		return nil, fmt.Errorf("read failed")
	}
	return &onesRow{rows: max(db.rows, 1), batch: strings.Contains(statement, "-1 AS __pos"), totals: strings.Contains(statement, "GROUP BY")}, nil
}

func (db *onesDB) ExecContext(ctx context.Context, statement string, args ...any) (sql.Result, error) {
	db.record(ctx, statement, args)
	if db.failWrites {
		return nil, fmt.Errorf("write failed")
	}
	return fakeResult{}, nil
}

func (db *onesDB) BeginTx(context.Context) (dbexec.TxExecutor, error) { return db, nil }
func (db *onesDB) Commit() error                                      { db.finished += "commit"; return nil }
func (db *onesDB) Rollback() error                                    { db.finished += "rollback"; return nil }

type fakeResult struct{}

func (fakeResult) LastInsertId() (int64, error) { return 1, nil }
func (fakeResult) RowsAffected() (int64, error) { return 1, nil }

type onesRow struct {
	fakeRows
	batch  bool // the last column is the position of a parent
	totals bool // or the first is
	rows   int
}

func (r *onesRow) Next() bool { r.idx++; return r.idx <= r.rows }

func (r *onesRow) Scan(dest ...any) error {
	for i, d := range dest {
		value := int64(1)
		if r.batch && (r.totals && i == 0 || !r.totals && i == len(dest)-1) {
			value = 0
		}
		if err := assignScanValue(d, value); err != nil {
			return err
		}
	}
	return nil
}

// repeatedFieldsSchema has every kind of relationship, a unique key, a vector column, and a table with a column named
// after its own type.
func repeatedFieldsSchema(t *testing.T) *introspection.Schema {
	t.Helper()
	id := introspection.Column{Name: "id", DataType: "int", ColumnType: "int", IsPrimaryKey: true, IsAutoIncrement: true}
	column := func(name, dataType string) introspection.Column {
		return introspection.Column{Name: name, DataType: dataType, ColumnType: dataType, IsNullable: true}
	}
	key := func(name string) introspection.Column {
		return introspection.Column{Name: name, DataType: "int", ColumnType: "int", IsPrimaryKey: true}
	}
	primary := func(columns ...string) introspection.Index {
		return introspection.Index{Name: "PRIMARY", Unique: true, Columns: columns}
	}
	index := func(name string) introspection.Index { return introspection.Index{Name: name, Columns: []string{name}} }
	foreignKey := func(column, table string) introspection.ForeignKey {
		return introspection.ForeignKey{ColumnName: column, ReferencedTable: table, ReferencedColumn: "id", ConstraintName: column}
	}
	embedding := introspection.Column{Name: "embedding", DataType: "vector", ColumnType: "vector(3)", VectorDimension: 3}

	schema := &introspection.Schema{Tables: []introspection.Table{
		{
			Name:    "companies",
			Columns: []introspection.Column{id, column("size", "int"), column("code", "int"), embedding, column("title", "varchar")},
			Indexes: []introspection.Index{primary("id"), {Name: "code", Unique: true, Columns: []string{"code"}}, {Name: "v", Type: "HNSW", Columns: []string{"embedding"}}},
		},
		{
			Name:        "users",
			Columns:     []introspection.Column{id, column("company_id", "int"), column("age", "int"), column("height", "int")},
			Indexes:     []introspection.Index{primary("id"), index("company_id")},
			ForeignKeys: []introspection.ForeignKey{foreignKey("company_id", "companies")},
		},
		{Name: "tags", Columns: []introspection.Column{id, column("label", "varchar"), column("weight", "int")}, Indexes: []introspection.Index{primary("id")}},
		{
			Name: "company_tags", Columns: []introspection.Column{key("company_id"), key("tag_id")},
			Indexes:     []introspection.Index{primary("company_id", "tag_id"), index("tag_id")},
			ForeignKeys: []introspection.ForeignKey{foreignKey("company_id", "companies"), foreignKey("tag_id", "tags")},
		},
		{
			Name: "memberships", Columns: []introspection.Column{key("user_id"), key("tag_id"), column("role", "varchar"), column("since", "int")},
			Indexes:     []introspection.Index{primary("user_id", "tag_id"), index("tag_id")},
			ForeignKeys: []introspection.ForeignKey{foreignKey("user_id", "users"), foreignKey("tag_id", "tags")},
		},
		{Name: "notes", Columns: []introspection.Column{id, column("note", "varchar"), column("author", "varchar"), column("created_at", "datetime")}, Indexes: []introspection.Index{primary("id")}},
	}}
	for i := range schema.Tables {
		schema.Tables[i].Key = tablekey.TableKey{Database: "main_db", Table: schema.Tables[i].Name}
	}
	namer := naming.New(naming.DefaultConfig(), nil)
	schema.Junctions = junction.ClassifyJunctions(schema).ToIntrospectionMap()
	require.NoError(t, introspection.RebuildRelationshipsWithJunctions(context.Background(), schema, namer, schema.Junctions))
	schemanaming.Apply(schema, namer)
	return schema
}

// fieldRunner runs requests as the server does, against onesDB.
type fieldRunner struct {
	db     *onesDB
	schema graphql.Schema
	costs  *gqlcost.Schema
}

func newFieldRunner(t *testing.T, namespaced bool) *fieldRunner {
	t.Helper()
	db := &onesDB{}
	r := NewResolverWithConfig(db, repeatedFieldsSchema(t), 0, ResolverConfig{
		Filters:        schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}},
		NamespaceMap:   map[string]string{"main_db": "shop"},
		NamespacedRoot: namespaced,
		Naming:         naming.DefaultConfig(),
	})
	r.SetVectorSearchConfig(VectorSearchConfig{RequireIndex: true, MaxTopK: 100, DefaultFirst: 10})
	schema, err := r.BuildGraphQLSchema()
	require.NoError(t, err)
	return &fieldRunner{db, schema, r.Costs(&schema)}
}

// run returns the response as JSON, and the statements that ran.
func (f *fieldRunner) run(t *testing.T, query string, variables map[string]any) (string, []string) {
	t.Helper()
	envelope := gqlrequest.Envelope{Query: query, Variables: variables}
	if variables != nil {
		raw, err := json.Marshal(variables)
		require.NoError(t, err)
		envelope.VariablesRaw = raw
	}
	request := gqlrequest.AnalyzeEnvelope(envelope, gqlrequest.DefaultLimits())
	require.Nil(t, request.Rejected, query)
	require.NoError(t, request.ParseError, query)
	require.Empty(t, gqlvalidate.Validate(&f.schema, request.Document), query)
	before := printer.Print(request.Document)

	ctx := NewBatchingContext(gqlrequest.WithAnalysis(context.Background(), request))
	var mc *MutationContext
	if request.OperationType == ast.OperationTypeMutation {
		tx, err := f.db.BeginTx(ctx)
		require.NoError(t, err)
		mc = NewMutationContext(tx)
		ctx = WithMutationContext(ctx, mc)
	}
	result := graphql.Execute(graphql.ExecuteParams{Schema: f.schema, AST: request.Document, Args: variables, Context: ctx})
	if mc != nil {
		require.NoError(t, finishMutation(mc))
	}
	assert.Equal(t, before, printer.Print(request.Document), "the parsed query changed")
	body, err := json.Marshal(result)
	require.NoError(t, err)
	return string(body), f.db.take()
}

// repeatedField is a field whose selections a and b can be split between copies. The rest of the query goes around it.
type repeatedField struct {
	name, typeName, field, a, b string
	around                      string
}

// split writes the field with both selections in one copy, then in each way of splitting them between copies.
func (f repeatedField) split() (once string, repeated map[string]string) {
	a, b := f.field+"{"+f.a+"}", f.field+"{"+f.b+"}"
	write := func(selections, fragments string) string { return fmt.Sprintf(f.around, selections) + " " + fragments }
	fragment := func(name, selections string) string {
		return "fragment " + name + " on " + f.typeName + "{" + selections + "} "
	}
	return write(f.field+"{"+f.a+" "+f.b+"}", ""), map[string]string{
		"two copies":       write(a+" "+b, ""),
		"other order":      write(b+" "+a, ""),
		"inline fragments": write("...on "+f.typeName+"{"+a+"} ...on "+f.typeName+"{"+b+"}", ""),
		"named fragments":  write("...A ...B", fragment("A", a)+fragment("B", b)),
		"nested fragments": write("...A", fragment("A", a+" ...B")+fragment("B", "...C")+fragment("C", b)),
		"with an overlap":  write("...A ...B ...A", fragment("A", a+" "+b)+fragment("B", b)),
	}
}

func repeatedFields() []repeatedField {
	company := func(name, field, a, b string) repeatedField {
		return repeatedField{name, "Companies", field, a, b, "{companies{nodes{databaseId %s}}}"}
	}
	root := func(name, field, a, b string) repeatedField { return repeatedField{name, "Query", field, a, b, "{%s}"} }
	nodeID := nodeid.Encode("Companies", 1)
	return []repeatedField{
		root("collection", "companies(first:2)", "nodes{size}", "nodes{title}"),
		root("collection, nodes and edges", "companies", "nodes{size}", "edges{node{title}}"),
		root("collection, count and page", "companies", "nodes{size} totalCount", "pageInfo{hasNextPage} nodes{title}"),
		root("primary key", `company(id:"`+nodeID+`")`, "size", "title"),
		root("unique key", "company_by_code(code:1)", "size", "title"),
		root("node", `node(id:"`+nodeID+`")`, "...on Companies{size}", "...on Companies{title}"),
		root("vector search", "searchCompaniesByEmbeddingVector(vector:[1,1,1])", "nodes{size}", "edges{distance node{title}}"),
		root("vector search, relationships", "searchCompaniesByEmbeddingVector(vector:[1,1,1])", "nodes{users{nodes{age}}}", "nodes{users{nodes{height}}}"),
		company("one to many", "users", "nodes{age}", "nodes{height}"),
		company("one to many, not batched", `users(last:2)`, "nodes{age}", "nodes{height}"),
		company("many to many", "tags", "nodes{label}", "nodes{weight}"),
		company("many to many, not batched", "tags(last:2)", "nodes{label}", "nodes{weight}"),
		{"many to one", "Users", "company", "size", "title", "{users{nodes{databaseId %s}}}"},
		{"many to one, not batched", "Users", "company", "size", "title", "{user_by_databaseId(databaseId:1){databaseId %s}}"},
		{"edge list", "Users", "memberships", "nodes{role}", "nodes{since}", "{users{nodes{databaseId %s}}}"},
		{"edge list, not batched", "Users", "memberships(last:2)", "nodes{role}", "nodes{since}", "{users{nodes{databaseId %s}}}"},
		root("aggregate", "companies", "aggregate{count max{size}}", "aggregate{max{code} avg{size}}"),
		{"aggregate itself", "CompaniesConnection", "aggregate", "count max{size}", "max{code} sum{size}", "{companies{%s}}"},
		{"aggregate operation", "CompaniesAggregateFields", "max", "size", "code", "{companies{aggregate{%s}}}"},
		{"deep", "Users", "company", "users{nodes{age}}", "users{nodes{height company{title}}}", "{users{nodes{databaseId %s}}}"},
	}
}

func TestRepeatedFieldsAreTheSameAsOne(t *testing.T) {
	f := newFieldRunner(t, false)
	for _, tt := range repeatedFields() {
		t.Run(tt.name, func(t *testing.T) {
			once, repeated := tt.split()
			want, statements := f.run(t, once, nil)
			assert.NotContains(t, want, "null")
			assert.NotContains(t, want, "errors")
			// Copies in the other order are the same as one copy that selects things in that order.
			swapped := tt
			swapped.a, swapped.b = tt.b, tt.a
			onceSwapped, _ := swapped.split()
			_, statementsSwapped := f.run(t, onceSwapped, nil)
			for name, query := range repeated {
				t.Run(name, func(t *testing.T) {
					got, ran := f.run(t, query, nil)
					assert.Equal(t, want, got, query)
					if name == "other order" {
						assert.Equal(t, statementsSwapped, ran, query)
						return
					}
					assert.Equal(t, statements, ran, query)
				})
			}
		})
	}
}

func TestAggregateColumnsThroughFragments(t *testing.T) {
	f := newFieldRunner(t, false)
	fields := map[string]string{"countDistinct": "CompaniesCountDistinctFields", "avg": "CompaniesAvgFields", "sum": "CompaniesSumFields", "min": "CompaniesMinFields", "max": "CompaniesMaxFields"}
	for operation, typeName := range fields {
		t.Run(operation, func(t *testing.T) {
			want, statements := f.run(t, "{companies{aggregate{"+operation+"{size code}}}}", nil)
			assert.NotContains(t, want, "null")
			for name, query := range map[string]string{
				"named":  "{companies{aggregate{" + operation + "{size ...F}}}} fragment F on " + typeName + "{code}",
				"nested": "{companies{aggregate{" + operation + "{...F}}}} fragment F on " + typeName + "{size ...G} fragment G on " + typeName + "{code}",
				"inline": "{companies{aggregate{" + operation + "{size ...on " + typeName + "{code} ...on " + typeName + "{size}}}}}",
			} {
				got, ran := f.run(t, query, nil)
				assert.Equal(t, want, got, name)
				assert.Equal(t, statements, ran, name)
			}
		})
	}
	t.Run("two aliases", func(t *testing.T) {
		got, ran := f.run(t, "{companies{aggregate{a:max{...F} b:max{...F code}}}} fragment F on CompaniesMaxFields{size}", nil)
		assert.JSONEq(t, `{"data":{"companies":{"aggregate":{"a":{"size":1},"b":{"size":1,"code":1}}}}}`, got)
		assert.Len(t, ran, 2)
	})
}

func TestRepeatedMutationsWriteOnce(t *testing.T) {
	id := `id:"` + nodeid.Encode("Notes", 1) + `"`
	for _, tt := range []struct {
		name, field, a, b, want string
		statements              int
	}{
		{
			"create", `createNote(input:{note:"n"})`, "...on CreateNoteSuccess{note{note}}", "...on CreateNoteSuccess{note{author databaseId}}",
			`{"note":{"note":"1","author":"1","databaseId":1}}`, 2,
		},
		{
			"update", `updateNote(` + id + `,set:{note:"n"})`, "...on UpdateNoteSuccess{note{note}}", "...on UpdateNoteSuccess{note{author databaseId}}",
			`{"note":{"note":"1","author":"1","databaseId":1}}`, 2,
		},
		{
			"delete", `deleteNote(` + id + `)`, "...on DeleteNoteSuccess{id}", "...on DeleteNoteSuccess{databaseId}",
			`{"id":"` + nodeid.Encode("Notes", 1) + `","databaseId":1}`, 1,
		},
	} {
		field := repeatedField{tt.name, "Mutation", "m:" + tt.field, tt.a, tt.b, "mutation{%s}"}
		once, queries := field.split()
		queries["one copy"] = once
		for name, query := range queries {
			t.Run(tt.name+", "+name, func(t *testing.T) {
				f := newFieldRunner(t, false)
				got, ran := f.run(t, query, nil)
				assert.JSONEq(t, `{"data":{"m":`+tt.want+`}}`, stringsForText(got))
				assert.Len(t, ran, tt.statements)
				assert.Equal(t, "commit", f.db.finished)
				if tt.name != "delete" {
					// The row is read with every column, including one that no copy asks for.
					readBack := "SELECT `id`, `note`, `author`, `created_at` FROM "
					assert.True(t, slices.ContainsFunc(ran, func(s string) bool { return strings.HasPrefix(s, readBack) }), "%q", ran)

					f = newFieldRunner(t, false)
					f.db.failReads = true
					_, ran = f.run(t, query, nil)
					assert.Len(t, ran, tt.statements)
					assert.Equal(t, "rollback", f.db.finished)
				}

				f = newFieldRunner(t, false)
				f.db.failWrites = true
				_, ran = f.run(t, query, nil)
				assert.Len(t, ran, 1)
				assert.Equal(t, "rollback", f.db.finished)
			})
		}
	}
}

// stringsForText quotes the text columns, which onesDB returns as numbers.
func stringsForText(body string) string {
	for _, column := range []string{"note", "author"} {
		body = strings.ReplaceAll(body, `"`+column+`":1`, `"`+column+`":"1"`)
	}
	return body
}

func TestRepeatedFieldsMustAgreeOnTime(t *testing.T) {
	const (
		noon     = `@asOf(time:"2026-04-01T12:00:00Z")`
		noonCEST = `@asOf(time:"2026-04-01T14:00:00+02:00")`
		one      = `@asOf(time:"2026-04-01T13:00:00Z")`
	)
	variables := map[string]any{"noon": "2026-04-01T12:00:00Z", "one": "2026-04-01T13:00:00Z", "minute": -60, "no": false, "yes": true}
	const declared = "query($noon:DateTime,$one:DateTime,$minute:Int,$no:Boolean!,$yes:Boolean!)"
	// The query names every variable, so that all of them are used.
	const useAll = " v:__typename @include(if:$yes) @skip(if:$no) u1:companies(first:0) @skip(if:$yes) @asOf(time:$noon){totalCount} u2:companies(first:0) @skip(if:$yes) @asOf(time:$one){totalCount} u3:companies(first:0) @skip(if:$yes) @asOf(offsetSeconds:$minute){totalCount}"

	times := []struct {
		name, first, second string
		agree               bool
	}{
		{"the same", noon, noon, true},
		{"no time", "", "", true},
		{"two time zones", noon, noonCEST, true},
		{"a variable and a literal", "@asOf(time:$noon)", noon, true},
		{"the same offset", "@asOf(offsetSeconds:-60)", "@asOf(offsetSeconds:$minute)", true},
		{"the second is skipped", noon, one + " @skip(if:true)", true},
		{"the second isn't included", noon, one + " @include(if:$no)", true},
		{"the first is skipped", one + " @skip(if:$yes)", noon, true},
		{"different", noon, one, false},
		{"only the first", noon, "", false},
		{"only the second", "", noon, false},
		{"different variables", "@asOf(time:$noon)", "@asOf(time:$one)", false},
		{"different offsets", "@asOf(offsetSeconds:-60)", "@asOf(offsetSeconds:-61)", false},
		{"a time and an offset", noon, "@asOf(offsetSeconds:-60)", false},
		{"included by a variable", noon, one + " @include(if:$yes)", false},
	}

	// The aggregate has its own field, because it also answers totalCount if graphql-go happens to run it first.
	const everything = "companies{nodes{size users{nodes{age company{title}} totalCount} tags{nodes{label}}} totalCount} largest:companies{aggregate{max{size}}}" +
		` company(id:"%[1]s"){size} company_by_code(code:1){title} searchCompaniesByEmbeddingVector(vector:[1,1,1]){nodes{size users{nodes{age}}}}` +
		` users{nodes{memberships{nodes{role}}}}`
	nodeID := nodeid.Encode("Companies", 1)
	for _, tt := range []struct {
		name, typeName, field, a, b string
		namespaced                  bool
	}{
		{"collection", "Query", "companies", "nodes{size users{nodes{age}}}", "nodes{title users{nodes{height}}} totalCount aggregate{max{size}}", false},
		{"primary key", "Query", `company(id:"` + nodeID + `")`, "size users{nodes{age}}", "title", false},
		{"unique key", "Query", "company_by_code(code:1)", "size users{nodes{age}}", "title", false},
		{"node", "Query", `node(id:"` + nodeID + `")`, "...on Companies{size users{nodes{age}}}", "...on Companies{title}", false},
		{"vector search", "Query", "searchCompaniesByEmbeddingVector(vector:[1,1,1])", "nodes{size users{nodes{age}}}", "nodes{title}", false},
		{"namespace", "Query", "shop", fmt.Sprintf(everything, nodeID), "companies{nodes{title}}", true},
	} {
		f := newFieldRunner(t, tt.namespaced)
		extra := useAll
		if tt.namespaced {
			extra = strings.ReplaceAll(extra, "companies(first:0)", "shop")
			extra = strings.ReplaceAll(extra, "{totalCount}", "{companies{totalCount}}")
		}
		for _, when := range times {
			t.Run(tt.name+", "+when.name, func(t *testing.T) {
				first := tt.field + " " + when.first + "{" + tt.a + "}"
				second := tt.field + " " + when.second + "{" + tt.b + "}"
				for _, query := range []string{
					declared + "{" + first + " " + second + extra + "}",
					declared + "{...A ...B" + extra + "} fragment A on Query{" + first + "} fragment B on Query{" + second + "}",
				} {
					body, statements := f.run(t, query, variables)
					if !when.agree {
						assert.Contains(t, body, "use an alias for each time")
						assert.Empty(t, statements)
						continue
					}
					assert.NotContains(t, body, "errors")
					require.NotEmpty(t, statements)
					for _, statement := range statements {
						at := statement[strings.LastIndex(statement, " at ")+4:]
						switch when.name {
						case "no time":
							assert.Equal(t, "current", at)
						case "the same offset":
							parsed, err := time.Parse(time.RFC3339Nano, at)
							require.NoError(t, err)
							assert.WithinDuration(t, time.Now().Add(-time.Minute), parsed, 30*time.Second)
							assert.True(t, strings.HasSuffix(statements[0], at))
						default:
							assert.Equal(t, "2026-04-01T12:00:00Z", at)
						}
					}
				}

			})
		}

		atNoon, atOne := "a:"+tt.field+" "+noon+"{"+tt.a+"}", "b:"+tt.field+" "+one+"{"+tt.a+"}"
		_, noonStatements := f.run(t, "{"+atNoon+"}", nil)
		_, oneStatements := f.run(t, "{"+atOne+"}", nil)
		require.NotEmpty(t, noonStatements)

		t.Run(tt.name+", leaving out a whole fragment leaves out its time", func(t *testing.T) {
			other := "a:" + tt.field + " " + one + "{" + tt.b + "}"
			for _, query := range []string{
				"{" + atNoon + " ...@include(if:false){" + other + "}}",
				"{" + atNoon + " ...@skip(if:true){" + other + "}}",
				"{" + atNoon + " ...F @include(if:false)} fragment F on Query{" + other + "}",
				"{" + atNoon + " ...F @skip(if:true)} fragment F on Query{" + other + "}",
			} {
				body, statements := f.run(t, query, nil)
				assert.NotContains(t, body, "errors")
				assert.Equal(t, noonStatements, statements, query)
			}
		})
		t.Run(tt.name+", each alias has its own time", func(t *testing.T) {
			body, statements := f.run(t, "{"+atNoon+" "+atOne+"}", nil)
			assert.NotContains(t, body, "errors")
			want := append(slices.Clone(noonStatements), oneStatements...)
			sort.Strings(want)
			assert.Equal(t, want, statements)
		})
	}
}

// A namespace can't be null, so an error in one leaves no data at all, as GraphQL requires.
func TestNamespaceTimesThatDifferLeaveNoData(t *testing.T) {
	f := newFieldRunner(t, true)
	body, _ := f.run(t, `{other:shop{companies{nodes{size}}} shop @asOf(time:"2026-04-01T12:00:00Z"){companies{totalCount}} shop{companies{totalCount}}}`, nil)
	assert.Contains(t, body, `"data":null`)
	assert.Contains(t, body, "use an alias for each time")
}

// Without @asOf, nothing in a namespace reads from the past.
func TestNamespaceWithoutTimeReadsCurrentData(t *testing.T) {
	f := newFieldRunner(t, true)
	body, statements := f.run(t, "{shop{companies{nodes{size users{nodes{age}}}}}}", nil)
	assert.JSONEq(t, `{"data":{"shop":{"companies":{"nodes":[{"size":1,"users":{"nodes":[{"age":1}]}}]}}}}`, body)
	require.Len(t, statements, 2)
	for _, statement := range statements {
		assert.True(t, strings.HasSuffix(statement, " at current"), statement)
	}
}
