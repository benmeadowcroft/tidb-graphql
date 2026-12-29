package resolver

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/gqlrequest"
	"tidb-graphql/internal/gqlvalidate"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/nodeid"
	"tidb-graphql/internal/schemafilter"
	"tidb-graphql/internal/schemanaming"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// analyze reads a request as the server does. The query must be valid.
func analyze(t testing.TB, schema *graphql.Schema, query string, variables map[string]any) *gqlrequest.Analysis {
	t.Helper()
	request := gqlrequest.AnalyzeEnvelope(gqlrequest.Envelope{Query: query, Variables: variables}, gqlrequest.DefaultLimits())
	require.Nil(t, request.Rejected, query)
	require.NoError(t, request.ParseError, query)
	require.Empty(t, gqlvalidate.Validate(schema, request.Document), query)
	return request
}

func emptySchemas(t *testing.T) map[string]*fieldRunner {
	t.Helper()
	all := map[string]*fieldRunner{"flat": newFieldRunner(t, false), "namespaced": newFieldRunner(t, true)}
	junction := introspection.Table{Name: "links", Columns: []introspection.Column{{Name: "id", DataType: "int"}}}
	junction.Key.Database = "main_db"
	for name, cfg := range map[string]ResolverConfig{
		"no tables":            {Naming: naming.DefaultConfig()},
		"no tables, namespace": {Naming: naming.DefaultConfig(), NamespacedRoot: true},
		"empty namespace":      {Naming: naming.DefaultConfig(), NamespacedRoot: true, NamespaceMap: map[string]string{"main_db": "shop"}},
	} {
		dbSchema := &introspection.Schema{}
		if name == "empty namespace" { // which has a table without a key, so there is nothing to query
			dbSchema.Tables = []introspection.Table{junction}
			schemanaming.Apply(dbSchema, naming.New(naming.DefaultConfig(), nil))
		}
		r := NewResolverWithConfig(&onesDB{}, dbSchema, 0, cfg)
		schema, err := r.BuildGraphQLSchema()
		require.NoError(t, err)
		all[name] = &fieldRunner{&onesDB{}, schema, r.Costs(&schema)}
	}
	return all
}

func TestEveryFieldHasACost(t *testing.T) {
	for name, f := range emptySchemas(t) {
		t.Run(name, func(t *testing.T) {
			for typeName, named := range f.schema.TypeMap() {
				if strings.HasPrefix(typeName, "__") {
					continue
				}
				var fields graphql.FieldDefinitionMap
				switch named := named.(type) {
				case *graphql.Object:
					fields = named.Fields()
				case *graphql.Interface:
					fields = named.Fields()
				}
				for fieldName, field := range fields {
					how, ok := f.costs.Field(typeName, fieldName)
					if !assert.True(t, ok, "%s.%s", typeName, fieldName) {
						continue
					}
					returned := graphql.GetNamed(field.Type).(graphql.Type)
					isConnection := strings.HasSuffix(returned.Name(), "Connection")
					assert.Equal(t, isConnection, how.Kind == gqlcost.List, "%s.%s", typeName, fieldName)
					if how.Kind == gqlcost.List {
						assert.NotNil(t, how.PageSize)
						assert.Equal(t, 100, how.MaxPageSize)
					}
					if how.Kind == gqlcost.Value {
						assert.True(t, graphql.IsLeafType(returned), "%s.%s", typeName, fieldName)
					}
					_, isList := graphql.GetNullable(field.Type).(*graphql.List)
					isPage := how.Kind == gqlcost.Nodes || how.Kind == gqlcost.Edges
					assert.Equal(t, isList && !graphql.IsLeafType(returned), isPage, "%s.%s", typeName, fieldName)
				}
			}
		})
	}
}

// countFields counts the fields in a response, and the rows, which the tests mark with row:__typename.
func countFields(value any) (fields, rows int) {
	add := func(value any) {
		f, r := countFields(value)
		fields, rows = fields+f, rows+r
	}
	switch value := value.(type) {
	case map[string]any:
		for name, child := range value {
			fields++
			if name == "row" {
				rows++
			}
			add(child)
		}
	case []any:
		for _, child := range value {
			add(child)
		}
	}
	return fields, rows
}

// respond runs a query against a database where every list is full, and counts what comes back.
func (f *fieldRunner) respond(t *testing.T, query string, variables map[string]any) (fields, rows int) {
	t.Helper()
	f.db.rows = 101
	ctx := context.Background()
	request := analyze(t, &f.schema, query, variables)
	var mc *MutationContext
	if request.OperationType == ast.OperationTypeMutation {
		mc = NewMutationContext(f.db)
		ctx = WithMutationContext(ctx, mc)
	}
	result := graphql.Execute(graphql.ExecuteParams{Schema: f.schema, AST: request.Document, Args: variables, Context: ctx})
	require.Empty(t, result.Errors, query)
	body, err := json.Marshal(result.Data)
	require.NoError(t, err)
	var data any
	require.NoError(t, json.Unmarshal(body, &data))
	f.db.take()
	return countFields(data)
}

func TestCosts(t *testing.T) {
	node := func(table string) string { return `"` + nodeid.Encode(table, 1) + `"` }
	flat, namespaced := newFieldRunner(t, false), newFieldRunner(t, true)
	tests := []struct {
		name, query             string
		depth, rows, complexity int
		inResponse              int // the fields in the response, if there are fewer than the complexity
	}{
		{"list", "{companies(first:3){nodes{row:__typename size}}}", 2, 3, 2 + 3*2, 0},
		{"list, default page", "{companies{nodes{row:__typename}}}", 1, 100, 2 + 100, 0},
		{"edges", "{companies(first:3){edges{cursor node{row:__typename size}}}}", 2, 3, 2 + 3*(2+2), 0},
		{"nodes and edges", "{companies(first:3){nodes{row:__typename} edges{node{row:__typename}}}}", 1, 6, 3 + 3*1 + 3*2, 0},
		{"aliases of nodes", "{companies(first:3){a:nodes{row:__typename} b:nodes{row:__typename}}}", 1, 6, 3 + 6, 0},
		{"aliases of node", "{companies(first:3){edges{a:node{row:__typename} b:node{row:__typename}}}}", 1, 6, 2 + 3*4, 0},
		{"only cursors", "{companies(first:3){edges{cursor}}}", 1, 3, 2 + 3, 0},
		{"about a list", "{companies(first:3){totalCount pageInfo{hasNextPage endCursor} aggregate{count max{size code}}}}", 1, 3, 1 + 1 + 3 + 5, 0},
		{"empty page", "{companies(first:0){nodes{size users{nodes{age}}}}}", 4 - 1, 0, 2, 0},
		{"two levels", "{companies(first:3){nodes{row:__typename users(first:2){nodes{row:__typename age}}}}}", 3, 3 + 6, 2 + 3*(1+2+2*2), 0},
		{"three levels", "{companies(first:3){nodes{row:__typename users(first:2){nodes{row:__typename memberships(last:2){nodes{row:__typename role}}}}}}}", 4, 3 + 6 + 12, 2 + 3*(1+2+2*(1+2+2*2)), 0},
		{"to-one", "{users(first:3){nodes{row:__typename company{row:__typename size}}}}", 3, 6, 2 + 3*(2+2), 0},
		{"many to many", "{companies(first:2){nodes{row:__typename tags(first:2){edges{cursor node{row:__typename}}}}}}", 2, 2 + 4, 2 + 2*(1+2+2*3), 0},
		{"primary key", "{company(id:" + node("Companies") + "){row:__typename size}}", 2, 1, 3, 0},
		{"unique key", "{company_by_code(code:1){row:__typename size}}", 2, 1, 3, 0},
		{"node", "{node(id:" + node("Companies") + "){row:__typename id ...on Companies{size id} ...on Users{age company{title}}}}", 3, 2, 1 + 2 + 2 + 3, 4},
		{"vector search", "{searchCompaniesByEmbeddingVector(vector:[1,1,1],first:3){edges{cursor distance rank node{row:__typename size}}}}", 2, 3, 2 + 3*(4+2), 0},
		{"vector search, default page", "{searchCompaniesByEmbeddingVector(vector:[1,1,1]){nodes{row:__typename}}}", 1, 10, 2 + 10, 0},
		{"root fields add up", "{a:companies(first:3){nodes{row:__typename}} b:companies(first:2){nodes{row:__typename size}}}", 2, 5, 2 + 3 + 2 + 4, 0},
		{"copies count once", "{companies(first:3){nodes{row:__typename size}} companies(first:3){nodes{size} nodes{title}}}", 2, 3, 2 + 3*3, 0},
		{"fragments", "{...A ...A ...{companies(first:3){nodes{...B ...B}}}} fragment A on Query{companies(first:3){nodes{row:__typename ...B}}} fragment B on Companies{size title}", 2, 3, 2 + 3*3, 0},
		{"interface fragment", "{companies(first:3){nodes{id ...on Node{id}}}}", 2, 3, 2 + 3, 0},
		{"skipped", "{companies(first:3) @skip(if:true){nodes{size}} __typename}", 2, 3, 2 + 3 + 1, 1},
		{"typename", "{__typename a:__typename}", 0, 0, 2, 0},
		{"namespace", "{shop{companies(first:3){nodes{row:__typename size}}}}", 2, 3, 3 + 3*2, 0},
		{"create", `mutation{createNote(input:{note:"n"}){__typename ...on CreateNoteSuccess{note{row:__typename author}} ...on MutationError{message} ...on InputValidationError{field}}}`, 2, 1, 2 + 3 + 1 + 1, 5},
		{"update", "mutation{updateNote(id:" + node("Notes") + `,set:{note:"n"}){...on UpdateNoteSuccess{note{row:__typename author}}}}`, 2, 1, 4, 0},
		{"delete", "mutation{deleteNote(id:" + node("Notes") + "){...on DeleteNoteSuccess{id databaseId}}}", 1, 0, 3, 0},
		{"create, without the row", `mutation{createNote(input:{note:"n"}){__typename}}`, 0, 0, 2, 0},
		{"two mutations", `mutation{a:createNote(input:{note:"n"}){...on CreateNoteSuccess{note{row:__typename}}} b:createNote(input:{note:"n"}){...on CreateNoteSuccess{note{row:__typename}}}}`, 1, 2, 6, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := flat
			if tt.name == "namespace" {
				f = namespaced
			}
			request := analyze(t, &f.schema, tt.query, nil)
			assert.Equal(t, gqlcost.Cost{Depth: tt.depth, Rows: gqlcost.Count(tt.rows), Complexity: gqlcost.Count(tt.complexity)}, f.costs.Cost(request))

			fields, rows := f.respond(t, tt.query, nil)
			if tt.inResponse == 0 {
				tt.inResponse = tt.complexity
			}
			assert.Equal(t, tt.inResponse, fields)
			assert.LessOrEqual(t, rows, tt.rows)
			if strings.Contains(tt.query, "row:") && tt.inResponse == tt.complexity {
				assert.Equal(t, tt.rows, rows)
			}

			// Each limit accepts the cost, and rejects one more.
			assert.Nil(t, f.costs.Check(request, gqlcost.Limits{}))
			assert.Nil(t, f.costs.Check(request, gqlcost.Limits{MaxDepth: tt.depth, MaxRows: tt.rows, MaxComplexity: tt.complexity}))
			for what, tight := range map[string]struct {
				cost  int
				limit gqlcost.Limits
			}{
				"depth":      {tt.depth, gqlcost.Limits{MaxDepth: tt.depth - 1}},
				"rows":       {tt.rows, gqlcost.Limits{MaxRows: tt.rows - 1}},
				"complexity": {tt.complexity, gqlcost.Limits{MaxComplexity: tt.complexity - 1}},
			} {
				if tt := tight; tt.cost > 1 {
					err := f.costs.Check(request, tt.limit)
					require.NotNil(t, err, what)
					assert.Equal(t, "QUERY_LIMIT_EXCEEDED", err.Code)
					assert.Equal(t, 422, err.Status)
					assert.Contains(t, err.Message, what)
					assert.Contains(t, err.Message, fmt.Sprintf(" %d", tt.cost))
					assert.Contains(t, err.Message, fmt.Sprintf("limit of %d", tt.cost-1))
				}
			}
		})
	}
}

func TestCostOfEmptySchema(t *testing.T) {
	for name, f := range emptySchemas(t) {
		if name == "flat" || name == "namespaced" {
			continue
		}
		query := "{_schema}"
		if f.schema.QueryType().Fields()["shop"] != nil {
			query = "{shop{_schema}}"
		}
		assert.Equal(t, 1, f.costs.Cost(analyze(t, &f.schema, query, nil)).Depth, name)
	}
}

// A total that is too large to hold is over any limit.
func TestCostTooLargeToHold(t *testing.T) {
	f := newFieldRunner(t, false)
	query := strings.Repeat("company{users(first:100){nodes{", 20) + "age" + strings.Repeat("}}}", 20)
	request := analyze(t, &f.schema, "{users{nodes{"+query+"}}}", nil)
	cost := f.costs.Cost(request)
	assert.Equal(t, gqlcost.Count(math.MaxUint64), cost.Rows)
	assert.Equal(t, gqlcost.Count(math.MaxUint64), cost.Complexity)
	assert.NotNil(t, f.costs.Check(request, gqlcost.Limits{MaxRows: math.MaxInt}))
	assert.NotNil(t, f.costs.Check(request, gqlcost.Limits{MaxComplexity: math.MaxInt}))
	assert.Nil(t, f.costs.Check(request, gqlcost.Limits{}))
}

// The page size used for the cost is the one the resolver works out from the arguments it is given.
func TestPageSizeIsTheOneFetched(t *testing.T) {
	db := &onesDB{}
	r := NewResolverWithConfig(db, repeatedFieldsSchema(t), 7, ResolverConfig{Naming: naming.DefaultConfig(), Filters: schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}}})
	r.SetVectorSearchConfig(VectorSearchConfig{RequireIndex: true, MaxTopK: 50, DefaultFirst: 9})
	schema, err := r.BuildGraphQLSchema()
	require.NoError(t, err)
	costs := r.Costs(&schema)

	const vector = "searchCompaniesByEmbeddingVector(vector:[1,1,1],%s)"
	for _, tt := range []struct {
		name, declared, arguments string
		variables                 map[string]any
		forward, vector           int // -1 means the request fails
	}{
		{"left out", "", "after:null_", nil, 7, 9},
		{"a value", "", "first:3", nil, 3, 3},
		{"zero", "", "first:0", nil, 0, -1},
		{"over the maximum", "", "first:1000", nil, 100, 50},
		{"backward", "", "last:4", nil, 4, 0},
		{"backward, over the maximum", "", "last:1000", nil, 100, 0},
		{"both", "", "first:3,last:4", nil, -1, 0},
		{"a variable", "$n:NonNegativeInt", "first:$n", map[string]any{"n": 5.0}, 5, 5},
		{"a variable, over the maximum", "$n:NonNegativeInt", "first:$n", map[string]any{"n": 1e6}, 100, 50},
		{"a required variable", "$n:NonNegativeInt!", "first:$n", map[string]any{"n": 5.0}, 5, 5},
		{"a missing variable", "$n:NonNegativeInt", "first:$n", nil, 7, 9},
		{"a null variable", "$n:NonNegativeInt", "first:$n", map[string]any{"n": nil}, 7, 9},
		{"a missing variable with a default", "$n:NonNegativeInt=6", "first:$n", nil, 6, 6},
		{"a null variable with a default", "$n:NonNegativeInt=6", "first:$n", map[string]any{"n": nil}, 6, 6},
		{"a variable and its default", "$n:NonNegativeInt=6", "first:$n", map[string]any{"n": 5.0}, 5, 5},
		{"a missing required variable", "$n:NonNegativeInt!", "first:$n", nil, -1, -1},
		{"a negative variable", "$n:NonNegativeInt", "first:$n", map[string]any{"n": -1.0}, -1, -1},
		{"a variable of the wrong type", "$n:NonNegativeInt", "first:$n", map[string]any{"n": "many"}, -1, -1},
		{"both, one missing", "$n:NonNegativeInt", "first:$n,last:4", nil, 4, 0},
	} {
		tt.arguments = strings.Replace(tt.arguments, "after:null_", "where:{}", 1)
		for field, want := range map[string]int{"companies(" + tt.arguments + ")": tt.forward, fmt.Sprintf(vector, tt.arguments): tt.vector} {
			if want == 0 && strings.HasPrefix(field, "search") {
				continue // vector searches have no last
			}
			t.Run(tt.name+", "+field[:6], func(t *testing.T) {
				declared := ""
				if tt.declared != "" {
					declared = "(" + tt.declared + ")"
				}
				request := analyze(t, &schema, "query"+declared+"{"+field+"{nodes{size}}}", tt.variables)
				estimated := int(costs.Cost(request).Rows)

				db.rows = 101
				ctx := context.Background()
				result := graphql.Execute(graphql.ExecuteParams{Schema: schema, AST: request.Document, Args: tt.variables, Context: ctx})
				statements := db.take()
				if want == -1 {
					assert.NotEmpty(t, result.Errors)
					assert.Empty(t, statements)
					assert.Contains(t, []int{0, 7, 9, 50, 100}, estimated)
					return
				}
				require.Empty(t, result.Errors)
				assert.Equal(t, want, estimated)
				body, err := json.Marshal(result.Data)
				require.NoError(t, err)
				assert.Equal(t, want, strings.Count(string(body), `"size":`), "rows returned")
				if want > 0 {
					require.Len(t, statements, 1)
				}
			})
		}
	}
}

// A schema that is in use keeps its costs and page sizes when its resolver changes.
func TestCostsDoNotChange(t *testing.T) {
	db := &onesDB{rows: 101}
	r := NewResolverWithConfig(db, repeatedFieldsSchema(t), 0, ResolverConfig{Naming: naming.DefaultConfig(), Filters: schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}}})
	r.SetVectorSearchConfig(VectorSearchConfig{RequireIndex: true, MaxTopK: 50, DefaultFirst: 9})
	schema, err := r.BuildGraphQLSchema()
	require.NoError(t, err)
	f := &fieldRunner{db, schema, r.Costs(&schema)}

	r.SetVectorSearchConfig(VectorSearchConfig{RequireIndex: true, MaxTopK: 50, DefaultFirst: 20})
	r.countAs(gqlcost.Row, "Companies", "size")

	const query = "{searchCompaniesByEmbeddingVector(vector:[1,1,1]){nodes{row:__typename size}}}"
	want := gqlcost.Cost{Depth: 2, Rows: 9, Complexity: 2 + 9*2}
	assert.Equal(t, want, f.costs.Cost(analyze(t, &f.schema, query, nil)))
	_, rows := f.respond(t, query, nil)
	assert.Equal(t, 9, rows)
}

// queryWriter writes random queries that are valid.
type queryWriter struct {
	random    *rand.Rand
	fragments []string
}

func (w *queryWriter) selections(parent graphql.Type, depth int) string {
	fields := parent.(*graphql.Object).Fields()
	var names []string
	for name, field := range fields {
		if name == "embedding" {
			continue // onesDB can't fill it
		}
		if graphql.IsLeafType(graphql.GetNamed(field.Type).(graphql.Type)) || depth > 0 {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	isTable := fields["id"] != nil
	written := "row:__typename "
	if !isTable {
		written = "__typename "
	}
	for range 1 + w.random.Intn(3) {
		if len(names) == 0 {
			break
		}
		name := names[w.random.Intn(len(names))]
		field := fields[name]
		one := w.field(name, field, depth)
		switch w.random.Intn(6) {
		case 0:
			one = "...on " + parent.Name() + "{" + one + "}"
		case 1:
			fragment := fmt.Sprintf("F%d", len(w.fragments))
			w.fragments = append(w.fragments, "fragment "+fragment+" on "+parent.Name()+"{"+one+"}")
			one = "..." + fragment + " ..." + fragment
		case 2:
			if !strings.Contains(one, ":") || strings.Contains(one, "{") {
				one += " " + one
			}
		}
		written += one + " "
	}
	return written
}

func (w *queryWriter) field(name string, field *graphql.FieldDefinition, depth int) string {
	returned := graphql.GetNamed(field.Type).(graphql.Type)
	// The name depends on the arguments, so that fields with the same name never conflict.
	arguments, alias := "", ""
	for _, argument := range field.Args {
		switch argument.PrivateName {
		case "first":
			size := 1 + w.random.Intn(3)
			arguments += fmt.Sprintf("first:%d ", size)
			alias = fmt.Sprintf("%s_%d:", name, size)
		case "vector":
			arguments += "vector:[1,1,1] "
		}
		if _, required := argument.Type.(*graphql.NonNull); required && argument.PrivateName != "vector" {
			if argument.PrivateName == "id" {
				return "x:__typename"
			}
			arguments += argument.PrivateName + ":1 "
		}
	}
	if arguments != "" {
		arguments = "(" + arguments + ")"
	}
	if w.random.Intn(4) == 0 {
		alias = "z" + strings.TrimSuffix(alias, ":")
		if alias == "z" {
			alias += name
		}
		alias += ":"
	}
	if graphql.IsLeafType(returned) {
		return alias + name + arguments
	}
	return alias + name + arguments + "{" + w.selections(returned, depth-1) + "}"
}

// For random queries where every list is full, the cost is exactly what comes back.
func TestCostIsWhatComesBack(t *testing.T) {
	random := rand.New(rand.NewSource(8))
	for name, f := range map[string]*fieldRunner{"flat": newFieldRunner(t, false), "namespaced": newFieldRunner(t, true)} {
		t.Run(name, func(t *testing.T) {
			nested := 0
			for range 1500 {
				w := queryWriter{random: random}
				query := "{" + w.selections(f.schema.QueryType(), 6) + "}" + strings.Join(w.fragments, " ")
				cost := f.costs.Cost(analyze(t, &f.schema, query, nil))
				fields, rows := f.respond(t, query, nil)
				require.EqualValues(t, fields, cost.Complexity, query)
				if !strings.Contains(query, "row:") {
					continue
				}
				require.GreaterOrEqual(t, int(cost.Rows), rows, query)
				if rows > 3 {
					nested++
				}
			}
			assert.Greater(t, nested, 200)
		})
	}
}

// largeSchema has many tables, each with 12 columns, an enum and links to two others.
func largeSchema(t testing.TB, tables int) *fieldRunner {
	t.Helper()
	dbSchema := &introspection.Schema{}
	for i := range tables {
		name := fmt.Sprintf("table%03ds", i)
		table := introspection.Table{Name: name, Columns: []introspection.Column{{Name: "id", DataType: "int", IsPrimaryKey: true, IsAutoIncrement: true}}}
		for c := range 10 {
			dataType := []string{"int", "varchar", "decimal", "datetime", "json"}[c%5]
			table.Columns = append(table.Columns, introspection.Column{Name: fmt.Sprintf("col%d", c), DataType: dataType, IsNullable: c%2 == 0})
		}
		table.Columns = append(table.Columns, introspection.Column{Name: "status", DataType: "enum", ColumnType: "enum('a','b','c')", EnumValues: []string{"a", "b", "c"}})
		table.Indexes = []introspection.Index{{Name: "PRIMARY", Unique: true, Columns: []string{"id"}}}
		for link, other := range []int{(i + 1) % tables, (i * 7) % tables} {
			column := fmt.Sprintf("link%d_id", link)
			table.Columns = append(table.Columns, introspection.Column{Name: column, DataType: "int"})
			table.Indexes = append(table.Indexes, introspection.Index{Name: column, Columns: []string{column}})
			table.ForeignKeys = append(table.ForeignKeys, introspection.ForeignKey{ColumnName: column, ReferencedTable: fmt.Sprintf("table%03ds", other), ReferencedColumn: "id", ConstraintName: name + column})
		}
		dbSchema.Tables = append(dbSchema.Tables, table)
	}
	namer := naming.New(naming.DefaultConfig(), nil)
	require.NoError(t, introspection.RebuildRelationshipsWithNamer(context.Background(), dbSchema, namer))
	schemanaming.Apply(dbSchema, namer)
	r := NewResolverWithConfig(&onesDB{}, dbSchema, 0, ResolverConfig{Naming: naming.DefaultConfig(), Filters: schemafilter.Config{AllowTables: []string{"*"}, AllowColumns: map[string][]string{"*": {"*"}}}})
	schema, err := r.BuildGraphQLSchema()
	require.NoError(t, err)
	return &fieldRunner{&onesDB{}, schema, r.Costs(&schema)}
}
