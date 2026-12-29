package gqlvalidate

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// petSchema has objects that share an interface and a union, with fields whose types differ between them.
func petSchema(t testing.TB) *graphql.Schema {
	t.Helper()
	filter := graphql.NewInputObject(graphql.InputObjectConfig{Name: "Filter", Fields: graphql.InputObjectConfigFieldMap{
		"p": {Type: graphql.Int}, "q": {Type: graphql.Int}, "list": {Type: graphql.NewList(graphql.Int)},
	}})
	size := graphql.NewEnum(graphql.EnumConfig{Name: "Size", Values: graphql.EnumValueConfigMap{"BIG": {}, "SMALL": {}}})
	args := graphql.FieldConfigArgument{"x": {Type: graphql.Int}, "in": {Type: filter}}
	var cat, dog *graphql.Object
	var pet *graphql.Union
	resolve := func(graphql.ResolveTypeParams) *graphql.Object { return cat }
	named := graphql.NewInterface(graphql.InterfaceConfig{Name: "Named", ResolveType: resolve, Fields: graphql.FieldsThunk(func() graphql.Fields {
		return graphql.Fields{"name": {Type: graphql.String, Args: args}, "friend": {Type: pet}}
	})})
	object := func(name string, self func() *graphql.Object, sizeType graphql.Output) *graphql.Object {
		return graphql.NewObject(graphql.ObjectConfig{Name: name, Interfaces: []*graphql.Interface{named}, Fields: graphql.FieldsThunk(func() graphql.Fields {
			return graphql.Fields{
				"name": {Type: graphql.String, Args: args}, "title": {Type: graphql.String}, "size": {Type: sizeType},
				"friend": {Type: pet}, "one": {Type: self()}, "many": {Type: graphql.NewList(self())},
			}
		})})
	}
	cat = object("Cat", func() *graphql.Object { return cat }, size)
	dog = object("Dog", func() *graphql.Object { return dog }, graphql.NewNonNull(graphql.Int))
	pet = graphql.NewUnion(graphql.UnionConfig{Name: "Pet", Types: []*graphql.Object{cat, dog}, ResolveType: resolve})

	root := func(name string) *graphql.Object {
		return graphql.NewObject(graphql.ObjectConfig{Name: name, Fields: graphql.Fields{
			"pet": {Type: pet, Args: args}, "named": {Type: named}, "cat": {Type: cat, Args: args},
		}})
	}
	schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: root("Query"), Mutation: root("Mutation")})
	require.NoError(t, err)
	return &schema
}

func parse(t testing.TB, query string) *ast.Document {
	t.Helper()
	doc, err := parser.Parse(parser.ParseParams{Source: query, Options: parser.ParseOptions{NoSource: true}})
	require.NoError(t, err, query)
	return doc
}

// specAllows is the specification's algorithm as written, comparing every pair of copies.
func specAllows(schema *graphql.Schema, doc *ast.Document) bool {
	c := conflictChecker{schema: schema, fragments: map[string]*ast.FragmentDefinition{}, calls: map[*ast.Field]string{}}
	for _, definition := range doc.Definitions {
		if fragment, ok := definition.(*ast.FragmentDefinition); ok {
			c.fragments[fragment.Name.Value] = fragment
		}
	}

	var sameShape func(a, b fieldCopy) bool
	sameShape = func(a, b fieldCopy) bool {
		if resultShape(a.result) != resultShape(b.result) {
			return false
		}
		return everyPair(c.children([]fieldCopy{a, b}), sameShape)
	}
	var canMerge func(selection []mergedField) bool
	canMerge = func(selection []mergedField) bool {
		// The specification checks every selection set in the document, so include each copy's own.
		for _, merged := range selection {
			for _, copied := range merged.copies {
				if !canMerge(c.children([]fieldCopy{copied})) {
					return false
				}
			}
		}
		return everyPair(selection, func(a, b fieldCopy) bool {
			if !sameShape(a, b) {
				return false
			}
			_, aIsObject := a.parent.(*graphql.Object)
			_, bIsObject := b.parent.(*graphql.Object)
			if a.parent != b.parent && aIsObject && bIsObject {
				return true
			}
			return c.call(a.field) == c.call(b.field) && canMerge(c.children([]fieldCopy{a, b}))
		})
	}

	for _, definition := range doc.Definitions {
		if operation, ok := definition.(*ast.OperationDefinition); ok {
			root := schema.QueryType()
			if operation.Operation == ast.OperationTypeMutation {
				root = schema.MutationType()
			}
			if !canMerge(c.merge([]scope{{root, operation.SelectionSet}})) {
				return false
			}
		}
	}
	return true
}

func everyPair(selection []mergedField, ok func(a, b fieldCopy) bool) bool {
	for _, merged := range selection {
		for i, a := range merged.copies {
			for _, b := range merged.copies[i+1:] {
				if !ok(a, b) {
					return false
				}
			}
		}
	}
	return true
}

// queryGenerator writes random valid queries with many repeated names.
type queryGenerator struct {
	*rand.Rand
	fragments map[string]string // name to type
}

func (g *queryGenerator) pick(options ...string) string { return options[g.Intn(len(options))] }

// narrow picks a type condition that can apply inside a type.
func (g *queryGenerator) narrow(typeName string) string {
	if typeName == "Cat" || typeName == "Dog" {
		return g.pick(typeName, typeName, "Named")
	}
	return g.pick("Cat", "Dog", "Named")
}

func (g *queryGenerator) field(name string) string {
	if g.Intn(4) == 0 {
		return g.pick("v", "w") + ":" + name
	}
	return name
}

func (g *queryGenerator) args() string {
	return g.pick("", "", "", "", "(x:1)", "(x:2)", "(x:$n)", "(x:1,in:{p:1,q:2})", "(in:{q:2,p:1},x:1)", "(in:{list:[1,2]})", "(in:{list:[2,1]})")
}

func (g *queryGenerator) directive() string {
	return g.pick("", "", "", "", "", " @skip(if:true)", " @include(if:$b)")
}

// selection writes a selection set. Fragments only use later fragments, so there are no cycles.
func (g *queryGenerator) selection(typeName string, depth, level int) string {
	var parts []string
	for range 1 + g.Intn(3) {
		kind := g.Intn(10)
		switch {
		case kind < 2 && level < 4:
			condition := g.narrow(typeName)
			name := fmt.Sprintf("%s%d", condition, level+g.Intn(4-level))
			g.fragments[name] = condition
			parts = append(parts, "..."+name)
		case kind < 4 && depth > 0:
			condition := g.narrow(typeName)
			parts = append(parts, "...on "+condition+g.directive()+g.selection(condition, depth-1, level))
		case typeName == "Pet":
			parts = append(parts, g.field("__typename"))
		case kind < 6 && depth > 0:
			if typeName == "Named" || g.Intn(3) == 0 {
				parts = append(parts, g.field("friend")+g.directive()+g.selection("Pet", depth-1, level))
			} else {
				parts = append(parts, g.field(g.pick("one", "many"))+g.selection(typeName, depth-1, level))
			}
		case typeName == "Named" || kind < 8:
			parts = append(parts, g.field("name")+g.args()+g.directive())
		default:
			parts = append(parts, g.field(g.pick("title", "size")))
		}
	}
	return "{" + strings.Join(parts, " ") + "}"
}

func (g *queryGenerator) query() string {
	g.fragments = map[string]string{}
	var b strings.Builder
	b.WriteString(g.pick("query", "query", "mutation") + "($n:Int,$b:Boolean=true){used:cat(x:$n)@include(if:$b){title}")
	for range 1 + g.Intn(4) {
		switch g.Intn(4) {
		case 0:
			b.WriteString(" pet" + g.pick("", "", "(x:1)") + g.selection("Pet", 3, 0))
		case 1:
			b.WriteString(" named" + g.selection("Named", 3, 0))
		default:
			b.WriteString(" cat" + g.pick("", "", "", "(in:{p:1})") + g.selection("Cat", 3, 0))
		}
	}
	if strings.HasPrefix(b.String(), "query") && g.Intn(4) == 0 {
		b.WriteString(g.pick(
			" __schema{queryType{name}} __schema{queryType{name kind}}",
			` __type(name:"Cat"){name} __type(name:"Cat"){kind}`,
			` __type(name:"Cat"){name} __type(name:"Dog"){name}`,
			" __schema{types{a:name}} __schema{types{a:kind}}",
		))
	}
	b.WriteString("}")

	written := map[string]bool{}
	for len(written) < len(g.fragments) {
		var names []string
		for name := range g.fragments {
			if !written[name] {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		for _, name := range names {
			written[name] = true
			level := int(name[len(name)-1]-'0') + 1
			fmt.Fprintf(&b, " fragment %s on %s%s", name, g.fragments[name], g.selection(g.fragments[name], 2, level))
		}
	}
	return b.String()
}

func TestConflictsMatchSpecification(t *testing.T) {
	schema := petSchema(t)
	for seed := range int64(4) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()
			g := queryGenerator{Rand: rand.New(rand.NewSource(seed))}
			valid, conflicting := 0, 0
			for valid+conflicting < 3000 {
				query := g.query()
				doc := parse(t, query)
				require.Empty(t, applyRules(schema, doc), query)
				want := specAllows(schema, doc)
				if want {
					valid++
				} else {
					conflicting++
				}
				require.Equal(t, want, len(checkConflicts(schema, doc)) == 0, query)
			}
			assert.Greater(t, min(valid, conflicting), 400, "both outcomes need testing")
		})
	}
}

func libraryAllows(schema *graphql.Schema, doc *ast.Document) bool {
	return graphql.ValidateDocument(schema, doc, []graphql.ValidationRuleFn{graphql.OverlappingFieldsCanBeMergedRule}).IsValid
}

// inlineFragments replaces each spread with an inline fragment.
func inlineFragments(doc *ast.Document) {
	fragments := map[string]*ast.FragmentDefinition{}
	for _, definition := range doc.Definitions {
		if fragment, ok := definition.(*ast.FragmentDefinition); ok {
			fragments[fragment.Name.Value] = fragment
		}
	}
	var visit func(set *ast.SelectionSet) *ast.SelectionSet
	visit = func(set *ast.SelectionSet) *ast.SelectionSet {
		if set == nil {
			return nil
		}
		result := ast.NewSelectionSet(&ast.SelectionSet{Loc: set.Loc})
		for _, selection := range set.Selections {
			switch selection := selection.(type) {
			case *ast.Field:
				field := *selection
				field.SelectionSet = visit(selection.SelectionSet)
				result.Selections = append(result.Selections, &field)
			case *ast.InlineFragment:
				inline := *selection
				inline.SelectionSet = visit(selection.SelectionSet)
				result.Selections = append(result.Selections, &inline)
			case *ast.FragmentSpread:
				fragment := fragments[selection.Name.Value]
				result.Selections = append(result.Selections, ast.NewInlineFragment(&ast.InlineFragment{
					Loc: selection.Loc, TypeCondition: fragment.TypeCondition, SelectionSet: visit(fragment.SelectionSet),
				}))
			}
		}
		return result
	}
	var operations []ast.Node
	for _, definition := range doc.Definitions {
		if operation, ok := definition.(*ast.OperationDefinition); ok {
			operation.SelectionSet = visit(operation.SelectionSet)
			operations = append(operations, operation)
		}
	}
	doc.Definitions = operations
}

// Our rule follows the specification, so it differs from graphql-go's in how it treats nested fragments, the order of
// fields in an input object, and __typename. These queries leave out the last, which TestConflicts covers. Rewriting
// them so that the other two can't matter must make the rules agree.
func TestConflictsDifferFromLibraryOnlyAsExpected(t *testing.T) {
	schema := petSchema(t)
	g := queryGenerator{Rand: rand.New(rand.NewSource(100))}
	missed, wronglyRejected := 0, 0
	for range 10000 {
		query := strings.NewReplacer("v:__typename", "__typename", "w:__typename", "__typename").Replace(g.query())
		ours := len(checkConflicts(schema, parse(t, query))) == 0
		library := libraryAllows(schema, parse(t, query))
		if ours == library {
			continue
		}
		if library {
			missed++
		} else {
			wronglyRejected++
		}
		rewritten := parse(t, strings.ReplaceAll(query, "(in:{q:2,p:1},x:1)", "(x:1,in:{p:1,q:2})"))
		inlineFragments(rewritten)
		require.Equal(t, ours, libraryAllows(schema, rewritten), query)
	}
	assert.Positive(t, missed)
	assert.Positive(t, wronglyRejected)
}

func TestConflicts(t *testing.T) {
	tests := []struct {
		name, query string
		// want is the start of the message, or empty for none. library is whether graphql-go allows the query.
		want    string
		library bool
	}{
		{"same field twice", "{cat{title} cat{title size}}", "", true},
		{"different fields", "{cat{a:title a:size}}", `Fields "cat.a" conflict because title and size are different fields.`, false},
		{"different arguments", "{cat{name(x:1) name(x:2)}}", `Fields "cat.name" conflict because they have differing arguments.`, false},
		{"argument on one copy", "{cat{name name(x:2)}}", `Fields "cat.name" conflict because they have differing arguments.`, false},
		{"three copies, last differs", "{cat{name name name(x:2)}}", `Fields "cat.name" conflict because they have differing arguments.`, false},
		{"argument order", "{cat{name(x:1,in:{p:1}) name(in:{p:1},x:1)}}", "", true},
		{"input field order", "{cat{name(in:{p:1,q:2}) name(in:{q:2,p:1})}}", "", false},
		{"list order", "{cat{name(in:{list:[1,2]}) name(in:{list:[2,1]})}}", `Fields "cat.name" conflict because they have differing arguments.`, false},
		{"different objects", "{pet{...on Cat{name(x:1)} ...on Dog{name(x:2)}}}", "", true},
		{"different objects, different types", "{pet{...on Cat{size} ...on Dog{size}}}", `Fields "pet.size" conflict because they return conflicting types Size and Int!.`, false},
		{"different objects, one a list", "{pet{...on Cat{a:one{title}} ...on Dog{a:many{title}}}}", `Fields "pet.a" conflict because they return conflicting types Cat and [Dog].`, false},
		{"different objects, types below", "{pet{...on Cat{one{size}} ...on Dog{one{size}}}}", `Fields "pet.one.size" conflict because they return conflicting types Size and Int!.`, false},
		{"interface and object", "{pet{...on Named{name(x:1)} ...on Cat{name(x:2)}}}", `Fields "pet.name" conflict because they have differing arguments.`, false},
		{"copies that agree through an interface only", "{pet{...on Cat{name(x:1)} ...on Dog{name(x:2)} ...on Named{name(x:1)}}}", `Fields "pet.name" conflict because they have differing arguments.`, false},
		{"skipped copy", "{cat{name(x:1) name(x:2)@skip(if:true)}}", `Fields "cat.name" conflict because they have differing arguments.`, false},
		{"fragment used by a fragment", "{cat{a:title ...A}} fragment A on Cat{...B} fragment B on Cat{a:size}", `Fields "cat.a" conflict because title and size are different fields.`, true},
		{"type of a type name", "{pet{...on Cat{a:__typename} ...on Dog{a:title}}}", `Fields "pet.a" conflict because they return conflicting types String! and String.`, true},
		{"mutation", "mutation{cat{title} cat(x:1){title}}", `Fields "cat" conflict because they have differing arguments.`, false},
		{"schema", "{__schema{types{a:name}} __schema{types{a:kind}}}", `Fields "__schema.types.a" conflict because name and kind are different fields.`, false},
		{"type", `{__type(name:"Cat"){name} __type(name:"Dog"){name}}`, `Fields "__type" conflict because they have differing arguments.`, false},
		{"type name", "{cat{title:__typename title}}", `Fields "cat.title" conflict because __typename and title are different fields.`, false},
	}
	schema := petSchema(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Empty(t, applyRules(schema, parse(t, tt.query)))
			errs := checkConflicts(schema, parse(t, tt.query))
			if tt.want == "" {
				assert.Empty(t, errs)
			} else if assert.Len(t, errs, 1) {
				assert.Equal(t, tt.want+" Use different aliases on the fields to fetch both if this was intentional.", errs[0].Message)
				assert.Len(t, errs[0].Locations, 2)
			}
			assert.Equal(t, tt.library, libraryAllows(schema, parse(t, tt.query)))
		})
	}
}

// The specification test uses the same comparison of arguments as the rule, so check it separately.
func TestCallEquality(t *testing.T) {
	tests := []struct {
		a, b string
		same bool
	}{
		{"f", "f", true},
		{"f", "g", false},
		{"f(a:1,b:2)", "f(b:2,a:1)", true},
		{"f(a:1)", "f(a:1,b:2)", false},
		{"f(a:1)", "f(b:1)", false},
		{"f(a:1)", `f(a:"1")`, false},
		{"f(a:1)", "f(a:1.0)", false},
		{"f(a:X)", `f(a:"X")`, false},
		{"f(a:$x)", "f(a:$x)", true},
		{"f(a:$x)", "f(a:x)", false},
		{"f(a:$x)", `f(a:"$x")`, false},
		{"f(a:true)", `f(a:"true")`, false},
		{`f(a:"x")`, `f(a:"""x""")`, true},
		{`f(a:"x,b:1")`, `f(a:"x",b:1)`, false},
		{`f(a:"\"")`, `f(a:"\\\"")`, false},
		{"f(a:{x:1,y:{p:1,q:2}})", "f(a:{y:{q:2,p:1},x:1})", true},
		{"f(a:{x:1})", "f(a:{y:1})", false},
		{"f(a:[1,2])", "f(a:[2,1])", false},
		{"f(a:[1,2])", "f(a:[[1],2])", false},
		{"f(a:[])", "f(a:{})", false},
		{"f(a:[{x:1,y:2}])", "f(a:[{y:2,x:1}])", true},
	}
	for _, tt := range tests {
		t.Run(tt.a+" and "+tt.b, func(t *testing.T) {
			selections := parse(t, "{"+tt.a+" "+tt.b+"}").Definitions[0].(*ast.OperationDefinition).SelectionSet.Selections
			c := conflictChecker{calls: map[*ast.Field]string{}}
			assert.Equal(t, tt.same, c.call(selections[0].(*ast.Field)) == c.call(selections[1].(*ast.Field)))
		})
	}
}
