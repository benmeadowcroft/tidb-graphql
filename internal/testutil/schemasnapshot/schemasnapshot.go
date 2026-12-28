// Package schemasnapshot prints a GraphQL schema as sorted SDL and compares it with a checked-in file,
// so that a test can show any change to the generated API as a diff. It is for tests only.
package schemasnapshot

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/testutil"
)

const (
	kindList    = "LIST"
	kindNonNull = "NON_NULL"
)

type typeRef struct {
	Kind   string
	Name   string
	OfType *typeRef
}

type inputValue struct {
	Name         string
	Description  string
	Type         typeRef
	DefaultValue *string
}

type field struct {
	Name              string
	Description       string
	Args              []inputValue
	Type              typeRef
	IsDeprecated      bool
	DeprecationReason string
}

type enumValue struct {
	Name              string
	Description       string
	IsDeprecated      bool
	DeprecationReason string
}

type fullType struct {
	Kind          string
	Name          string
	Description   string
	Fields        []field
	InputFields   []inputValue
	Interfaces    []typeRef
	EnumValues    []enumValue
	PossibleTypes []typeRef
}

type directive struct {
	Name        string
	Description string
	Locations   []string
	Args        []inputValue
}

type rootType struct {
	Name string
}

type introspectedSchema struct {
	QueryType        *rootType
	MutationType     *rootType
	SubscriptionType *rootType
	Types            []fullType
	Directives       []directive
}

// builtInScalars are defined by the GraphQL specification, so they are never printed.
var builtInScalars = map[string]bool{"Boolean": true, "Float": true, "ID": true, "Int": true, "String": true}

// Print returns the schema as SDL, as a client would see it through introspection, with everything sorted
// by name. It returns an error, and no output, if any part of the schema can't be printed faithfully.
func Print(schema graphql.Schema) (string, error) {
	if schema.QueryType() == nil {
		return "", errors.New("schema has no query type")
	}
	if err := checkDefaults(schema); err != nil {
		return "", err
	}

	result := graphql.Do(graphql.Params{Schema: schema, RequestString: testutil.IntrospectionQuery})
	if len(result.Errors) > 0 {
		return "", fmt.Errorf("introspection failed: %v", result.Errors)
	}
	payload, err := json.Marshal(result.Data)
	if err != nil {
		return "", fmt.Errorf("encoding introspection result: %w", err)
	}
	var data struct {
		Schema introspectedSchema `json:"__schema"`
	}
	if err := json.Unmarshal(payload, &data); err != nil {
		return "", fmt.Errorf("decoding introspection result: %w", err)
	}

	p := &printer{}
	p.schema(data.Schema)
	if p.err != nil {
		return "", p.err
	}
	return p.out.String(), nil
}

// checkDefaults rejects default values that graphql-go's introspection reports wrongly: it treats list, enum
// and map defaults, and number types other than int and float, as strings or drops them.
func checkDefaults(schema graphql.Schema) error {
	checkArgs := func(owner string, args []*graphql.Argument) error {
		for _, arg := range args {
			if err := checkDefault(fmt.Sprintf("%s(%s:)", owner, arg.Name()), arg.Type, arg.DefaultValue); err != nil {
				return err
			}
		}
		return nil
	}
	checkFields := func(owner string, fields graphql.FieldDefinitionMap) error {
		for name, def := range fields {
			if err := checkArgs(owner+"."+name, def.Args); err != nil {
				return err
			}
		}
		return nil
	}

	for name, schemaType := range schema.TypeMap() {
		switch typed := schemaType.(type) {
		case *graphql.Object:
			if err := checkFields(name, typed.Fields()); err != nil {
				return err
			}
		case *graphql.Interface:
			if err := checkFields(name, typed.Fields()); err != nil {
				return err
			}
		case *graphql.InputObject:
			for fieldName, def := range typed.Fields() {
				if err := checkDefault(name+"."+fieldName, def.Type, def.DefaultValue); err != nil {
					return err
				}
			}
		}
	}
	for _, def := range schema.Directives() {
		if err := checkArgs("@"+def.Name, def.Args); err != nil {
			return err
		}
	}
	return nil
}

func checkDefault(where string, valueType graphql.Type, value interface{}) error {
	if value == nil {
		return nil
	}
	if nonNull, ok := valueType.(*graphql.NonNull); ok {
		valueType = nonNull.OfType
	}
	_, isScalar := valueType.(*graphql.Scalar)
	switch value.(type) {
	case bool, int, float32, float64, string:
		if isScalar {
			return nil
		}
	}
	return fmt.Errorf("%s: can't print a default of Go type %T for GraphQL type %s", where, value, valueType)
}

// printer writes SDL. It keeps the first error, so callers check err once at the end.
type printer struct {
	out bytes.Buffer
	err error
}

func (p *printer) printf(format string, args ...interface{}) {
	fmt.Fprintf(&p.out, format, args...)
}

func (p *printer) fail(format string, args ...interface{}) {
	if p.err == nil {
		p.err = fmt.Errorf(format, args...)
	}
}

func (p *printer) schema(schema introspectedSchema) {
	p.printf("schema {\n")
	for _, root := range []struct {
		operation string
		root      *rootType
	}{
		{"query", schema.QueryType},
		{"mutation", schema.MutationType},
		{"subscription", schema.SubscriptionType},
	} {
		if root.root != nil {
			p.printf("  %s: %s\n", root.operation, root.root.Name)
		}
	}
	p.printf("}\n")

	sortByName(schema.Directives, func(d directive) string { return d.Name })
	for _, def := range schema.Directives {
		p.printf("\n")
		p.description("", def.Description)
		p.printf("directive @%s", def.Name)
		p.args("", def.Args)
		sort.Strings(def.Locations)
		p.printf(" on %s\n", strings.Join(def.Locations, " | "))
	}

	sortByName(schema.Types, func(t fullType) string { return t.Name })
	for _, def := range schema.Types {
		if strings.HasPrefix(def.Name, "__") || builtInScalars[def.Name] {
			continue
		}
		p.printf("\n")
		p.description("", def.Description)
		p.typeDefinition(def)
	}
}

func (p *printer) typeDefinition(def fullType) {
	switch def.Kind {
	case "SCALAR":
		p.printf("scalar %s\n", def.Name)
	case "OBJECT":
		p.printf("type %s", def.Name)
		if len(def.Interfaces) > 0 {
			p.printf(" implements %s", strings.Join(p.sortedNames(def.Interfaces), " & "))
		}
		p.fields(def.Fields)
	case "INTERFACE":
		p.printf("interface %s", def.Name)
		p.fields(def.Fields)
	case "UNION":
		p.printf("union %s = %s\n", def.Name, strings.Join(p.sortedNames(def.PossibleTypes), " | "))
	case "ENUM":
		p.printf("enum %s {\n", def.Name)
		sortByName(def.EnumValues, func(v enumValue) string { return v.Name })
		for _, value := range def.EnumValues {
			p.description("  ", value.Description)
			p.printf("  %s", value.Name)
			p.deprecation(value.IsDeprecated, value.DeprecationReason)
			p.printf("\n")
		}
		p.printf("}\n")
	case "INPUT_OBJECT":
		p.printf("input %s {\n", def.Name)
		sortByName(def.InputFields, func(v inputValue) string { return v.Name })
		for _, value := range def.InputFields {
			p.description("  ", value.Description)
			p.printf("  ")
			p.inputValue(value)
			p.printf("\n")
		}
		p.printf("}\n")
	default:
		p.fail("type %s has unknown kind %q", def.Name, def.Kind)
	}
}

func (p *printer) fields(fields []field) {
	p.printf(" {\n")
	sortByName(fields, func(f field) string { return f.Name })
	for _, def := range fields {
		p.description("  ", def.Description)
		p.printf("  %s", def.Name)
		p.args("  ", def.Args)
		p.printf(": %s", p.typeName(def.Type))
		p.deprecation(def.IsDeprecated, def.DeprecationReason)
		p.printf("\n")
	}
	p.printf("}\n")
}

// args prints a single plain argument inline. Otherwise each gets its own line, to keep diffs small.
func (p *printer) args(indent string, args []inputValue) {
	if len(args) == 0 {
		return
	}
	if len(args) == 1 && args[0].Description == "" {
		p.printf("(")
		p.inputValue(args[0])
		p.printf(")")
		return
	}
	sortByName(args, func(v inputValue) string { return v.Name })
	p.printf("(\n")
	for _, arg := range args {
		p.description(indent+"  ", arg.Description)
		p.printf("%s  ", indent)
		p.inputValue(arg)
		p.printf("\n")
	}
	p.printf("%s)", indent)
}

func (p *printer) inputValue(value inputValue) {
	p.printf("%s: %s", value.Name, p.typeName(value.Type))
	if value.DefaultValue != nil {
		p.printf(" = %s", *value.DefaultValue)
	}
}

func (p *printer) description(indent, text string) {
	if text != "" {
		p.printf("%s%s\n", indent, p.quote(text))
	}
}

func (p *printer) deprecation(deprecated bool, reason string) {
	if deprecated {
		p.printf(" @deprecated(reason: %s)", p.quote(reason))
	}
}

// quote returns a GraphQL string literal, which has the same escapes as a JSON one.
func (p *printer) quote(text string) string {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(text); err != nil {
		p.fail("quoting %q: %w", text, err)
	}
	return strings.TrimSuffix(out.String(), "\n")
}

func (p *printer) typeName(ref typeRef) string {
	switch ref.Kind {
	case kindList, kindNonNull:
		if ref.OfType == nil {
			p.fail("a type is nested too deeply for the introspection query to report it in full")
			return ""
		}
		if ref.Kind == kindList {
			return "[" + p.typeName(*ref.OfType) + "]"
		}
		return p.typeName(*ref.OfType) + "!"
	default:
		return ref.Name
	}
}

func (p *printer) sortedNames(refs []typeRef) []string {
	names := make([]string, len(refs))
	for i, ref := range refs {
		names[i] = p.typeName(ref)
	}
	sort.Strings(names)
	return names
}

func sortByName[T any](items []T, name func(T) string) {
	sort.Slice(items, func(i, j int) bool { return name(items[i]) < name(items[j]) })
}

// Compare checks the printed schema against the snapshot file at path. With update set it writes the file
// instead. A missing file is an error, so that a snapshot can't be created without anyone noticing.
func Compare(path, printed string, update bool) error {
	if update {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return fmt.Errorf("creating snapshot folder: %w", err)
		}
		if err := os.WriteFile(path, []byte(printed), 0o644); err != nil {
			return fmt.Errorf("writing snapshot: %w", err)
		}
		return nil
	}

	stored, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("snapshot %s doesn't exist: create it with `just update-schema-snapshot`", path)
	}
	if err != nil {
		return fmt.Errorf("reading snapshot: %w", err)
	}
	if string(stored) == printed {
		return nil
	}
	return fmt.Errorf(`the generated GraphQL schema doesn't match %s (- snapshot, + generated):

%s
If you didn't mean to change the public GraphQL API, fix the code.
If you did, run `+"`just update-schema-snapshot`"+` and commit the result. That makes the change High risk (see
.ai/README.md), and the PR title needs a "!" if it could break existing clients`,
		path, lineDiff(string(stored), printed))
}

// lineDiff lists removed and added lines, each group under the definition it belongs to.
func lineDiff(before, after string) string {
	a, b := strings.Split(before, "\n"), strings.Split(after, "\n")

	// common[i][j] is the length of the longest common subsequence of a[i:] and b[j:].
	common := make([][]int32, len(a)+1)
	for i := range common {
		common[i] = make([]int32, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				common[i][j] = common[i+1][j+1] + 1
			} else {
				common[i][j] = max(common[i+1][j], common[i][j+1])
			}
		}
	}

	var out strings.Builder
	lastHeader := ""
	write := func(sign, line, header string) {
		if header != lastHeader && header != line && header != "" {
			fmt.Fprintf(&out, "  %s\n", header)
		}
		lastHeader = header
		fmt.Fprintf(&out, "%s %s\n", sign, line)
	}

	headerA, headerB := "", ""
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case i < len(a) && j < len(b) && a[i] == b[j]:
			headerA, headerB = definitionHeader(headerA, a[i]), definitionHeader(headerB, b[j])
			i++
			j++
		case j == len(b) || (i < len(a) && common[i+1][j] >= common[i][j+1]):
			headerA = definitionHeader(headerA, a[i])
			write("-", a[i], headerA)
			i++
		default:
			headerB = definitionHeader(headerB, b[j])
			write("+", b[j], headerB)
			j++
		}
	}
	return out.String()
}

// definitionHeader returns the definition that line belongs to, given the one before it.
func definitionHeader(current, line string) string {
	if strings.HasSuffix(line, "{") && !strings.HasPrefix(line, " ") {
		return line
	}
	if line == "" {
		return ""
	}
	return current
}
