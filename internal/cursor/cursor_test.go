package cursor

import (
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	"tidb-graphql/internal/introspection"
)

func texts(values ...string) []*string {
	out := make([]*string, len(values))
	for i := range values {
		out[i] = &values[i]
	}
	return out
}

func TestEncodeDecode_Roundtrip(t *testing.T) {
	tests := []struct {
		name       string
		typeName   string
		orderByKey string
		directions []string
		values     []interface{}
	}{
		{
			name:       "single int PK",
			typeName:   "User",
			orderByKey: "databaseId",
			directions: []string{"ASC"},
			values:     []interface{}{int64(42)},
		},
		{
			name:       "multi-column cursor",
			typeName:   "Post",
			orderByKey: "createdAt_databaseId",
			directions: []string{"DESC", "ASC"},
			values:     []interface{}{"2024-01-15T10:30:00Z", int64(7)},
		},
		{
			name:       "string value",
			typeName:   "User",
			orderByKey: "name",
			directions: []string{"ASC"},
			values:     []interface{}{"Alice"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded := EncodeCursor(tt.typeName, tt.orderByKey, tt.directions, tt.values...)
			if encoded == "" {
				t.Fatal("EncodeCursor returned empty string")
			}

			gotType, gotKey, gotDirs, gotValues, err := DecodeCursor(encoded)
			if err != nil {
				t.Fatalf("DecodeCursor error: %v", err)
			}
			if gotType != tt.typeName {
				t.Errorf("typeName: got %q, want %q", gotType, tt.typeName)
			}
			if gotKey != tt.orderByKey {
				t.Errorf("orderByKey: got %q, want %q", gotKey, tt.orderByKey)
			}
			if len(gotDirs) != len(tt.directions) {
				t.Fatalf("directions count: got %d, want %d", len(gotDirs), len(tt.directions))
			}
			for i := range tt.directions {
				if gotDirs[i] != tt.directions[i] {
					t.Errorf("direction[%d]: got %q, want %q", i, gotDirs[i], tt.directions[i])
				}
			}
			if len(gotValues) != len(tt.values) {
				t.Fatalf("values count: got %d, want %d", len(gotValues), len(tt.values))
			}
		})
	}
}

func TestDecodeCursor_Errors(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"invalid base64", "not-valid-base64!!!"},
		{"invalid json", "bm90LWpzb24="},                            // "not-json"
		{"legacy array format", "WyJVc2VyIiwiaWQiLCJBU0MiLCIxIl0="}, // ["User","id","ASC","1"]
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, _, err := DecodeCursor(tt.input)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestValidateCursor(t *testing.T) {
	// matching
	if err := ValidateCursor("User", "databaseId", []string{"ASC"}, "User", "databaseId", []string{"ASC"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// type mismatch
	if err := ValidateCursor("User", "databaseId", []string{"ASC"}, "Post", "databaseId", []string{"ASC"}); err == nil {
		t.Fatal("expected type mismatch error")
	}

	// orderBy mismatch
	if err := ValidateCursor("User", "databaseId", []string{"ASC"}, "User", "name", []string{"ASC"}); err == nil {
		t.Fatal("expected orderBy mismatch error")
	}

	// direction mismatch
	if err := ValidateCursor("User", "databaseId", []string{"ASC"}, "User", "databaseId", []string{"DESC"}); err == nil {
		t.Fatal("expected direction mismatch error")
	}
}

func TestParseCursorValues(t *testing.T) {
	cols := []introspection.Column{
		{Name: "id", DataType: "int"},
		{Name: "name", DataType: "varchar"},
	}

	values, err := ParseCursorValues(texts("42", "Alice"), cols)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(values) != 2 {
		t.Fatalf("expected 2 values, got %d", len(values))
	}
	if values[0] != int64(42) {
		t.Errorf("values[0]: got %v (%T), want int64(42)", values[0], values[0])
	}
	if values[1] != "Alice" {
		t.Errorf("values[1]: got %v, want Alice", values[1])
	}
}

func TestParseCursorValues_CountMismatch(t *testing.T) {
	cols := []introspection.Column{
		{Name: "id", DataType: "int"},
	}
	_, err := ParseCursorValues(texts("1", "2"), cols)
	if err == nil {
		t.Fatal("expected count mismatch error")
	}
}

func TestParseCursorValues_DateColumn(t *testing.T) {
	cols := []introspection.Column{
		{Name: "created_at", DataType: "datetime"},
	}
	values, err := ParseCursorValues(texts("2024-01-15T10:30:00Z"), cols)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ts, ok := values[0].(time.Time)
	if !ok {
		t.Fatalf("expected time.Time, got %T", values[0])
	}
	if ts.Year() != 2024 || ts.Month() != 1 || ts.Day() != 15 {
		t.Errorf("unexpected date: %v", ts)
	}
}

func TestCoerceToString(t *testing.T) {
	tests := []struct {
		input    interface{}
		expected string
	}{
		{int64(42), "42"},
		{"hello", "hello"},
		{float64(3.14), "3.14"},
		{true, "true"},
		{time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC), "2024-01-15T10:30:00Z"},
		{time.Date(2024, 1, 15, 10, 30, 0, 120000, time.UTC), "2024-01-15T10:30:00.00012Z"},
		{[]byte{0xff, 0}, "/wA="},
	}

	for _, tt := range tests {
		got := coerceToString(tt.input)
		if got != tt.expected {
			t.Errorf("coerceToString(%v): got %q, want %q", tt.input, got, tt.expected)
		}
	}
}

func TestParseVectorCursorValues(t *testing.T) {
	pkCols := []introspection.Column{
		{Name: "id", DataType: "bigint", IsPrimaryKey: true},
	}

	distance, pkValues, err := ParseVectorCursorValues(texts("0.42", "7"), pkCols)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if distance != 0.42 {
		t.Fatalf("distance = %v, want 0.42", distance)
	}
	if len(pkValues) != 1 || pkValues[0] != int64(7) {
		t.Fatalf("pkValues = %#v, want [int64(7)]", pkValues)
	}
}

func TestParseVectorCursorValues_Errors(t *testing.T) {
	pkCols := []introspection.Column{
		{Name: "id", DataType: "bigint", IsPrimaryKey: true},
	}

	if _, _, err := ParseVectorCursorValues(texts("0.5"), pkCols); err == nil {
		t.Fatal("expected count mismatch error")
	}
	if _, _, err := ParseVectorCursorValues(texts("nan", "1"), pkCols); err == nil {
		t.Fatal("expected invalid distance error")
	}
	if _, _, err := ParseVectorCursorValues(texts("0.5", "bad-int"), pkCols); err == nil {
		t.Fatal("expected invalid PK error")
	}
}

func TestEncodeValueRoundTrip(t *testing.T) {
	boolean := introspection.Column{Name: "code", DataType: "tinyint", ColumnType: "tinyint(1)"}
	bit := introspection.Column{Name: "code", DataType: "bit", ColumnType: "bit(8)"}
	for _, tc := range []struct {
		col    introspection.Column
		stored any
		text   string
		parsed any
	}{
		{boolean, int64(0), "false", int64(0)}, {boolean, int64(1), "true", int64(1)}, {boolean, int64(2), "2", int64(2)},
		{bit, uint64(1), "unsigned:1", int64(1)}, {bit, uint64(49), "unsigned:49", int64(49)},
	} {
		_, _, _, values, err := DecodeCursor(EncodeCursor("Row", "code", []string{"ASC"}, EncodeValue(tc.col, tc.stored)))
		if err != nil || len(values) != 1 || values[0] == nil || *values[0] != tc.text {
			t.Fatalf("%v: got %v, %v, want %q", tc.stored, values, err, tc.text)
		}
		parsed, err := ParseCursorValues(values, []introspection.Column{tc.col})
		if err != nil || parsed[0] != tc.parsed {
			t.Errorf("%v: got %v, %v, want %v", tc.stored, parsed, err, tc.parsed)
		}
	}
	for _, old := range []string{"1", "\x00", ""} {
		if _, err := ParseCursorValues(texts(old), []introspection.Column{bit}); err == nil {
			t.Errorf("the old BIT cursor value %q was accepted", old)
		}
	}
	if _, err := ParseCursorValues(texts("unsigned:1"), []introspection.Column{boolean}); err == nil {
		t.Error("the BIT form was accepted for another type")
	}
}

func TestParseCursorValues_Enum(t *testing.T) {
	enum := introspection.Column{Name: "code", DataType: "ENUM", EnumValues: []string{"z", "a", "2", " a", "it's"}}
	unread := introspection.Column{Name: "code", DataType: "enum"} // its definition couldn't be parsed
	backslash := introspection.Column{Name: "code", DataType: "enum", ColumnType: `enum('a\b','ab','c')`, EnumValues: []string{`a\b`, "ab", "c"}}
	for _, tc := range []struct {
		col   introspection.Column
		value string
		want  any
	}{
		{enum, "z", int64(1)}, {enum, "a", int64(2)}, {enum, "2", int64(3)}, {enum, " a", int64(4)}, {enum, "it's", int64(5)},
		{enum, "", ""}, {enum, "<nil>", "<nil>"}, {enum, "A", "A"}, {enum, "removed", "removed"}, {enum, "1", "1"},
		{unread, "z", "z"}, {backslash, `a\b`, int64(1)}, {backslash, "ab", int64(2)}, {backslash, "c", int64(3)},
	} {
		values, err := ParseCursorValues(texts(tc.value), []introspection.Column{tc.col})
		if err != nil || values[0] != tc.want {
			t.Errorf("%s %q: got %#v, %v, want %#v", tc.col.DataType, tc.value, values, err, tc.want)
		}
		_, values, err = ParseVectorCursorValues(texts("0.5", tc.value), []introspection.Column{tc.col})
		if err != nil || values[0] != tc.want {
			t.Errorf("vector, %s %q: got %#v, %v, want %#v", tc.col.DataType, tc.value, values, err, tc.want)
		}
	}
}

func TestParseCursorValues_Set(t *testing.T) {
	labels := make([]string, 64)
	for i := range labels {
		labels[i] = fmt.Sprintf("m%d", i+1)
	}
	set := introspection.Column{Name: "code", DataType: "SET", EnumValues: []string{"z", " a", `b\c`, "[z]"}}
	empty := introspection.Column{Name: "code", DataType: "set", EnumValues: []string{"", "a"}}
	wide := introspection.Column{Name: "code", DataType: "set", EnumValues: labels}
	for _, tc := range []struct {
		col   introspection.Column
		value string
		want  any
		err   string
	}{
		{set, "set:", int64(0), ""}, {set, "set:z", int64(1), ""}, {set, "set: a", int64(2), ""}, {set, `set:z,b\c`, int64(5), ""}, {set, "set:[z]", int64(8), ""},
		{set, "set:a", nil, "unknown set label"}, {set, "set:z,", nil, "unknown set label"}, {set, "set:[]", nil, "unknown set label"},
		{set, "z", nil, "invalid set value"}, {set, "[z]", nil, "invalid set value"}, {set, "[]", nil, "invalid set value"}, {set, "", nil, "invalid set value"}, {set, "1", nil, "invalid set value"},
		{empty, "set:", nil, "can't be told apart"}, {empty, "set:,a", int64(3), ""}, {empty, "set:a", int64(2), ""},
		{wide, "set:m1,m53", int64(1<<52 | 1), ""}, {wide, "set:m54", nil, "after the first 53"}, {wide, "set:m1,m64", nil, "after the first 53"},
	} {
		_, vector, vectorErr := ParseVectorCursorValues(texts("0.5", tc.value), []introspection.Column{tc.col})
		values, err := ParseCursorValues(texts(tc.value), []introspection.Column{tc.col})
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) || vectorErr == nil || !strings.Contains(vectorErr.Error(), tc.err) {
				t.Errorf("%q: got %v, %v, want %q", tc.value, err, vectorErr, tc.err)
			}
			continue
		}
		if err != nil || values[0] != tc.want || vectorErr != nil || vector[0] != tc.want {
			t.Errorf("%q: got %#v, %v, vector %#v, %v, want %#v", tc.value, values, err, vector, vectorErr, tc.want)
		}
	}
	if got := EncodeValue(set, "z, a"); got != "set:z, a" {
		t.Errorf("got %v", got)
	}
	if got := EncodeValue(set, nil); got != nil {
		t.Errorf("got %v for null", got)
	}
}

func TestCursorNulls(t *testing.T) {
	nullable := introspection.Column{Name: "a", DataType: "varchar", IsNullable: true}
	required := introspection.Column{Name: "id", DataType: "int"}
	encoded := EncodeCursor("Row", "a_id", []string{"ASC", "ASC"}, EncodeValue(nullable, nil), EncodeValue(required, int64(7)))
	data, err := base64.StdEncoding.DecodeString(encoded)
	if want := `{"v":2,"t":"Row","k":"a_id","d":["ASC","ASC"],"vals":[null,"7"]}`; err != nil || string(data) != want {
		t.Fatalf("got %s, %v, want %s", data, err, want)
	}
	_, _, _, values, err := DecodeCursor(encoded)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseCursorValues(values, []introspection.Column{nullable, required})
	if err != nil || parsed[0] != nil || parsed[1] != int64(7) {
		t.Errorf("got %v, %v", parsed, err)
	}
	// The text that cursors had for a null up to v0.14.2 is still text.
	parsed, err = ParseCursorValues(texts("<nil>"), []introspection.Column{nullable})
	if err != nil || parsed[0] != "<nil>" {
		t.Errorf("got %v, %v", parsed, err)
	}
	if _, err := ParseCursorValues([]*string{nil}, []introspection.Column{required}); err == nil {
		t.Error("a null was accepted for a column that can't be null")
	}
	for _, values := range [][]*string{{nil, texts("7")[0]}, {texts("0.5")[0], nil}} {
		if _, _, err := ParseVectorCursorValues(values, []introspection.Column{nullable}); err == nil {
			t.Error("a null was accepted in a vector cursor")
		}
	}
}

func TestParseCursorValues_Float(t *testing.T) {
	for _, tc := range []struct {
		typ, value string
		want       any
	}{
		{"FLOAT", "0.1", float64(float32(0.1))}, {"float", "16777217", float64(16777216)}, {"float", "-0", 0.0},
		{"float", "1e39", nil}, {"float", "nan", nil}, {"float", "inf", nil}, {"float", "x", nil}, {"double", "0.1", 0.1},
	} {
		values, err := ParseCursorValues(texts(tc.value), []introspection.Column{{Name: "code", DataType: tc.typ}})
		if (err != nil) != (tc.want == nil) || err == nil && values[0] != tc.want {
			t.Errorf("%s %s: got %v, %v, want %v", tc.typ, tc.value, values, err, tc.want)
		}
	}
}
