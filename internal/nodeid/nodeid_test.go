package nodeid

import (
	"encoding/base64"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/sqltype"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	encoded := Encode("User", int64(42))
	typeName, values, err := Decode(encoded)
	require.NoError(t, err)
	assert.Equal(t, "User", typeName)
	require.Len(t, values, 1)
	assert.Equal(t, json.Number("42"), values[0])
}

func TestEncodeDecodeComposite(t *testing.T) {
	encoded := Encode("OrderItem", "A-1", int64(7))
	typeName, values, err := Decode(encoded)
	require.NoError(t, err)
	assert.Equal(t, "OrderItem", typeName)
	require.Len(t, values, 2)
	assert.Equal(t, "A-1", values[0])
	assert.Equal(t, json.Number("7"), values[1])
}

func TestEncodeDecodeRoundTrip_LargeIntPK(t *testing.T) {
	const largeID = int64(5188146770730811493)

	encoded := Encode("User", largeID)
	typeName, values, err := Decode(encoded)
	require.NoError(t, err)
	assert.Equal(t, "User", typeName)
	require.Len(t, values, 1)
	assert.Equal(t, json.Number("5188146770730811493"), values[0])

	col := introspection.Column{Name: "id", DataType: "bigint"}
	parsed, err := ParsePKValue(col, values[0])
	require.NoError(t, err)
	assert.Equal(t, largeID, parsed)
}

func TestDecodeErrors(t *testing.T) {
	_, _, err := Decode("not-base64")
	require.Error(t, err)

	_, _, err = Decode(Encode(""))
	require.Error(t, err)

	_, _, err = Decode(Encode("User"))
	require.Error(t, err)
}

func TestParsePKValue_Int(t *testing.T) {
	col := introspection.Column{Name: "id", DataType: "int"}
	value, err := ParsePKValue(col, 12.0)
	require.NoError(t, err)
	assert.EqualValues(t, 12, value)

	_, err = ParsePKValue(col, 12.5)
	require.Error(t, err)

	_, err = ParsePKValue(col, float64(math.MaxInt64)*2)
	require.Error(t, err)

	_, err = ParsePKValue(col, uint64(math.MaxInt64)+1)
	require.Error(t, err)
}

func TestParsePKValue_BooleanNumeric(t *testing.T) {
	col := introspection.Column{Name: "is_active", DataType: "tinyint", ColumnType: "tinyint(1)"}

	for _, tc := range []struct {
		raw  any
		want int64
	}{
		{false, 0}, {true, 1}, {"false", 0}, {"true", 1}, {0.0, 0}, {2.0, 2}, {"0", 0}, {"2", 2}, {json.Number("2"), 2}, {json.Number("-1"), -1},
	} {
		value, err := ParsePKValue(col, tc.raw)
		require.NoError(t, err)
		assert.Equal(t, tc.want, value, "%#v", tc.raw)
	}
	for _, raw := range []any{"yes", 1.5, json.Number("1.5"), []any{true}} {
		_, err := ParsePKValue(col, raw)
		require.Error(t, err, "%#v", raw)
	}
}

func TestEncodeValue(t *testing.T) {
	boolean := introspection.Column{Name: "code", DataType: "tinyint", ColumnType: "tinyint(1)"}
	asInt := boolean
	asInt.HasOverrideType, asInt.OverrideType = true, sqltype.TypeInt
	for _, tc := range []struct {
		col         introspection.Column
		value, want any
	}{
		{boolean, int64(0), false}, {boolean, int64(1), true}, {boolean, int64(2), int64(2)}, {boolean, int64(-1), int64(-1)}, {boolean, true, true}, {boolean, nil, nil},
		{asInt, int64(1), int64(1)}, {introspection.Column{Name: "code", DataType: "bit"}, uint64(1), uint64(1)},
		{introspection.Column{Name: "code", DataType: "bit"}, uint64(math.MaxUint64), uint64(math.MaxUint64)},
		{introspection.Column{Name: "code", DataType: "bigint", ColumnType: "bigint unsigned"}, uint64(math.MaxInt64), uint64(math.MaxInt64)},
		{introspection.Column{Name: "code", DataType: "bigint", ColumnType: "bigint unsigned"}, uint64(math.MaxUint64), "18446744073709551615"},
	} {
		assert.Equal(t, tc.want, EncodeValue(tc.col, tc.value))
	}
}

func TestParsePKValue_LargeIntegers(t *testing.T) {
	const maxInt, aboveInt, maxUint, aboveUint = "9223372036854775807", "9223372036854775808", "18446744073709551615", "18446744073709551616"
	signed := introspection.Column{Name: "id", DataType: "bigint", ColumnType: "bigint(20)"}
	unsigned := introspection.Column{Name: "id", DataType: "bigint", ColumnType: "bigint(20) unsigned"}
	bit := introspection.Column{Name: "id", DataType: "bit", ColumnType: "bit(64)"}
	for _, tc := range []struct {
		col  introspection.Column
		raw  any
		want any // nil if it is refused
	}{
		{signed, json.Number(maxInt), int64(math.MaxInt64)}, {signed, maxInt, int64(math.MaxInt64)}, {signed, json.Number(aboveInt), nil}, {signed, aboveInt, nil}, {signed, maxUint, nil},
		{unsigned, json.Number(maxInt), int64(math.MaxInt64)}, {unsigned, aboveInt, uint64(math.MaxInt64) + 1}, {unsigned, json.Number(maxUint), uint64(math.MaxUint64)}, {unsigned, maxUint, uint64(math.MaxUint64)}, {unsigned, aboveUint, nil},
		{bit, json.Number(maxInt), int64(math.MaxInt64)}, {bit, json.Number(aboveInt), uint64(math.MaxInt64) + 1}, {bit, json.Number(maxUint), uint64(math.MaxUint64)}, {bit, json.Number(aboveUint), nil},
		// The text of a BIT key's bytes, from an old ID.
		{bit, "1", nil}, {bit, "\x00", nil},
	} {
		value, err := ParsePKValue(tc.col, tc.raw)
		if tc.want == nil {
			require.Error(t, err, "%s %#v", tc.col.ColumnType, tc.raw)
			continue
		}
		require.NoError(t, err, "%s %#v", tc.col.ColumnType, tc.raw)
		assert.Equal(t, tc.want, value)
	}
}

func TestParsePKValue_String(t *testing.T) {
	col := introspection.Column{Name: "code", DataType: "varchar(10)"}
	value, err := ParsePKValue(col, "abc")
	require.NoError(t, err)
	assert.Equal(t, "abc", value)

	_, err = ParsePKValue(col, 12.0)
	require.Error(t, err)
}

func TestParsePKValue_Date(t *testing.T) {
	col := introspection.Column{Name: "day", DataType: "date"}
	value, err := ParsePKValue(col, "2024-01-15")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC), value)

	value, err = ParsePKValue(col, "2024-01-15T10:30:00Z")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC), value)
}

func TestParsePKValue_DateTime(t *testing.T) {
	col := introspection.Column{Name: "ts", DataType: "datetime"}
	value, err := ParsePKValue(col, "2024-01-15T10:30:00Z")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC), value)

	_, err = ParsePKValue(col, "2024-01-15")
	require.Error(t, err)
}

func TestParsePKValue_Bytes(t *testing.T) {
	col := introspection.Column{Name: "key", DataType: "blob"}
	encoded := base64.StdEncoding.EncodeToString([]byte("abc"))
	value, err := ParsePKValue(col, encoded)
	require.NoError(t, err)
	assert.Equal(t, []byte("abc"), value)

	_, err = ParsePKValue(col, "%%%")
	require.Error(t, err)
}

func TestParsePKValue_UUIDText(t *testing.T) {
	col := introspection.Column{
		Name:            "id",
		DataType:        "char",
		ColumnType:      "char(36)",
		OverrideType:    sqltype.TypeUUID,
		HasOverrideType: true,
	}

	value, err := ParsePKValue(col, "550E8400-E29B-41D4-A716-446655440000")
	require.NoError(t, err)
	assert.Equal(t, "550E8400-E29B-41D4-A716-446655440000", value)
}

func TestParsePKValue_UUIDBinary(t *testing.T) {
	col := introspection.Column{
		Name:            "id",
		DataType:        "binary",
		ColumnType:      "binary(16)",
		OverrideType:    sqltype.TypeUUID,
		HasOverrideType: true,
	}

	value, err := ParsePKValue(col, "550e8400-e29b-41d4-a716-446655440000")
	require.NoError(t, err)
	require.IsType(t, []byte{}, value)
	assert.Len(t, value.([]byte), 16)
}

func TestEncodeDecodeRoundTrip_UUIDPK(t *testing.T) {
	colText := introspection.Column{
		Name:            "id",
		DataType:        "char",
		ColumnType:      "char(36)",
		OverrideType:    sqltype.TypeUUID,
		HasOverrideType: true,
	}

	id := Encode("Order", "550e8400-e29b-41d4-a716-446655440000")
	typeName, values, err := Decode(id)
	require.NoError(t, err)
	assert.Equal(t, "Order", typeName)
	require.Len(t, values, 1)

	parsed, err := ParsePKValue(colText, values[0])
	require.NoError(t, err)
	assert.Equal(t, "550e8400-e29b-41d4-a716-446655440000", parsed)

	colBinary := introspection.Column{
		Name:            "id",
		DataType:        "binary",
		ColumnType:      "binary(16)",
		OverrideType:    sqltype.TypeUUID,
		HasOverrideType: true,
	}
	parsedBinary, err := ParsePKValue(colBinary, values[0])
	require.NoError(t, err)
	require.IsType(t, []byte{}, parsedBinary)
	assert.Len(t, parsedBinary.([]byte), 16)
}

func TestUUIDKeyRoundTrip(t *testing.T) {
	uuidColumn := func(dataType, columnType string) introspection.Column {
		return introspection.Column{Name: "id", DataType: dataType, ColumnType: columnType, OverrideType: sqltype.TypeUUID, HasOverrideType: true}
	}
	binary, text := uuidColumn("binary", "binary(16)"), uuidColumn("varchar", "varchar(40)")
	raw := []byte("\x12\x34\x56\x78\x12\x34\x42\x34\x82\x34\x00\x00\x00\x00\x00\x01")
	for _, tc := range []struct {
		col    introspection.Column
		stored []byte
		id     string
		parsed any
	}{
		{binary, raw, `["T","EjRWeBI0QjSCNAAAAAAAAQ=="]`, raw},
		{text, []byte("12345678-1234-4234-8234-000000000001"), `["T","12345678-1234-4234-8234-000000000001"]`, "12345678-1234-4234-8234-000000000001"},
		{text, []byte("AB345678123442348234000000000001"), `["T","AB345678123442348234000000000001"]`, "AB345678123442348234000000000001"},
	} {
		id := Encode("T", EncodeValue(tc.col, tc.stored))
		assert.Equal(t, base64.StdEncoding.EncodeToString([]byte(tc.id)), id)
		_, values, err := Decode(id)
		require.NoError(t, err)
		for _, value := range []any{values[0], tc.stored} {
			parsed, err := ParsePKValue(tc.col, value)
			require.NoError(t, err)
			assert.Equal(t, tc.parsed, parsed)
		}
	}
	for _, bad := range []any{"", "abc", "YWJj", raw[:15], base64.StdEncoding.EncodeToString(append(raw, 0)), json.Number("1")} {
		for _, col := range []introspection.Column{binary, text} {
			_, err := ParsePKValue(col, bad)
			require.Error(t, err, "%s %#v", col.DataType, bad)
		}
	}
	_, err := ParsePKValue(text, "EjRWeBI0QjSCNAAAAAAAAQ==")
	require.Error(t, err)
}

func TestParsePKValue_Year(t *testing.T) {
	for _, raw := range []any{json.Number("2024"), "2024"} {
		value, err := ParsePKValue(introspection.Column{Name: "y", DataType: "year"}, raw)
		require.NoError(t, err)
		assert.Equal(t, int64(2024), value)
	}
}
