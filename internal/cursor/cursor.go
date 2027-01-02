// Package cursor encodes and decodes Relay-style connection cursors.
// Cursors are opaque base64-encoded JSON arrays containing ordering context
// and string-coerced values for seek-based pagination.
package cursor

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/nodeid"
)

type payloadV2 struct {
	Version    int       `json:"v"`
	TypeName   string    `json:"t"`
	OrderByKey string    `json:"k"`
	Directions []string  `json:"d"`
	Values     []*string `json:"vals"`
}

// bitPrefix marks a BIT value. Cursors up to v0.14.0 held its bytes as text, so "1" could be the key 49. A BIT has at most 8 bytes, so
// none of those can start with this.
const bitPrefix = "unsigned:"

// setPrefix marks a SET value. Cursors up to v0.14.2 held a list such as "[a b]", and that can also be a label.
const setPrefix = "set:"

// maxSetLabels is how many labels of a SET can be compared. TiDB compares a SET with a number as floating point, which has 53 bits.
const maxSetLabels = 53

// EncodeValue returns a row's stored value in the form that EncodeCursor needs for that column.
func EncodeValue(col introspection.Column, value interface{}) interface{} {
	if introspection.IsBit(col) && value != nil {
		return bitPrefix + coerceToString(value)
	}
	if isSet(col) && value != nil {
		return setPrefix + coerceToString(value)
	}
	return nodeid.EncodeValue(col, value)
}

// parseValue returns a cursor's value in the form that sorts and compares like the column.
func parseValue(col introspection.Column, value string) (interface{}, error) {
	if number, ok := strings.CutPrefix(value, bitPrefix); ok && introspection.IsBit(col) {
		return nodeid.ParsePKValue(col, json.Number(number))
	}
	// TiDB sorts an ENUM by position, but compares it with text by its label. Only a number is compared by position. Other text, such as
	// the empty value that TiDB stores for invalid input, has no position here.
	if strings.EqualFold(col.DataType, "enum") {
		if i := slices.Index(col.EnumValues, value); i >= 0 {
			return int64(i + 1), nil
		}
	}
	if isSet(col) {
		text, ok := strings.CutPrefix(value, setPrefix)
		if !ok {
			return nil, fmt.Errorf("invalid set value")
		}
		return setNumber(col, text)
	}
	// A FLOAT holds 32 bits but is compared as 64, so 0.1 has to be rounded to match the row.
	if strings.EqualFold(col.DataType, "float") {
		number, err := strconv.ParseFloat(value, 64)
		if stored := float64(float32(number)); err == nil && !math.IsNaN(stored) && !math.IsInf(stored, 0) {
			return stored, nil
		}
		return nil, fmt.Errorf("invalid float value")
	}
	return nodeid.ParsePKValue(col, value)
}

func isSet(col introspection.Column) bool {
	return strings.EqualFold(col.DataType, "set")
}

// setNumber returns the number that TiDB sorts a SET value by. Each label is one bit, in the order of the column's definition.
func setNumber(col introspection.Column, value string) (int64, error) {
	if value == "" {
		if slices.Contains(col.EnumValues, "") {
			return 0, fmt.Errorf("an empty set and the empty label can't be told apart")
		}
		return 0, nil
	}
	var number int64
	for _, label := range strings.Split(value, ",") {
		i := slices.Index(col.EnumValues, label)
		if i < 0 {
			return 0, fmt.Errorf("unknown set label")
		}
		if i >= maxSetLabels {
			return 0, fmt.Errorf("paging from a set value with a label after the first %d isn't supported", maxSetLabels)
		}
		number |= 1 << i
	}
	return number, nil
}

// EncodeCursor builds an opaque cursor from type name, orderBy key, directions, and column values.
// Values are string-coerced for JSON safety (avoids float64→int64 precision loss).
func EncodeCursor(typeName, orderByKey string, directions []string, values ...interface{}) string {
	normalizedDirections := make([]string, len(directions))
	for i, direction := range directions {
		normalizedDirections[i] = strings.ToUpper(direction)
	}
	stringValues := make([]*string, len(values))
	for i, v := range values {
		if v != nil {
			text := coerceToString(v)
			stringValues[i] = &text
		}
	}
	payload := payloadV2{
		Version:    2,
		TypeName:   typeName,
		OrderByKey: orderByKey,
		Directions: normalizedDirections,
		Values:     stringValues,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(data)
}

// DecodeCursor parses a base64-encoded JSON cursor into its components.
// Returns type name, orderBy key, directions, and string-encoded column values.
func DecodeCursor(raw string) (typeName, orderByKey string, directions []string, values []*string, err error) {
	data, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return "", "", nil, nil, fmt.Errorf("invalid cursor: %w", err)
	}
	var payload payloadV2
	if err := json.Unmarshal(data, &payload); err != nil {
		return "", "", nil, nil, fmt.Errorf("invalid cursor format: expected orderBy v2 cursor")
	}
	if payload.Version != 2 {
		return "", "", nil, nil, fmt.Errorf("invalid cursor format: expected orderBy v2 cursor")
	}
	if payload.TypeName == "" || payload.OrderByKey == "" {
		return "", "", nil, nil, fmt.Errorf("invalid cursor: missing type or orderBy key")
	}
	if len(payload.Directions) == 0 {
		return "", "", nil, nil, fmt.Errorf("invalid cursor: missing directions")
	}
	for i, direction := range payload.Directions {
		direction = strings.ToUpper(direction)
		if direction != "ASC" && direction != "DESC" {
			return "", "", nil, nil, fmt.Errorf("invalid cursor: direction %d must be ASC or DESC", i)
		}
		payload.Directions[i] = direction
	}
	if len(payload.Values) != len(payload.Directions) {
		return "", "", nil, nil, fmt.Errorf("invalid cursor: value count mismatch for orderBy columns")
	}
	return payload.TypeName, payload.OrderByKey, payload.Directions, payload.Values, nil
}

// ValidateCursor confirms the cursor matches the expected query context.
func ValidateCursor(expectedType, expectedOrderByKey string, expectedDirections []string, actualType, actualOrderByKey string, actualDirections []string) error {
	if actualType != expectedType {
		return fmt.Errorf("cursor type mismatch: expected %s, got %s", expectedType, actualType)
	}
	if actualOrderByKey != expectedOrderByKey {
		return fmt.Errorf("cursor orderBy mismatch: expected %s, got %s", expectedOrderByKey, actualOrderByKey)
	}
	if len(actualDirections) != len(expectedDirections) {
		return fmt.Errorf("cursor direction count mismatch: expected %d, got %d", len(expectedDirections), len(actualDirections))
	}
	for i := range expectedDirections {
		expectedDirection := strings.ToUpper(expectedDirections[i])
		actualDirection := strings.ToUpper(actualDirections[i])
		if actualDirection != expectedDirection {
			return fmt.Errorf("cursor direction mismatch at position %d: expected %s, got %s", i, expectedDirection, actualDirection)
		}
	}
	return nil
}

// ParseCursorValues converts string-encoded cursor values into native Go types
// based on the column definitions. Reuses nodeid.ParsePKValue for type coercion.
func ParseCursorValues(stringVals []*string, columns []introspection.Column) ([]interface{}, error) {
	if len(stringVals) != len(columns) {
		return nil, fmt.Errorf("cursor value count mismatch: expected %d, got %d", len(columns), len(stringVals))
	}
	result := make([]interface{}, len(stringVals))
	for i, sv := range stringVals {
		if sv == nil {
			if !columns[i].IsNullable {
				return nil, fmt.Errorf("invalid cursor value for %s: null", columns[i].Name)
			}
			continue
		}
		parsed, err := parseValue(columns[i], *sv)
		if err != nil {
			return nil, fmt.Errorf("invalid cursor value for %s: %w", columns[i].Name, err)
		}
		result[i] = parsed
	}
	return result, nil
}

// ParseVectorCursorValues parses a vector-search cursor payload where the first
// value is the computed distance (float) followed by table primary key values.
func ParseVectorCursorValues(stringVals []*string, pkColumns []introspection.Column) (float64, []interface{}, error) {
	if len(stringVals) != len(pkColumns)+1 {
		return 0, nil, fmt.Errorf("cursor value count mismatch: expected %d, got %d", len(pkColumns)+1, len(stringVals))
	}
	for _, sv := range stringVals {
		if sv == nil {
			return 0, nil, fmt.Errorf("invalid cursor value: null")
		}
	}
	distance, err := strconv.ParseFloat(*stringVals[0], 64)
	if err != nil || math.IsNaN(distance) || math.IsInf(distance, 0) {
		return 0, nil, fmt.Errorf("invalid cursor distance value")
	}
	pkValues := make([]interface{}, len(pkColumns))
	for i := range pkColumns {
		parsed, err := parseValue(pkColumns[i], *stringVals[i+1])
		if err != nil {
			return 0, nil, fmt.Errorf("invalid cursor value for %s: %w", pkColumns[i].Name, err)
		}
		pkValues[i] = parsed
	}
	return distance, pkValues, nil
}

func coerceToString(v interface{}) string {
	switch val := v.(type) {
	case string:
		return val
	case time.Time:
		return val.Format(time.RFC3339Nano)
	case int:
		return fmt.Sprintf("%d", val)
	case int32:
		return fmt.Sprintf("%d", val)
	case int64:
		return fmt.Sprintf("%d", val)
	case uint:
		return fmt.Sprintf("%d", val)
	case uint32:
		return fmt.Sprintf("%d", val)
	case uint64:
		return fmt.Sprintf("%d", val)
	case float32:
		return fmt.Sprintf("%g", val)
	case float64:
		return fmt.Sprintf("%g", val)
	case bool:
		return fmt.Sprintf("%t", val)
	case []byte:
		// The JSON of a cursor can't hold bytes that aren't valid UTF-8.
		return base64.StdEncoding.EncodeToString(val)
	default:
		return fmt.Sprintf("%v", val)
	}
}
