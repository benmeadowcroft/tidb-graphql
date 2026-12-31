// Package nodeid encodes and decodes Relay-style global node IDs.
package nodeid

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/sqltype"
	"tidb-graphql/internal/uuidutil"
)

const (
	dateLayout = "2006-01-02"
)

const uuidBytes = 16

// Encode marshals the type name and primary key values into a base64-encoded JSON array.
func Encode(typeName string, pkValues ...interface{}) string {
	payload := make([]interface{}, 0, len(pkValues)+1)
	payload = append(payload, typeName)
	payload = append(payload, pkValues...)
	data, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(data)
}

// EncodeValue returns a stored key value in the form that node IDs and cursors use. A Boolean column's 0 and 1 are written as false and
// true, which keeps the IDs that clients already hold. Any other stored value is written as its number, so that it can be told apart from 1.
func EncodeValue(col introspection.Column, value interface{}) interface{} {
	if introspection.EffectiveGraphQLType(col) == sqltype.TypeBoolean {
		switch value {
		case int64(0):
			return false
		case int64(1):
			return true
		}
	}
	// A UUID that is stored as text keeps its spelling, which may not be the one that the UUID scalar shows.
	if text, ok := value.([]byte); ok && introspection.EffectiveGraphQLType(col) == sqltype.TypeUUID && !uuidutil.IsBinaryStorageType(col.DataType) {
		return string(text)
	}
	// The driver returns an unsigned integer too large for int64 as text, so a value parsed from an ID has to go back to that form.
	if v, ok := value.(uint64); ok && v > math.MaxInt64 && !introspection.IsBit(col) {
		return strconv.FormatUint(v, 10)
	}
	return value
}

// Decode parses a base64-encoded JSON array node ID and returns the type name and raw PK values.
func Decode(nodeID string) (string, []interface{}, error) {
	raw, err := base64.StdEncoding.DecodeString(nodeID)
	if err != nil {
		return "", nil, fmt.Errorf("invalid id: %w", err)
	}
	var payload []interface{}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return "", nil, fmt.Errorf("invalid id: %w", err)
	}
	if len(payload) < 2 {
		return "", nil, errors.New("invalid id: missing type or primary key values")
	}
	typeName, ok := payload[0].(string)
	if !ok || typeName == "" {
		return "", nil, errors.New("invalid id: missing type name")
	}
	return typeName, payload[1:], nil
}

// ParsePKValue converts a decoded JSON value into the Go type expected by a PK column. A Boolean column gives the stored integer.
func ParsePKValue(col introspection.Column, raw interface{}) (interface{}, error) {
	if raw == nil {
		return nil, fmt.Errorf("missing primary key value for %s", col.Name)
	}

	effectiveType := introspection.EffectiveGraphQLType(col)
	if effectiveType == sqltype.TypeBoolean {
		switch raw {
		case false, "false":
			return int64(0), nil
		case true, "true":
			return int64(1), nil
		}
		effectiveType = sqltype.TypeInt
	}

	switch effectiveType {
	case sqltype.TypeInt, sqltype.TypeBigInt, sqltype.TypeYear:
		// Node IDs may decode numeric JSON values as json.Number/float64/uint64.
		// Keep explicit range checks here so PK coercion cannot overflow when
		// converting to int64.
		parseUint := func(v uint64) (int64, error) {
			if v > math.MaxInt64 {
				return 0, fmt.Errorf("invalid integer value for %s", col.Name)
			}
			return int64(v), nil
		}
		parseFloat := func(v float64) (int64, error) {
			if v != math.Trunc(v) {
				return 0, fmt.Errorf("invalid integer value for %s", col.Name)
			}
			if v < float64(math.MinInt64) || v > float64(math.MaxInt64) {
				return 0, fmt.Errorf("invalid integer value for %s", col.Name)
			}
			return int64(v), nil
		}

		parseText := func(v string) (interface{}, error) {
			if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
				return parsed, nil
			}
			if introspection.IsBit(col) || strings.Contains(strings.ToLower(col.ColumnType), "unsigned") {
				if parsed, err := strconv.ParseUint(v, 10, 64); err == nil {
					return parsed, nil
				}
			}
			return nil, fmt.Errorf("invalid integer value for %s", col.Name)
		}

		switch v := raw.(type) {
		case json.Number:
			return parseText(v.String())
		case float64:
			parsed, err := parseFloat(v)
			if err != nil {
				return nil, err
			}
			return parsed, nil
		case int:
			return int64(v), nil
		case int32:
			return int64(v), nil
		case int64:
			return v, nil
		case uint:
			parsed, err := parseUint(uint64(v))
			if err != nil {
				return nil, err
			}
			return parsed, nil
		case uint32:
			parsed, err := parseUint(uint64(v))
			if err != nil {
				return nil, err
			}
			return parsed, nil
		case uint64:
			parsed, err := parseUint(v)
			if err != nil {
				return nil, err
			}
			return parsed, nil
		case string:
			// IDs up to v0.14.0 held the bytes of a BIT key as text, so "1" was the key 49. Reading it as a number would find another row.
			if introspection.IsBit(col) {
				return nil, fmt.Errorf("invalid integer value for %s", col.Name)
			}
			return parseText(v)
		default:
			return nil, fmt.Errorf("invalid integer value for %s", col.Name)
		}
	case sqltype.TypeFloat:
		switch v := raw.(type) {
		case json.Number:
			parsed, err := strconv.ParseFloat(v.String(), 64)
			if err != nil {
				return nil, fmt.Errorf("invalid float value for %s", col.Name)
			}
			return parsed, nil
		case float64:
			return v, nil
		case float32:
			return float64(v), nil
		case string:
			parsed, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid float value for %s", col.Name)
			}
			return parsed, nil
		default:
			return nil, fmt.Errorf("invalid float value for %s", col.Name)
		}
	case sqltype.TypeDecimal:
		switch v := raw.(type) {
		case json.Number:
			return v.String(), nil
		case string:
			return v, nil
		case []byte:
			return string(v), nil
		case float64:
			return strconv.FormatFloat(v, 'f', -1, 64), nil
		case float32:
			return strconv.FormatFloat(float64(v), 'f', -1, 32), nil
		default:
			return fmt.Sprintf("%v", v), nil
		}
	case sqltype.TypeDate:
		switch v := raw.(type) {
		case time.Time:
			return v, nil
		case string:
			if parsed, err := time.Parse(dateLayout, v); err == nil {
				return parsed, nil
			}
			if parsed, err := time.Parse(time.RFC3339, v); err == nil {
				return time.Date(parsed.Year(), parsed.Month(), parsed.Day(), 0, 0, 0, 0, time.UTC), nil
			}
			if parsed, err := time.Parse(time.RFC3339Nano, v); err == nil {
				return time.Date(parsed.Year(), parsed.Month(), parsed.Day(), 0, 0, 0, 0, time.UTC), nil
			}
			return nil, fmt.Errorf("invalid date value for %s", col.Name)
		default:
			return nil, fmt.Errorf("invalid date value for %s", col.Name)
		}
	case sqltype.TypeDateTime:
		switch v := raw.(type) {
		case time.Time:
			return v, nil
		case string:
			if parsed, err := time.Parse(time.RFC3339, v); err == nil {
				return parsed, nil
			}
			if parsed, err := time.Parse(time.RFC3339Nano, v); err == nil {
				return parsed, nil
			}
			return nil, fmt.Errorf("invalid datetime value for %s", col.Name)
		default:
			return nil, fmt.Errorf("invalid datetime value for %s", col.Name)
		}
	case sqltype.TypeBytes:
		switch v := raw.(type) {
		case string:
			decoded, err := base64.StdEncoding.DecodeString(v)
			if err != nil {
				return nil, fmt.Errorf("invalid bytes value for %s", col.Name)
			}
			return decoded, nil
		case []byte:
			return v, nil
		default:
			return nil, fmt.Errorf("invalid bytes value for %s", col.Name)
		}
	case sqltype.TypeUUID:
		return parseUUIDKey(col, raw)
	default:
		switch v := raw.(type) {
		case string:
			return v, nil
		case []byte:
			return string(v), nil
		default:
			return nil, fmt.Errorf("invalid value for %s", col.Name)
		}
	}
}

// parseUUIDKey returns the stored form of a UUID key. Text keeps the spelling that it was given, because that is how the row is stored.
func parseUUIDKey(col introspection.Column, raw interface{}) (interface{}, error) {
	invalid := fmt.Errorf("invalid UUID value for %s", col.Name)
	binary := uuidutil.IsBinaryStorageType(col.DataType)

	var text string
	switch v := raw.(type) {
	case string:
		text = v
	case []byte:
		if binary {
			if len(v) != uuidBytes {
				return nil, invalid
			}
			return v, nil
		}
		text = string(v)
	default:
		return nil, invalid
	}

	if binary {
		// IDs and cursors hold these bytes as base64. That has 24 characters, and the text of a UUID has at least 32.
		if decoded, err := base64.StdEncoding.DecodeString(text); err == nil && len(decoded) == uuidBytes {
			return decoded, nil
		}
	}
	parsed, _, err := uuidutil.ParseString(text)
	if err != nil {
		return nil, invalid
	}
	if binary {
		return uuidutil.ToBytes(parsed), nil
	}
	return text, nil
}
