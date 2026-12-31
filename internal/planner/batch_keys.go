package planner

import (
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/sqlutil"
)

// BatchInput describes one chunk in the source table's local key order.
type BatchInput struct {
	Source       introspection.Table
	LocalColumns []string
	Tuples       []ParentTuple
}

var (
	integerKey = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)(?:\(([0-9]{1,3})\))?(?: (unsigned|signed))?( zerofill)?$`)
	decimalKey = regexp.MustCompile(`^decimal\(([0-9]{1,2}),([0-9]{1,2})\)(?: (unsigned|signed))?( zerofill)?$`)
	errKeyType = errors.New("invalid relationship key metadata")
)

// A UNION may promote mixed types to floating point. Give every branch the
// same exact type, using only fixed SQL tokens and range-checked numbers.
func keyCast(col introspection.Column) (string, error) {
	typ := strings.ToLower(col.DataType)
	decl := strings.ToLower(col.ColumnType)
	switch typ {
	case "tinyint", "smallint", "mediumint", "int", "bigint":
		m := integerKey.FindStringSubmatch(decl)
		if m == nil || m[1] != typ || (m[3] == "signed" && m[4] != "") {
			return "", errKeyType
		}
		if m[2] != "" {
			width, _ := strconv.Atoi(m[2])
			if width < 1 || width > 255 {
				return "", errKeyType
			}
		}
		if m[3] == "unsigned" || m[4] != "" {
			return "UNSIGNED", nil
		}
		return "SIGNED", nil
	case "decimal":
		m := decimalKey.FindStringSubmatch(decl)
		if m == nil || (m[3] == "signed" && m[4] != "") {
			return "", errKeyType
		}
		p, _ := strconv.Atoi(m[1])
		s, _ := strconv.Atoi(m[2])
		if p < 1 || p > 65 || s > 30 || s > p {
			return "", errKeyType
		}
		return fmt.Sprintf("DECIMAL(%d,%d)", p, s), nil
	case "bit":
		// Compare as a number, not as the text of its bytes.
		return "UNSIGNED", nil
	case "":
		return "", errKeyType
	default:
		// A nonnumeric DataType must not bypass an exact ColumnType.
		if integerKey.MatchString(decl) || decimalKey.MatchString(decl) {
			return "", errKeyType
		}
		return "", nil
	}
}

type positionJoin struct {
	sql                   string
	args                  []any
	alias, position, rank string
}

// Reserve helper names independently of SQL identifier case. All input
// identifiers go through the quoting helpers, generated names are ASCII.
func batchAlias(base string, target, lookup introspection.Table) string {
	used := func(name string) bool {
		for _, table := range []introspection.Table{target, lookup} {
			if strings.EqualFold(table.Name, name) {
				return true
			}
			for _, col := range table.Columns {
				if strings.EqualFold(col.Name, name) {
					return true
				}
			}
		}
		return false
	}
	name := base
	for i := 1; used(name); i++ {
		name = base + strconv.Itoa(i)
	}
	return name
}

// The empty branch carries the lookup column's collation. Each populated
// branch identifies one original input, even when several compare equal.
func (input BatchInput) join(target, lookup introspection.Table, remote []string) (positionJoin, error) {
	if len(remote) == 0 || len(input.LocalColumns) != len(remote) {
		return positionJoin{}, errKeyType
	}
	alias := batchAlias("__keys", target, lookup)
	j := positionJoin{alias: alias, position: batchAlias("__pos", target, lookup), rank: batchAlias("__rn", target, lookup)}
	seed := []string{"-1 AS " + j.position}
	params := make([]string, len(remote))
	matches := make([]string, len(remote))
	for i, name := range remote {
		col, ok := findColumn(input.Source.Columns, input.LocalColumns[i])
		if !ok {
			slog.Error("missing relationship key column", "table", input.Source.Name, "column", input.LocalColumns[i])
			return positionJoin{}, errKeyType
		}
		cast, err := keyCast(col)
		if err != nil {
			slog.Error("invalid relationship key type", "table", input.Source.Name, "column", col.Name, "data_type", col.DataType, "column_type", col.ColumnType)
			return positionJoin{}, err
		}
		lhs := lookup.SQLFrom() + "." + sqlutil.QuoteIdentifier(name)
		expr := lhs
		params[i] = "?"
		if cast != "" {
			expr = "CAST(NULL AS " + cast + ")"
			params[i] = "CAST(? AS " + cast + ")"
		}
		key := batchAlias("__key"+strconv.Itoa(i)+"_", target, lookup)
		seed = append(seed, expr+" AS "+key)
		matches[i] = lhs + " = " + alias + "." + key
	}
	var b strings.Builder
	fmt.Fprintf(&b, " INNER JOIN (SELECT %s FROM %s WHERE FALSE", strings.Join(seed, ", "), lookup.SQLFrom())
	row := ", " + strings.Join(params, ", ")
	for i, tuple := range input.Tuples {
		if len(tuple.Values) != len(remote) {
			return positionJoin{}, errors.New("batch key width mismatch")
		}
		fmt.Fprintf(&b, " UNION ALL SELECT %d%s", i, row)
		j.args = append(j.args, tuple.Values...)
	}
	fmt.Fprintf(&b, ") AS %s ON %s", alias, strings.Join(matches, " AND "))
	j.sql = b.String()
	return j, nil
}
