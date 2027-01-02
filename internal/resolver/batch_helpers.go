package resolver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/observability"
	"tidb-graphql/internal/planner"

	"github.com/graphql-go/graphql"
)

func seedBatchRows(p graphql.ResolveParams, rows []map[string]interface{}) {
	if len(rows) == 0 {
		return
	}
	state, ok := getBatchState(p.Context)
	if !ok {
		return
	}
	parentKey := parentKeyFromResolve(p)
	for _, row := range rows {
		row[batchParentKeyField] = parentKey
	}
	state.setParentRows(parentKey, rows)
}

// batchKey names a batch by everything that decides what it returns: the group of parents it is for, the relationship,
// the arguments, the columns and the snapshot. A field name is unique within the parents' type, so it identifies the
// relationship. The name is hashed because it contains the parent group's name, which can itself be a batch's name.
func batchKey(p graphql.ResolveParams, parentGroup string, columns []introspection.Column) string {
	names := make([]string, len(columns))
	for i, col := range columns {
		names[i] = col.Name
	}
	sort.Strings(names)
	sum := sha256.Sum256([]byte(encodeCanonicalValue([]interface{}{
		parentGroup, p.Info.FieldName, p.Args, names, snapshotKeyPart(p.Context),
	})))
	return hex.EncodeToString(sum[:])
}

// seedBatchGroup makes one group of all the rows a batch returned, whichever parent they belong to, so that the next
// level is fetched for all of them together. The group has the batch's name.
func seedBatchGroup(state *batchState, key string, connections map[string]map[string]interface{}) {
	parents := make([]string, 0, len(connections))
	for parent := range connections {
		parents = append(parents, parent)
	}
	sort.Strings(parents)

	var group []map[string]interface{}
	for _, parent := range parents {
		nodes, _ := connections[parent]["nodes"].([]map[string]interface{})
		for _, row := range nodes {
			row[batchParentKeyField] = key
		}
		group = append(group, nodes...)
	}
	if len(group) > 0 {
		state.setParentRows(key, group)
	}
}

// shouldBatchConnection reports whether a page can be read for all parents together: the first or last one can, but not
// one that starts at a cursor.
func shouldBatchConnection(args map[string]interface{}) bool {
	return !hasConnectionCursorArg(args, "after") && !hasConnectionCursorArg(args, "before")
}

func hasConnectionCursorArg(args map[string]interface{}, key string) bool {
	if args == nil {
		return false
	}
	raw, ok := args[key]
	if !ok || raw == nil {
		return false
	}
	if str, ok := raw.(string); ok {
		return str != ""
	}
	return true
}

func uniqueParentTuples(rows []map[string]interface{}, keys []string) []planner.ParentTuple {
	if len(keys) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	tuples := make([]planner.ParentTuple, 0, len(rows))
	for _, row := range rows {
		values := make([]interface{}, len(keys))
		missing := false
		for i, key := range keys {
			value := row[key]
			if value == nil {
				missing = true
				break
			}
			values[i] = value
		}
		if missing {
			continue
		}
		tupleKey := tupleKeyFromValues(values)
		if _, ok := seen[tupleKey]; ok {
			continue
		}
		seen[tupleKey] = struct{}{}
		tuples = append(tuples, planner.ParentTuple{Values: values})
	}
	return tuples
}

func groupByField(rows []map[string]interface{}, fieldName string) map[string][]map[string]interface{} {
	grouped := make(map[string][]map[string]interface{})
	for _, row := range rows {
		key := fmt.Sprint(row[fieldName])
		grouped[key] = append(grouped[key], row)
	}
	return grouped
}

// scanRowsWithExtras assigns the last column by ordinal. This private key
// cannot be a GraphQL field, regardless of the SQL alias chosen by the planner.
const positionField = "\x00batchPosition"

func groupByPosition(rows []map[string]any, chunk []planner.ParentTuple) (map[string][]map[string]any, error) {
	grouped := make(map[string][]map[string]any)
	keys := make([]string, len(chunk))
	for i, tuple := range chunk {
		keys[i] = tupleKeyFromValues(tuple.Values)
	}
	for _, row := range rows {
		var pos int64
		switch v := row[positionField].(type) {
		case int64:
			pos = v
		case int:
			pos = int64(v)
		default:
			return nil, fmt.Errorf("invalid batch position")
		}
		if pos < 0 || pos >= int64(len(keys)) {
			return nil, fmt.Errorf("invalid batch position")
		}
		delete(row, positionField)
		key := keys[pos]
		grouped[key] = append(grouped[key], row)
	}
	return grouped, nil
}

func mergeGrouped(target, src map[string][]map[string]interface{}) {
	for key, rows := range src {
		target[key] = append(target[key], rows...)
	}
}

func chunkParentTuples(values []planner.ParentTuple, max int) [][]planner.ParentTuple {
	if len(values) == 0 {
		return nil
	}
	if max <= 0 || len(values) <= max {
		return [][]planner.ParentTuple{values}
	}
	chunks := make([][]planner.ParentTuple, 0, (len(values)+max-1)/max)
	for start := 0; start < len(values); start += max {
		end := start + max
		if end > len(values) {
			end = len(values)
		}
		chunks = append(chunks, values[start:end])
	}
	return chunks
}

func listBatchQueriesSaved(parentCount, chunkCount int) int64 {
	// For list batches, compare per-parent queries to chunked queries (1 per chunk).
	if parentCount <= 0 || chunkCount <= 0 {
		return 0
	}
	if saved := parentCount - chunkCount; saved > 0 {
		return int64(saved)
	}
	return 0
}

func firstGroupedRecordByTuple(grouped map[string][]map[string]interface{}, values []interface{}) map[string]interface{} {
	if grouped == nil {
		return nil
	}
	rows := grouped[tupleKeyFromValues(values)]
	if len(rows) == 0 {
		return nil
	}
	return rows[0]
}

func tupleKeyFromValues(values []interface{}) string {
	return encodeCanonicalValue(values)
}

const batchParentKeyField = "__batch_parent_key"

var batchChunkSize = 1000

const (
	relationOneToMany  = "one_to_many"
	relationManyToOne  = "many_to_one"
	relationManyToMany = "many_to_many"
	relationEdgeList   = "edge_list"
)

func parentKeyFromResolve(p graphql.ResolveParams) string {
	return fmt.Sprintf("%s|%s|%s|%s", responsePathString(p.Info.Path), fieldNameWithAlias(p.Info.FieldASTs), stableArgsKey(p.Args), snapshotKeyPart(p.Context))
}

func parentKeyFromSource(source interface{}) (string, bool) {
	row, ok := source.(map[string]interface{})
	if !ok {
		return "", false
	}
	key, ok := row[batchParentKeyField].(string)
	return key, ok
}

func graphQLMetricsFromContext(ctx context.Context) *observability.GraphQLMetrics {
	return observability.GraphQLMetricsFromContext(ctx)
}
