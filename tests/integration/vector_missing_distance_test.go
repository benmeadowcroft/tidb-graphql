//go:build integration
// +build integration

package integration

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/schemarefresh"
	"tidb-graphql/internal/testutil/tidbcloud"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// vectorGapSchema has rows with a usable vector (1, 3, 5, 8, 9), an all-zero one (4), huge ones (6, 7), and 31 rows without one (2 and
// 100 to 129). The L2 distances to [3,0] and [0,0] have no rounding, so all storage engines compute the same ones.
func vectorGapSchema(t *testing.T, interpolate bool) storedKeySchema {
	t.Helper()
	db := tidbcloud.NewTestDB(t)
	if _, err := db.DB.Exec("CREATE TABLE docs (id INT PRIMARY KEY, tag INT, embedding VECTOR(2), KEY (tag))"); err != nil {
		if vectorFeatureUnavailable(err) {
			t.Skipf("Skipping vector search test: %v", err)
		}
		require.NoError(t, err)
	}
	rows := []string{
		"(1,1,'[3,0]')", "(2,1,NULL)", "(3,3,'[1.5,2]')", "(4,1,'[0,0]')", "(5,1,'[0,4]')",
		"(6,1,'[3e38,0]')", "(7,3,'[0,3e38]')", "(8,3,'[-1,0]')", "(9,3,'[0,4]')",
	}
	for id := 100; id < 130; id++ {
		rows = append(rows, fmt.Sprintf("(%d,2,NULL)", id))
	}
	execStatements(t, db.DB, "INSERT INTO docs VALUES "+strings.Join(rows, ","))

	pool := db.OpenBinaryCollationPool(t, interpolate)
	s := buildStoredKeySchema(t, db, func(cfg *schemarefresh.BuildSchemaConfig) {
		cfg.VectorMaxTopK = 100
		cfg.Queryer, cfg.Executor = pool, dbexec.NewStandardExecutor(pool)
	})
	s.executor = &countingExecutor{StandardExecutor: dbexec.NewStandardExecutor(pool)}
	return s
}

// vectorRows runs a search and returns its rows as "id=distance", with two decimals because COSINE depends on the storage engine, and the cursor for the next page, if there is one.
func (s storedKeySchema) vectorRows(t *testing.T, args string) ([]string, string) {
	t.Helper()
	data, errs := s.do(t.Context(), "{ s: searchDocsByEmbeddingVector("+args+") { edges { distance node { databaseId } } pageInfo { hasNextPage endCursor } } }")
	require.Empty(t, errs, args)
	require.NotEmpty(t, data, "%s: the response can't be written as JSON", args)
	var response struct {
		S struct {
			Edges []struct {
				Distance float64
				Node     struct{ DatabaseID int }
			}
			PageInfo struct {
				HasNextPage bool
				EndCursor   string
			}
		}
	}
	require.NoError(t, json.Unmarshal([]byte(data), &response))
	rows := []string{}
	for _, edge := range response.S.Edges {
		distance := math.Round(edge.Distance*100) / 100
		if distance == 0 {
			distance = 0 // not -0
		}
		rows = append(rows, fmt.Sprintf("%d=%g", edge.Node.DatabaseID, distance))
	}
	if !response.S.PageInfo.HasNextPage {
		return rows, ""
	}
	return rows, response.S.PageInfo.EndCursor
}

func TestVectorSearchWithoutDistance(t *testing.T) {
	requireIntegrationEnv(t)
	for _, interpolate := range []bool{true, false} {
		t.Run(fmt.Sprintf("interpolate=%t", interpolate), func(t *testing.T) {
			s := vectorGapSchema(t, interpolate)
			for _, tc := range []struct {
				name, args string
				want       []string
			}{
				{"cosine", "metric: COSINE, vector: [3, 0]", []string{"1=0", "3=0.4", "5=1", "7=1", "9=1", "8=2"}},
				{"l2", "metric: L2, vector: [3, 0]", []string{"1=0", "3=2.5", "4=3", "8=4", "5=5", "9=5"}},
				{"cosine with where", "metric: COSINE, vector: [3, 0], where: {tag: {eq: 1}}", []string{"1=0", "5=1"}},
				{"l2 with where", "metric: L2, vector: [3, 0], where: {tag: {eq: 1}}", []string{"1=0", "4=3", "5=5"}},
				{"cosine with OR", "metric: COSINE, vector: [3, 0], where: {OR: [{databaseId: {eq: 1}}, {databaseId: {in: [2, 4, 8]}}]}", []string{"1=0", "8=2"}},
				{"cosine for zeros with OR", "metric: COSINE, vector: [0, 0], where: {OR: [{databaseId: {eq: 1}}, {databaseId: {eq: 8}}]}", []string{}},
				{"cosine with only unusable rows", "metric: COSINE, vector: [3, 0], where: {databaseId: {in: [2, 4, 6]}}", []string{}},
				{"l2 with only unusable rows", "metric: L2, vector: [3, 0], where: {databaseId: {in: [2, 6, 7]}}", []string{}},
				{"cosine for zeros", "metric: COSINE, vector: [0, 0]", []string{}},
				{"cosine for zeros in 32 bits", "metric: COSINE, vector: [1e-46, -0.0]", []string{}},
				{"l2 for zeros", "metric: L2, vector: [0, 0]", []string{"4=0", "8=1", "3=2.5", "1=3", "5=4", "9=4"}},
				{"l2 for a huge vector", "metric: L2, vector: [3e38, 0]", []string{"6=0"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rows, next := s.vectorRows(t, tc.args)
					assert.Equal(t, tc.want, rows)
					assert.Empty(t, next, "hasNextPage")

					paged, after := []string{}, ""
					for range 10 {
						rows, next := s.vectorRows(t, tc.args+", first: 1"+after)
						paged = append(paged, rows...)
						if next == "" {
							break
						}
						after = fmt.Sprintf(", after: %q", next)
					}
					if strings.Contains(tc.args, "L2") {
						assert.Equal(t, tc.want, paged, "in pages of one")
					} else {
						// COSINE distances depend on the storage engine, so only check that no other row appears.
						assert.Subset(t, tc.want, paged, "in pages of one")
					}
				})
			}

			t.Run("cosine for a huge vector", func(t *testing.T) {
				// Which distances overflow depends on the storage engine, so only the absence of an error is certain.
				s.vectorRows(t, "metric: COSINE, vector: [3e38, 0]")
			})
			t.Run("nodes only", func(t *testing.T) {
				s.want(t, "{ searchDocsByEmbeddingVector(metric: COSINE, vector: [3, 0], first: 3) { nodes { databaseId } } }",
					`{"searchDocsByEmbeddingVector": {"nodes": [{"databaseId": 1}, {"databaseId": 3}, {"databaseId": 5}]}}`)
				s.want(t, "{ searchDocsByEmbeddingVector(metric: L2, vector: [3, 0], first: 3) { nodes { databaseId } } }",
					`{"searchDocsByEmbeddingVector": {"nodes": [{"databaseId": 1}, {"databaseId": 3}, {"databaseId": 4}]}}`)
			})
			t.Run("cursor from before this change", func(t *testing.T) {
				rows, _ := s.vectorRows(t, "metric: L2, vector: [3, 0], after: \"eyJ2IjoyLCJ0IjoiRG9jcyIsImsiOiJ2ZWN0b3I6RG9jczplbWJlZGRpbmc6dmVjdG9yOmwyX2RhdGFiYXNlSWQiLCJkIjpbIkFTQyIsIkFTQyJdLCJ2YWxzIjpbIjMiLCIzIl19\"")
				assert.Equal(t, []string{"4=3", "8=4", "5=5", "9=5"}, rows)
			})
			t.Run("row created without a vector", func(t *testing.T) {
				s.mutate(t, "mutation { createDoc(input: {databaseId: 200, tag: 4}) { __typename } }", "CreateDocSuccess")
				rows, _ := s.vectorRows(t, "metric: COSINE, vector: [3, 0], first: 2")
				assert.Equal(t, []string{"1=0", "3=0.4"}, rows)
			})
		})
	}
}
