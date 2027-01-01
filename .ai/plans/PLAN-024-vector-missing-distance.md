# PLAN-024: Vector search: rows without a distance

Status: Complete
Owner: Claude
Risk: High (public GraphQL API: which rows a vector search returns)
Last updated: 2026-12-31 (UTC)

## Objective

A vector search works when the table has rows without a usable vector. It leaves those rows out.

## Scope

- Included: the SQL of vector search, for `COSINE` and `L2`, with `vector` and `queryText`, on every page.
- Excluded:
  - The accuracy of paging, which stays as it is. The docs will suggest a larger `first` for exact results.
  - Using the vector index. On v8.5.8, TiDB scans the table for the SQL of today and for the new SQL.
  - Columns declared as `VECTOR` without a dimension. If the rows have vectors of different lengths, TiDB refuses to compare them, and the search fails, as today. Such a column can't have a vector index, so it is searchable only if `vector_require_index` is off.
  - A `vector` with a value that is too large for a 32-bit float, such as `1e39`. TiKV gives an error, as today.

## What happens today

Run on the code that is now `2fb12e4`: TiDB v8.5.5 and v8.5.8, and v8.5.8 with TiFlash.

| Row or search | `COSINE` | `L2` |
|---|---|---|
| A row whose vector is null | Search fails | Search fails |
| A row whose vector is all zeros | Search fails | Right |
| A row with values near the 32-bit limit, such as `3e38` | Search can fail | Response can't be written as JSON, with prepared statements |
| A search for an all-zero vector | Search fails | Right |

The error is `invalid distance value type <nil>`, and the rest of the request is lost too. A null distance sorts first, so the row is on the first page. An infinite one sorts last. A nullable vector column is ordinary: the vector is often added after the row.

## Design

All in `buildVectorConnectionSQL` in `internal/planner/search_vector_connection.go`. The query keeps its shape and gets two conditions:

```sql
SELECT … FROM (
  SELECT …, VEC_COSINE_DISTANCE(`embedding`, ?) AS `__vector_distance` FROM `docs`
  WHERE <where> AND VEC_L2_NORM(`embedding`) > 0          -- COSINE only
) AS `vector_ranked`
WHERE `__vector_distance` < 1e308 AND <cursor>
ORDER BY `__vector_distance`, `id` LIMIT <first + 1>
```

1. **Only rows with a finite distance.** `< 1e308` is false for infinity and not true for null.
2. **With `COSINE`, only rows whose vector has a length.** TiFlash needs it: it gives an all-zero vector a cosine distance of 1, so the condition above keeps the row, although TiDB then shows the distance as null. `IS NOT NULL`, which the TiDB docs suggest, has the same problem there. (Corrected with PLAN-025. This used to say that TiFlash keeps such a row whatever the distance is compared with.)
3. **A `COSINE` search for an all-zero `vector` finds nothing.** No row has a distance to it, so the inner query gets `FALSE`. A value that is zero as a 32-bit float counts as zero, because that is how TiDB stores it. This is decided while the input is read, not by decoding the JSON again.

Cursors keep their format and meaning, so old ones still work. There is no new limit on paging. The new conditions have no values from the request, and names are quoted.

**Cost.** The same rows are read as today, and the storage engine applies the conditions, but it computes more for each row. Median times for the first page, with 5,000 rows of 768 dimensions and a new search vector each time:

| | TiKV, key only | TiKV, 11 KB rows | TiFlash, key only | TiFlash, 11 KB rows |
|---|---|---|---|---|
| `COSINE` | 15–16 → 24 ms | 17 → 21 ms | 10–11 → 12–13 ms | no clear change |
| `L2` | 15 → 19 ms | 16 → 18 ms | no clear change | no clear change |

Second pages changed by about the same. Eight `COSINE` searches at once on TiKV took 56 to 57 ms instead of 35 to 40, and 90 to 93 instead of 72 to 77 with 11 KB rows. The extra work is done for every row that is scanned, so it grows with the table, as the search itself does.

**What clients can notice**

- Searches that failed now work, without the rows that have no usable distance.
- An `L2` search no longer returns a row with an infinite distance. That works today if the query doesn't ask for `distance`. On v8.5.8 that takes a distance of about `1.8e19` or more, whether from one value or many, far beyond what embeddings give. Ben has accepted this as an ordinary fix.
- `COSINE` with an all-zero `vector` gives an empty list. That was an error, unless no row matched.

**Known limits**

- On TiFlash, a `COSINE` search for an extremely small vector, such as `[1e-30, 1e-30]`, can still fail if the table has vectors as small, or vectors with huge values.
- An all-zero embedding from `queryText` can't be checked beforehand. It gives an empty list, or the old error on TiFlash.
- TiDB Cloud hasn't been tested.

The PR title is `fix:`, for release 0.14.1.

## Rejected options

- **`IS NOT NULL` on the distance or the column.** Not enough: see point 2.
- **For `L2`, remove only null distances.** One row with huge values would still make a response fail.
- **Skip the rows in Go, after the query.** Pages would come up short, and a page of only such rows would have no cursor to go on from.
- **Return the rows last, with a null distance.** `distance` can't be null in the schema, and the cursor can't hold it.
- **Refuse an all-zero `vector` with `COSINE`.** Such a search is an empty list today when no row matches, so it would be another breaking change.

## Steps

1. Add the failing tests.
2. Change `buildVectorConnectionSQL`.
3. In `docs/reference/graphql-schema.md`, say:
   - which rows a vector search leaves out, and that `COSINE` finds nothing for an all-zero vector, because it has no direction to compare, and that `L2` can find such rows;
   - that the column should be declared with a dimension;
   - that a client that needs exact results should ask for them in one page with a larger `first`, up to `vector_max_top_k`.

## Validation

- **Integration tests,** on v8.5.5 and v8.5.8, with prepared and interpolated parameters. A table with ordinary, null, all-zero and huge vectors gives the expected rows, order and distances, for both metrics, on one page and in pages of one, with `edges` and with only `nodes`. With `where`. With more null rows than a page holds. With only unusable rows. After a row is created through the API without a vector. A search for an all-zero and for a huge vector. A cursor from today resumes at the right row.
- **Unit tests:** the SQL for both metrics and both inputs, with and without a cursor. Which vectors count as all zeros.
- **TiFlash,** by hand on v8.5.8, because the test databases don't have it: the same rows through the server.
- Each new condition is removed once, to see that a test or the TiFlash run fails.
- The other tests pass unedited, and `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version of this design, outside the repository, was run through the server on v8.5.8, with TiKV and with TiFlash. It gave the right rows for the table above, and no unusable row came back on later pages. The existing vector tests passed with TiKV. In SQL, second pages also left out huge vectors on both engines.

Results, on `c931f41`, with the tests as changed in `a25e689` after the code review:

- Before the change, all new integration tests, in their first form, failed on v8.5.5, v8.5.8 and v8.5.8 with TiKV, with the error above. With it, they pass, and so do the existing vector tests. The old cursor in the test came from the code before the change.
- TiFlash v8.5.8: the new tests pass through the server, prepared and interpolated. For `COSINE`, pages of one row are only checked for unusable rows, on every engine.
- Each condition was removed or weakened, one at a time. The unit tests fail each time. In the integration tests, the condition on the distance is needed on every engine. The two for `COSINE` only make a difference on TiFlash.
- `just fmt tidy vet lint test-race` pass, and no other test was edited. `just test-integration-local-full`: 165 passed, none skipped.

## Reviews

- 2026-12-31, Codex, read-only, plan review, commit `0c9e866`, file SHA-256 `f4b714d0…`, base `2fb12e4`: changes required. It would keep the same conditions and the same scope. Findings:
  - P1, fixed: refusing an all-zero vector is a breaking change, because the search succeeds today when no row matches. It is an empty list now.
  - P1, fixed: columns without a dimension, and values too large for 32 bits, weren't covered. Tested, and now excluded explicitly.
  - P2, fixed: the prototype used another limit than the plan, and `IS NOT NULL` isn't enough without TiFlash either. The exact SQL is now tested, and the validation covers huge search vectors and later pages on TiFlash.
- 2026-12-31, Codex, read-only, review of the changes, commit `0d69f82`, file SHA-256 `53f3b4f1…`, base `2fb12e4`: changes required. The earlier findings are dealt with. One P1, for Ben to decide: rows with an infinite `L2` distance are returned today when the query doesn't ask for `distance`, so removing them is a breaking change and needs `fix!:` or his explicit agreement. The plan now says this.
- 2026-12-31, Ben, in the Claude Code session: "I accept the ordinary fix approach." This is about rows with an infinite `L2` distance. He also asked to include a change to paging, so the plan was extended.
- 2026-12-31, Codex, read-only, review of that version, commit `4fb1e82`, file SHA-256 `e178e951…`, base `2fb12e4`: changes required. All findings were about paging.
- 2026-12-31, Ben decided against that change to paging, and it was removed. So the findings of that review no longer apply, and this version needs a new review and approval.
- 2026-12-31, Codex, read-only, full review of this version, commit `41cfd5a`, file SHA-256 `e119c1f4…`, base `2fb12e4`: ready, no P0 or P1. It would choose the same design, and finds the cost acceptable. Findings, all fixed in the text:
  - P2: the plan said too much about what paging guarantees.
  - P2: the size at which `L2` distances become infinite was given for one value, but it is the distance that counts.
  - P3: decide whether a search vector is all zeros while reading it, not by decoding it again.
- 2026-12-31, Ben approved the plan in the Claude Code session, commit `b4bc92f`, file SHA-256 `7f7aca95…`: "I approve PLAN-024 with that addition, start implementing it". The addition is in step 3: the docs say why `COSINE` finds nothing for an all-zero vector, and that `L2` can be used instead.
- 2026-12-31, Codex, read-only, code review of `2fb12e4...50dc553`: ready, no P0 or P1. Two P2 about the tests, both fixed in `a25e689`:
  - The integration tests relied on `COSINE` distances being the same in every storage engine. They now round the distance, and compare pages of one row exactly only for `L2`.
  - The unit tests covered few combinations with a cursor, and not the order of the parameters. They now cover each metric and input, with and without `where` and a cursor.
- 2026-12-31, Codex, read-only, code review of the change since, `50dc553...a25e689`: ready. One P3, fixed in `a3f701b`: the rounding in the test would have hidden a negative distance.
- 2026-12-31, Ben asked for less detail about paging in the docs, this plan and the PR, and for one commit. The commits named in this plan were squashed before they were pushed, so they aren't on GitHub.

## Outcome

Implemented as planned and code reviewed on 2026-12-31. GitHub Releases shows which version includes it.

After `a3f701b`, which only changes how a test rounds, the vector tests and lint were run again. The full suite and the race tests ran on `a25e689`.

Not covered:

- The accuracy of paging, as described in Scope.
- TiDB Cloud wasn't tested, nor `queryText`, which needs it. The unit tests check its SQL.
