# PLAN-018: Return the same related rows with and without batching

Status: Complete
Owner: Codex
Risk: High (SQL safety, query limits, public GraphQL behaviour)
Last updated: 2026-12-30 (UTC)

## Objective

A many-to-many list works when the target and linking tables both have a column such as `tag_id`.
When TiDB matches a parent key such as `ann` to a foreign key such as `ANN`, the batch returns that
row to the right parent. A case-sensitive comparison must still keep different keys apart.
Shared names must also work in `totalCount` and aggregates, with batching on or off.

Both problems were reproduced on v0.13.0 with TiDB v8.5.5. The affected batch planner and relationship
resolver are unchanged on v0.14.0 (`9d07d59`). Reconfirm both before changing production code.

## Scope

- Cover existing one-to-many, many-to-one, many-to-many and edge-list batches. Preserve the
  [PLAN-010](PLAN-010-nested-lists.md) budget of one data statement per 1,000 distinct input tuples
  or part thereof per batch. Counts and aggregates remain lazy per parent.
  Leave the unused `PlanRelationshipAggregateBatch` and unrelated IN helpers alone.
- Preserve the existing row scanners, scalar conversions, direct key predicates and bindings,
  including lazy totals. Only the shared-name projection fix changes direct SQL. Correcting
  BIT and boolean-mapped tinyint(1) values lost before batching is separate work.
- Keep the GraphQL schema, cursor format, ordering rules, index checks, role and snapshot selection,
  transaction use and request limits. No new relationship shapes, batching of later pages or CI changes.
  Test namespaced databases. Cross-database junctions are out of scope. The relationship builder
  looks up both ends in the junction's database.
- Intended patch title `fix: match related rows consistently in batched queries`.

## Design

1. **Qualify the target columns.** In `internal/planner/batch_plans.go`, separate the inner projection
   from the outer projection. Qualify target selections and window ordering (default primary key,
   explicit order and tie-breakers) inside the join. Outside, select only the derived table's output
   names in scan order. Keep junction keys and target filters qualified. Use the existing quoting
   helpers and database-qualified table references. In `connection.go`, check the shared count and
   aggregate base too. Its joined `SELECT *` can produce duplicate names. Project target columns only
   there, retaining the same joins, filters and multiplicity for both execution paths.
2. **Let TiDB identify each match.** Give each distinct input tuple a zero-based position within
   its chunk. The first branch below returns no rows. It supplies the compared column to the union
   so the join uses its comparison rules in the tested cases. The other branches bind input values.

   ```sql
   JOIN (
     SELECT -1 AS pos, owner_code AS k FROM pets WHERE FALSE
     UNION ALL SELECT 0, ?
     UNION ALL SELECT 1, ?
   ) AS p ON pets.owner_code = p.k
   ```

   Use the child foreign key for one-to-many, target key for many-to-one and junction local key for
   both junction paths. Use the same qualified source in the empty branch. Compare all components
   of composite keys in mapping order. Partition lists by position, rank within each by the original
   order, keep the lookahead and return in position then rank order. Return position as a hidden
   extra column. Generate collision-free aliases (including the helper table, window and extra fields),
   qualify projections and filters in the new join, quote identifiers and bind all data values.
   No extra `IN` predicate.

   **Use this join for every batch**, including all-integer keys. Ben chose one grouping path
   and the measured improvement at 1,000 keys, accepting the extra cost at 100 keys.

   **Keep exact numeric batch inputs precise.** Use the input column from the request's immutable schema
   snapshot. For one-to-many, many-to-many and edge lists take the type from the parent's
   referenced key, even if the junction is hidden. For many-to-one use the source row's foreign
   key. For the integer and decimal types below replace the empty
   branch's column with `CAST(NULL AS T)` and each corresponding parameter with `CAST(? AS T)`.
   This keeps every branch the same type even when the compared column has a different scale.
   Keep the indexed lookup column bare. For every other type, including BIT, binary, floating,
   text, temporal, ENUM and SET, use the bare lookup-column seed and ordinary parameters.
   Bind the values already used by direct lookups. A boolean-mapped tinyint(1) supplies the
   existing boolean to the integer cast. Do not recover raw values or add private row fields.

   Generate T from validated input `ColumnType` metadata only. Accept tinyint, smallint, mediumint,
   int and bigint with optional display width (1–255), and decimal(p,s) with 1 ≤ p ≤ 65 and
   0 ≤ s ≤ min(p,30). Recognize optional signedness and zerofill (zerofill implies unsigned).
   Match complete forms case-insensitively. Emit only SIGNED, UNSIGNED or DECIMAL(p,s) with
   newly formatted integers. Never insert raw metadata into SQL. For missing, malformed or
   conflicting exact numeric input metadata, fail the batch before issuing SQL through the
   existing batch error path. Verify the GraphQL error is generic and omits raw metadata.
   Keep diagnostic details in internal logs. This check applies only to batches.
   Guessing can misgroup rows and per-parent fallback would break
   the statement budget. Check actual introspection forms on both versions and supply realistic
   metadata in fixtures. Stop for review if any supported declaration would fail this check.

3. **Resolve positions before merging chunks.** In `internal/resolver/batch_relationships.go` and the
   shared scan/group helpers, map each position back to its original typed tuple and request cache key.
   Deduplicate identical input tuples only. Two spellings matching one target each get their own
   result. Skip null input keys as today. Strip position and rank before caching. Invalid positions
   fail the whole batch. Keep empty results, errors, cancellation and next-level grouping as in
   PLAN-010. Only visible rows seed the next level. Counts and aggregates bind the original tuple.

## SQL experiments before implementation

2026-12-30, disposable standalone TiDB v8.5.5 and v8.5.8, new collations enabled, Go MySQL driver
with bound parameters. These are SQL probes, not end-to-end GraphQL results.

- Shared `tag_id` and `score` produced error 1054 in window ordering and 1060 wrapping the joined
  wildcard. Qualified selection and ordering returned both rows. Projecting `tags.*` gave count 2
  and sum 30, excluding the junction's scores.
- Crossed column and connection collations `utf8mb4_general_ci`, `utf8mb4_bin` and `utf8mb4_unicode_ci`.
  For keys ann, ANN, bob and absent, the plain union returned 3 matches where direct lookups gave
  11 on both insensitive columns. Adding `IN` did not fix it. The empty first branch and explicit
  `COLLATE` each matched direct lookups in all nine combinations per version. The empty branch
  also passed the nine pairs with driver interpolation, plus binary bytes, a mixed-collation
  composite key and small decimals with different scales.
- **Precision matters.** In a composite key, adjacent DECIMAL(30,3) values ending in .101 and
  .102 with 21 nines before the point, and the largest two unsigned BIGINTs bound as strings,
  each produced four matches instead of two. Casting the bound values to DECIMAL(30,3) and
  UNSIGNED respectively restored the two correct matches on both versions in both driver modes.
- SQL probes also matched direct predicates for YEAR, ENUM, SET, DATE, DATETIME, TIME, TIMESTAMP,
  FLOAT, DOUBLE, BINARY(16) and small positive INT versus BIGINT UNSIGNED values. These used
  simple driver values, without GraphQL conversion. Both BIT(8) queries returned no rows when
  the scanned bytes were rebound as strings. This does not establish a working BIT lookup.
- Median milliseconds of five warm executions after one warmup, including scanning. Analyzed table
  of 100,000 rows with indexed `utf8mb4_general_ci` keys, two rows per key, mixed case between
  inputs and stored keys, per-parent window ordered by ID. Cells give v8.5.5 / v8.5.8.

| Input keys | Existing IN (SQL only) | Empty branch and join | Same join plus IN |
|---|---:|---:|---:|
| Text, 1 | 1.10 / 1.20 | 1.04 / 1.20 | 0.96 / 1.08 |
| Text, 100 | 1.93 / 1.76 | 3.84 / 3.76 | 14.10 / 13.07 |
| Text, 1,000 | 4,106 / 4,010 | 26.86 / 25.29 | 277.89 / 320.28 |
| INT, 1 | 0.96 / 0.90 | 1.06 / 1.23 | — |
| INT, 100 | 1.63 / 1.76 | 3.71 / 3.97 | — |
| INT, 1,000 | 295.34 / 285.83 | 24.42 / 23.49 | — |

The INT fixture used the same distribution, the bare INT seed and SIGNED parameters.
Repeat timings with the final typed seed before shipping.
The join used index range scans at every size. The old query scanned the table at 1,000.
At 100 keys the join cost about 2 ms extra. These measurements do not predict other workloads.
Fixture setup timed out on v8.5.8 during the concurrent trial and again collecting statistics.
Retried separately and verified statistics for all rows before measuring.

### Boundary checks on both versions and in both driver modes

- With identical casts on the empty and populated branches, DECIMAL(65,0) and DECIMAL(65,30)
  matched direct predicates at the limits, in both directions and at equal scales. Both servers
  accepted a foreign key between those scales.
- A string binding of 2^63 unexpectedly matched signed BIGINT maximum in an untyped direct
  predicate. Explicit input casts agreed with the join in both signedness directions, including
  zero, −1 and the limits. Both servers rejected the tested signed BIGINT to unsigned BIGINT
  pairing and INT to BIGINT pairing as foreign keys (3780).
  Relationships are built from foreign keys, so the rejected pairing does not justify changing
  direct predicates. If an introspected relationship allows it, stop and review the mismatch.
- Both servers accepted BIT(8), BIT(64) and tinyint(1) foreign keys. Scans returned BIT bytes.
  The typed UNSIGNED union and direct unsigned bindings matched 0, 1, 255 and the two largest 64-bit values correctly for
  their respective widths. Boolean bindings matched 0 and 1 only. Integer bindings distinguished
  0, 1 and 2. These probes inform separate work on raw keys.

## Rejected options

- Explicit COLLATE worked but requires character set and collation metadata, refresh tracking and
  validated SQL names. The empty branch uses columns already needed for the query.
- Adding IN to the join duplicated bindings and slowed the larger probes without improving access.
- Lowercasing in Go cannot reproduce TiDB's collation, padding or numeric comparisons.
- Choosing the first matching input with a single CASE expression loses other equivalent spellings.
- A separate SELECT per parent with UNION ALL keeps direct comparisons but repeats joins and filters
  up to 1,000 times, increasing planning cost and the number of parameters.
- Disabling batching for text keys introduces a query per parent. Joining back to the parent table
  rereads data and can require extra privileges.

## Steps and validation

1. Extend `TestBatchingMatchesUnbatched` with fixtures for both failures. Verify the generated inverse
   field name. Assert explicit expected rows and no errors as well as parity with batching off.
   Record failing cases, statement counts and baseline timings on v0.14.0 before production edits.
2. Fix shared names separately. Exercise default and explicit indexed ordering, selection, filters,
   counts and numeric aggregates, including a shared non-key name and a qualified database name.
   Assert count 2 and sum 30 independently in both paths. Verify junction scores cannot contribute.
3. Repeat the SQL checks with the generated plans on TiDB v8.5.5 and v8.5.8 with bound parameters.
   Check the derived keys retain the comparison semantics of direct predicates under different
   connection and column collations, including prepared and interpolated parameters. Exercise
   the empty branch with a restricted role and historical reads. Compare EXPLAIN and repeated warm timings on the same indexed
   fixture at 1, 100 and 1,000 parents. Require correct results, no new full scan of a large related
   table for selective lookups and no timeout at the default limit. If coercion, size or planning
   cost makes this unsuitable, stop and review a revised design before proceeding.
4. Cover all four paths, mixed spellings, repeated and null keys, no matches, binary and insensitive
   comparisons, accents, trailing spaces and differing decimal scales where TiDB permits them.
   Use direct lookups as the oracle. Include supported composite keys, nested aliases, cursors,
   `first+1`, lazy totals and aggregates. Check 1,001 distinct tuples across chunks, a failed second
   chunk, cancellation, malformed positions, placeholder order and escaped identifiers. Preserve the
   existing group, error, schema snapshot and statement-count assertions. Convert all four paths'
   fakes from parent IDs to chunk-local positions starting at zero. Use IDs distinct from positions.
   Replace the unmatched-ID fixture with an out-of-range position and assert batch failure without
   orphan rows or partial cache entries. Exercise hidden junction metadata and snapshot refresh.
5. Keep permanent integration regressions for mismatched connection and column collations, exact
   decimals and adjacent unsigned BIGINTs. Assert expected IDs and parity, including direct
   counts and aggregates. For BIT and boolean-mapped tinyint(1), characterize existing direct
   results first (include 0, 1 and 2), then require parity without changing those bindings.
   If any supported batch diverges, stop for review. Exercise real scan values, selected and
   hidden keys, both directions where supported, and invalid metadata errors before SQL in unit tests.
   Check supported temporal, floating, binary/UUID, ENUM and SET keys through resolver conversion.
   Assert the recorded rows or specific pre-existing error independently in each mode, including
   BIT and SET. Two empty results or errors alone do not establish a working lookup.
6. Update [resolver batching](../../docs/explanation/resolver-batching.md). Run `just fmt tidy vet lint`,
   `just test-race`, `just test-integration-local` (only historical reads may skip) and
   `just test-integration-local-full` (all pass, including role and `TestAsOf*` tests, no skips).
   Record versions and results. Require independent code review before merge.

## Local validation on 2026-12-30

- Reproduced on `9d07d59` with TiDB v8.5.5. The four initial GraphQL cases failed in
  0–10 ms each. Shared names produced 1054 in the batch and 1060 in the direct total.
  The child list lost a row (3 direct statements, 2 batched) and the inverse field errored.
- All four relationship shapes now pass with mixed spellings. The shared-name totals return
  count 2 and sum 30. Direct and batched child and inverse lists returned the expected IDs
  with 2 batched statements each. The restricted viewer read nested posts.
- `just fmt tidy vet lint test-race` passed with golangci-lint v2.15.0 after updating the
  HTTP handler's test database to supply column metadata and chunk positions.
- TiDB v8.5.5 standalone passed 134 tests with 10 historical skips. The full TiKV/PD stack
  passed all 144, including 10 historical tests. TiDB v8.5.8 passed focused batching, key
  type, cross-database and restricted-viewer tests. No public schema changes.
- A temporary integration probe exercised generated SQL with 100,000 rows, two per indexed
  key. Repeated separately after stopping an overlapping run that slowed TiKV. Both versions
  used index range scans for INT and case-insensitive text at 1, 100 and 1,000 inputs in
  prepared and interpolated modes. Median prepared timings in ms (v8.5.5 / v8.5.8) were
  1.33 / 1.32, 4.04 / 3.59 and 24.51 / 25.03 for INT and 1.38 / 1.45, 3.84 / 3.73 and
  24.67 / 25.52 for text. Every returned ID and position was checked.
- TiDB v8.5.5 rejected mixed-scale child inserts with error 1452 despite accepting the DDL.
  Tested generated DECIMAL(10,2) inputs against DECIMAL(12,3) lookup rows directly on both
  versions. Adjacent DECIMAL(30,3) and unsigned BIGINT values passed through GraphQL.
- Preserved the observed direct BIT and boolean-mapped tinyint(1) behaviour for 0, 1 and 2.
  Raw-key corrections remain separate. SET is unsupported in batches. On both the baseline
  and the new code the driver rejects a string slice, while the tested direct lookups work.
  The test explicitly checks the pre-existing error in both relationship directions.

## Reviews

- 2026-12-30, independent Codex session, plan SHA-256 `c3c2d8ebda65` on `9d07d59`. Automatic
  approval review blocked the external Claude review, so a fresh session reviewed the draft.
  Agreed with the design subject to the TiDB checks. No P0 or P1. Accepted one P2 and clarified
  how to preserve fixtures returning parent IDs and separately test invalid positions.
- 2026-12-30, Claude Code, plan `c02711140a62`. Accepted P1 on collation after reproducing it.
  Addressed three P2s with integer eligibility, measured IN comparison and explicit aggregate results.
  Clarified the P3 on cross-database junctions in Scope.
- 2026-12-30, Claude Code, plan `63e1babdaeff`. Earlier findings resolved. Requested integer
  timings and wider type coverage (P2), snapshot scope, permanent collation tests and explicit
  aggregate planner scope (P3). Follow-up measurements above. Ben chose one position join for all batches.
  Accepted the three P3s in scope, design and validation.
- 2026-12-30, Claude Code, plan `2380ac104d33`, numeric follow-up. No P0 or P1. Accepted
  three P2s and one P3. Recorded boundary checks, typed every exact numeric branch, specified
  metadata bounds and required positive BIT and tinyint cases with lossless relationship keys.
- 2026-12-30, Claude Code, plan `5ef90effa155`. No P0 or P1. Ben chose to defer raw-key
  corrections, resolving two P2s on scope and row storage. For the third P2, specified a
  metadata error to preserve the query budget. Clarified seed types and BIT evidence (P3).
  Direct casts and additional byte copies were removed, resolving the remaining two P3s.
- 2026-12-30, Claude Code, plan `1d2aec4d42fb`. Agreed with the narrower scope. No P0–P2.
  Accepted four P3s clarifying the foreign-key boundary, independent result assertions,
  metadata error disclosure and the source of each input type.
- 2026-12-30, Ben approved the final draft in this Codex conversation (“Plan is approved”).
  Approved draft SHA-256 `574000483b6cef7621ab18033e6b5a4d58c8f4708812c9094f221fa6f06559e5`.
- 2026-12-30, independent Codex code review of `9d07d59..98307d6`. Used a fresh session
  because the Claude authorization covered plan review only. No P0 or P1. Accepted two P2s
  on conflicting type metadata and coverage of lazy totals for adjacent numeric keys.
- 2026-12-30, same reviewer checked `98307d6..4847c69`. Both P2s resolved, no new findings.
  Separate count and sum queries passed on v8.5.5 and v8.5.8, each using five statements
  with batching off and four with batching on. Formatting, tidy, vet, lint and race tests passed.
  The final v8.5.5 full-stack rerun passed all 144 tests with no skips.
- 2026-12-30, Claude Code reviewed `9d07d59..a19400f`. No P0 or P1. Ben agreed to address
  both P2s and the inexpensive P3 test changes. Commit `bea69df` configures the connection
  collation on every pool connection, checks it before running GraphQL, and tests prepared
  and interpolated parameters. Added coverage for target-only aggregate SQL, qualified filters,
  composite argument order, mixed-case composite keys, binary UUIDs, schema refresh and
  historical reads. Renamed the invalid-position test.
- Accepted two P3 observations without changing runtime behaviour. Batched one-to-many and
  edge-list lazy totals reuse the qualified data filter on their single table. The direct
  key bindings are unchanged. Invalid metadata can produce a diagnostic on successive
  requests. Retained the per-batch log to identify affected tables until metadata is fixed.
- 2026-12-30, Claude Code checked `a19400f..bea69df`. Both P2s and the earlier test findings
  were resolved. Two additional P3s requested interpolated junction and composite queries,
  plus database-qualified tables in filter tests. Claude reviewed `bea69df..80d5fbb` and
  confirmed both fixes with no new findings.
- The v8.5.5 full stack passed 145 tests without skips at `bea69df`. At `80d5fbb`, formatting,
  tidy, vet, lint and race tests passed. The v8.5.5 standalone suite passed 135 with only the
  10 historical skips. All 26 relationship comparisons and 17 key types passed in both
  driver modes on v8.5.5 and v8.5.8, including UUID output and mixed-collation composite keys.
  The final focused v8.5.5 full-stack run passed all five tests (four batching tests and
  `TestAsOfNamespaceQuery`) without skips.

## Outcome

B2 and B3 implemented on the local `fix/relationship-batching` branch. All four relationship
paths use one position join per chunk. Shared names work for lists, counts and aggregates.
No changes to direct key bindings, row conversion, CI or release configuration. Remote CI and
release remain pending.
