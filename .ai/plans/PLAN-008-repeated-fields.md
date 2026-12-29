# PLAN-008: Return every column when a field is repeated

Status: Complete
Owner: Claude
Risk: High (public GraphQL API behaviour, historical reads and resource limits)
Last updated: 2026-12-28 (UTC)

## Objective

The response has every column and relationship a query asked for, read at the time it asked for, including when
a field is selected more than once, directly or through fragments.

## Problem

GraphQL merges repeated fields. The resolvers plan their SQL from the first copy only, so whatever the other
copies ask for isn't fetched. A nullable column comes back as `null` with no error. A column that can't be null
makes the query fail. Clients that give each component its own fragment write queries like this:

```graphql
{ users { nodes { ...Header ...Body } } }
fragment Header on Users { company { databaseId } }
fragment Body on Users { company { size } }
```

Here `size` is `null` even when the row has a value. The same happens with a repeated root field and a repeated
`aggregate`. Two more cases go wrong without a repeat:

- Columns chosen through a fragment inside `max`, `sum` and similar are missed.
- After a create or update, columns can be missing from the result if the table has a column or relationship
  with the same name as the returned object, such as a `note` column on `notes`. The row itself is saved
  correctly.

## Scope

- Included: every resolver that plans from a field's selections, the functions that collect columns and
  aggregates, the row returned by a mutation, copies of a field with different `@asOf` times, and how `@asOf`
  applies to a namespace.
- Excluded: what the limits count (PLAN-004), and `@asOf` on a field inside a namespace, which stays an error.

This is built after PLAN-010 and PLAN-009, and released with them and PLAN-004. It relies on PLAN-009 rejecting
copies that can run together but have different names or arguments, because merging those would be wrong.

## Design

- **Merge once.** `firstFieldAST` in `internal/resolver/resolver_types.go` returns the first copy. It is
  replaced by a function that returns one field with every copy's selections, in query order. A field that
  appears once is returned as it is. All 16 callers use it, so each gets the fix, except that the `@asOf` check
  looks at the original copies. The merged field has its own list of selections, so the parsed query, which is
  shared, never changes.
- **Name, alias and arguments** come from the first copy. By this point they are known to match.
- **`@asOf` must agree.** One result can't come from two points in time, and merging would add columns read at
  the wrong one. `withSnapshotContext` works out the time for every copy that will run, not just the first. If
  they differ, the field returns an error that suggests an alias, and no statement runs for it. Two ways of
  writing the same instant are equal, and a copy without `@asOf` differs from one with it. Offsets use the
  request's one start time, as now.
- **Namespaces** go through the same check. The resolver for a namespace returns an object that carries the
  agreed time, in the same way that rows carry it to their relationships today. Everything inside then reads at
  that time, including lookups, vector search, relationships, batches, counts and aggregates. `node` is a root
  field, so it is checked directly. Separate aliases of a namespace can use different times.
- **Column and aggregate collection** reads each fragment once per field, since merging makes repeats more
  common. The change was already written and tested for PLAN-007, an abandoned local plan. Columns inside aggregates are
  collected through fragments too.
- **Mutation results** always fetch every column of the row, plus any the parent needs. That is what usually
  happens today by accident. It is one row, looked up by its key.

**Release.** Changelog entry: `fix: return every column when a field is repeated`. A second entry: `fix: apply
@asOf to everything in a namespace`. Different `@asOf` times on copies of a field are now an error, which is a
breaking change.

## Rejected options

- **Pass every copy to the planner.** The planner's functions would all take a list, for the same result.
- **Build one merged tree for the whole query up front.** Limits and resolvers could share it, but resolvers
  would need to find their place in it, and it would repeat work graphql-go already does.
- **Fetch every column always.** Simple, but it gives up column selection for every query.
- **Check `@asOf` before the operation runs.** It would have to work out which copies run, from `@skip`,
  `@include` and variables. graphql-go has already done that when it calls the resolver.
- **Fetch only the requested columns after a mutation.** Saves little for one row, and needs to understand the
  result types.

## Steps

1. Add failing tests for each kind of field below.
2. Add the merging function and the `@asOf` check, and use them everywhere, including for namespaces.
3. Fetch every column after a mutation.
4. Bring over the column and aggregate change from PLAN-007, with its tests.
5. Collect aggregate columns through fragments.
6. Update the `@asOf` docs.

## Validation

- **Same as writing it once.** For each kind of field, a query with repeated copies gives the same response and
  SQL as the same query written with one copy. Covers root collections, `node` and unique lookups, all four
  relationship types, vector search and aggregates, with copies written directly, in inline fragments and in
  nested named fragments.
- **Aggregates.** Columns chosen directly and through fragments, for each operation, with one fragment used
  under two aliases of the same operation.
- **Mutations.** Repeated copies of a create, update or delete run one write, return every value, and roll back
  on failure. A table with a column named after its own type returns every column, checked in the SQL and on
  TiDB.
- **`@asOf`.** Covers equal and different times, the same instant in two time zones, variables, offsets, a copy
  without it, copies left out by `@skip` or `@include` on the field or a fragment around it, and separate
  aliases. The same cases run for root fields and for namespaces, down to vector search, relationships, batches,
  counts and aggregates, and for `node`. When times differ, no statement runs for that field. `TestAsOf*` is run
  with `-count=1` against TiKV/PD, passing and not skipped.
- **Real database.** An integration test runs the example above on TiDB and gets every value.
- **Batching.** Repeated relationship fields still run one batched statement, and PLAN-010's tests pass.
- The parsed query is unchanged after resolving, and tests pass with the race detector.
- Schema snapshots don't change. `just fmt tidy vet lint test-race` and `just test-integration-local` pass.

## Reviews

- 2026-12-28, Codex, read-only, plan review pass 1, file SHA-256 `350d1052…`, base `fafaa02`: revise before
  approval. It proposed the same design before reading the plan. Four P1 and three P2 findings, all accepted.
  P1: PLAN-009 must check arguments first, a batching problem (now PLAN-010), the promise about limits was too
  broad, and rejecting different `@asOf` times is a breaking change. P2: aggregate columns inside fragments
  (confirmed), mutation tests that would pass without the fix, and what counts as the same `@asOf` time.
- 2026-12-28, Codex, read-only, pass 2 on the changes, file SHA-256 `075fb245…`: revise before approval. Three
  P1, one P2 and one P3 findings, all accepted. The `@asOf` check has to come with merging (moved back here from
  PLAN-004), mutations don't always fetch every column (confirmed on TiDB, now included), the release is
  breaking (now one breaking release), the check in PLAN-009 must cover every group of copies that can run
  together (changed there), and an aggregate example that wasn't valid GraphQL.
- 2026-12-28, Codex, read-only, pass 3 on the changes, file SHA-256 `f44229c6…`: revise before approval. One P1
  finding, accepted: the `@asOf` check must cover namespaces (now included).
- 2026-12-28, Codex, read-only, check of the corrections, file SHA-256 `fab4aae5…`: ready for approval. One P2
  finding about wording, fixed.
- 2026-12-28, Ben approved the plan in the Claude Code session, file SHA-256 `cc667a62…`, base `fafaa02`.
- 2026-12-28, Codex, read-only, code review of `16784e7..edc8bd3`: ready. Three P2 and one P3 findings, all fixed: the
  tests now check the SQL of a mutation's result, a failed read after a write, the SQL for copies in the other order,
  fragments left out in each way, each alias's own time, and values read in a namespace on TiDB. The docs say what an
  error in a namespace does to the response.

## Outcome

Built and validated locally on 2026-12-28. To be released with PLAN-004, 009, 010 and 011.

- **Same as writing it once:** 20 kinds of field, each split between copies in six ways, give the same response and SQL
  as one copy. Without the change, all 20 kinds fail.
- **Aggregates, mutations and `@asOf`:** tested as listed above. The mutation and namespace tests fail without the change.
- **Real database:** the example above, a repeated list, root field and aggregate, and a table with a column named after
  its own type return every value on TiDB. The repeated relationships run one batched statement.
- **`@asOf`:** all 9 `TestAsOf*` tests passed against TiKV and PD v8.5.5, and none skipped. One is new, and checks a
  namespace at two times in one query.
- **Cost:** merging adds a few milliseconds to a query with 2,000 copies of a field below 100 rows.
- **Different from the plan:** a namespace has its own small resolver, which uses the same `@asOf` check as root fields.
- `just fmt tidy vet lint test-race` passes. `just test-integration-local`: 115 passed and the 9 `@asOf` tests
  skipped, as in CI.
