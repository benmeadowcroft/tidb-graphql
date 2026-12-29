# PLAN-010: Return the right rows for every related field

Status: Complete
Owner: Claude
Risk: High (public GraphQL API behaviour)
Last updated: 2026-12-28 (UTC)

## Objective

Related rows fetched in batches are the same as rows fetched one parent at a time, and each batch still runs one
SQL statement for every 1,000 distinct parent values.

## Problem

Related rows are fetched in a batch for one group of parents and cached for the rest of the request. The cache
keys don't say enough about what was fetched, so a field can be given another field's results:

- **Nested lists.** One-to-many, many-to-many and edge lists leave the parent group out of the key. In the query
  below, only the first region's companies get their users. Every other company gets an empty list, with no
  error.
- **Two links to one table.** To-one fields leave out which relationship it is. If a post has both an `author`
  and an `editor` from `users`, and a query asks for the same columns of each, the second one can come back as
  `null`.

```graphql
{ regions { nodes { companies { nodes { users { nodes { name } } } } } } }
```

**Reproduced** on TiDB v8.5.5. With 5 regions of 4 companies, 16 of the 20 nested lists were wrongly empty, for
all three relationship types. Four levels, `edges`, and lists reached through aliases were wrong too. The nested
lists and to-one keys have been like this since at least v0.10.0.

## Scope

- Included: the cache keys, the grouping of parents, and what happens to a batch that fails, for all four
  relationship types.
- Excluded: batching below to-one fields, `totalCount` and `aggregate`, which still run once per parent, and a
  limit on SQL statements. These belong in a later batching plan.

This is built first of the plans released together (see Release in PLAN-004).

## Design

1. **Name the batch in full.** Every key has the parent group, the relationship's field name, the arguments, the
   columns and the `@asOf` time. One function builds it for all four types. A field name is unique within a
   parent type, so it identifies the relationship, whichever tables and columns it uses.
2. **Make one group of everything a batch returns.** When companies are fetched for all regions at once, they
   become a single group. Their users are then fetched together. Today each region's companies are a group of
   their own.
3. **One result for each batch.** If any of its statements fails, nothing from the batch is kept, and every
   parent in the group gets the same error for the rest of the request. The underlying error is kept, so that
   each field reports its own path. A batch that is skipped still falls back to one query per parent, as now.
   The next request starts afresh.

Statements run on TiDB, from a prototype:

| Query | Not batched | Today (wrong) | Step 1 only | Steps 1 and 2 |
|---|---|---|---|---|
| 3 levels | 26 | 3 | 7 | 3 |
| 4 levels | 86 | 4 | 27 | 4 |
| 3 levels, then a to-one field | 86 | 7 | 27 | 4 |
| 3 levels, reached by two aliases | 27 | 4 | 9 | 6 |

With step 1 only, statements grow with the number of parents, so a deep query that is fast today could become
slow. With both, each relationship in the query needs one statement for each 1,000 distinct parent values.
Different arguments or columns need their own.

The group is named after the batch that fetched it. Only rows that will be returned join it, not the extra row
fetched to see whether there is another page. They are marked once, before the results are cached, and reading
the cache never changes the marks. Each parent still gets its own list. Two root fields always have separate
groups.

**Release.** Changelog entry: `fix: return the right rows for every related field`.

## Rejected options

- **Step 1 only.** Smaller, and correct, but slower for deep queries as the table shows.
- **Put the tables and columns in the key** instead of the field name. It needs the database, both tables and
  every column pair, and is easy to get wrong again.
- **Fetch only the parents missing from the cache.** Keeps one shared cache, but still runs a statement per
  group.
- **Stop batching nested lists.** Correct, but runs a statement for every parent.

## Steps

1. Add integration and unit tests that fail today, for each problem above.
2. Build every key in one function.
3. Group everything a batch returns.
4. Keep one result for each batch, including a failure.
5. Update `docs/explanation/resolver-batching.md`.

## Validation

- **Same as without batching.** On a real TiDB, each query gives the same response with and without batching.
  Covers the three list types, three and four levels, `nodes` and `edges`, aliases with different arguments and
  columns, parents shared by two groups, parents with no rows, filters, ordering, different page sizes, and
  composite keys where supported.
- **Relationships.** Two links to one table, and two databases with tables of the same name, each return their
  own rows.
- **Statements.** The counts in the last column of the table don't increase. The test fails if they do.
- **Groups.** The next level isn't fetched for rows beyond the page. A repeated value is looked up once and
  appears everywhere it should. 2,500 distinct parent values give complete results in three statements, and all
  of those rows join one group. Reading a cached list leaves its marks unchanged.
- **Failures.** When the last of three statements fails, every parent gets an error on its own path and no
  statement runs twice. The next request tries again. Skipped batches still fall back, a cancelled request runs
  nothing more, and mutations keep using their transaction.
- **Memory.** Allocations for a deep query are compared for step 1 and for both steps, and recorded.
- **`@asOf`.** Two times in one query stay separate. `TestAsOf*` is run with `-count=1` against TiKV/PD, passing
  and not skipped.
- Existing resolver tests pass unchanged, and the schema snapshots don't change.
- `just fmt tidy vet lint test-race` and `just test-integration-local` pass.

## Reviews

- 2026-12-28, Codex, read-only, plan review pass 1, file SHA-256 `1c4504d1…`, base `fafaa02`: keep the design,
  revise before approval. It proposed the same design before reading the plan. Three P1 and two P2 findings, all
  accepted. P1: the release order (now one release), keys that don't identify the relationship (confirmed on
  TiDB), and how failures are handled (now included). P2: the promise about statements was too broad, and tests
  should check groups directly.
- 2026-12-28, Codex, read-only, pass 2 on the changes, file SHA-256 `43b9f5bd…`: revise before approval. It
  agreed with the design and the grouped release. Two P1 findings, about what the plan says publicly and
  recording the release decision, and three P2 about clearer promises and tests. All accepted.
- 2026-12-28, Ben approved the plan in the Claude Code session, file SHA-256 `247162ab…`, base `fafaa02`.
- 2026-12-28, Codex, read-only, code review of `fafaa02..acb17f1`: changes requested. One P1, two P2 and one P3
  finding, all accepted. P1: a row that no parent can read could join a group. P2: check for cancellation before each
  statement, and test each parent's own rows and unchanged marks. P3: the docs now say that only lists form groups.
- 2026-12-28, Codex, read-only, code review of `acb17f1..8a96c01` (the fixes): ready. All four findings resolved and no
  new ones.

## Outcome

Built and validated locally on 2026-12-28. To be released with PLAN-004, 008, 009 and 011.

- **Same as without batching:** 20 kinds of query give the same response on TiDB v8.5.5 with and without batching. All
  18 written before the change failed on the old code. The two-database case also failed before and passes now.
- **Statements:** the counts match the last column of the table (3, 4, 4 and 6), and the tests fail if they rise.
- **Groups and failures:** unit tests cover each of the four relationship types with 2,500 parents.
- **Memory:** a query returning 24,000 nested rows allocates 179 MB with both steps and 180 MB with step 1 only, in 11
  statements rather than 422 (fake database).
- **`@asOf`:** all 8 `TestAsOf*` tests passed against TiKV and PD v8.5.5, and none skipped.
- `just fmt tidy vet lint test-race` passes. `just test-integration-local`: 113 passed and the 8 `@asOf` tests skipped, as in CI.
- Composite keys are covered for many-to-many lists and edge lists.
