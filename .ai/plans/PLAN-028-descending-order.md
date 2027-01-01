# PLAN-028: Read pages in descending order from the index

Status: Complete
Owner: Claude
Risk: High (public GraphQL API: the order of rows with equal values, and which cursors are accepted)
Last updated: 2027-01-01 (UTC)

## Objective

A page in descending order, such as `orderBy: [{ createdAt: DESC }]`, reads about as few rows as the same page in ascending order.

## What happens today

`orderBy` needs a fixed order for rows with equal values, so the server adds the missing primary key columns. It always adds them as `ASC`. The query is
then `ORDER BY created_at DESC, id ASC`. TiDB can read an index forwards or backwards, but not both at once, so it reads every row and sorts.

Rows read for a page of 10 from 50,000 rows, with five rows for each value. TiDB v8.5.5 and v8.5.8, without TiKV, gave the same numbers.

| Table | `ASC` today | `DESC` today | `DESC`, key also `DESC` |
|---|---|---|---|
| Signed integer key, index on the sort column | 75 | 50,000 | 75 |
| The same, next page from the middle | 75 | 25,012 | 75 |
| The same, partitioned | 267 | 50,000 | 267 |
| The same, filter on the first column of an index, sort by the second | 75 | 25,011 | 75 |
| Any key, and the index ends with the key columns, in the order of the table's columns | 75 | 50,000 | 75 |
| Multi-column key, sort by its first column | 64 to 75 | 50,000 | 64 to 75 |
| Unsigned, text, binary, multi-column or nonclustered key, index on the sort column only | 50,000 | 50,000 | 50,000 |
| Unique index on the sort column | 50,000 | 50,000 | 50,000 |

- The sort column was an integer, a nullable integer, a `DATETIME` and a text column. The type made no difference.
- `last` with a descending order has the same problem today, because it reads `created_at ASC, id DESC`.
- In the last two rows TiDB doesn't use the index for the order in either direction. This plan doesn't change that. TiDB has fixed it for text and
  multi-column clustered keys ([pingcap/tidb#66644](https://github.com/pingcap/tidb/issues/66644)), on the v8.5 branch since October 2026, after
  v8.5.8. `DESC` should then need this change too. That isn't tested.
- An index can't be declared for the mixed order, because TiDB ignores `DESC` in an index definition.

## Design

In `ParseOrderBy` (`internal/planner/order_by.go`), the added key columns are `DESC` if every clause is `DESC`. Otherwise they stay `ASC`.

| `orderBy` | Added `id` today | After |
|---|---|---|
| none | `ASC` | `ASC` |
| `[{a: ASC}]` | `ASC` | `ASC` |
| `[{a: DESC}]` | `ASC` | `DESC` |
| `[{a: DESC}, {b: DESC}]` | `ASC` | `DESC` |
| `[{a: ASC}, {b: DESC}]`, or the reverse | `ASC` | `ASC` |
| `[{a: DESC}, {databaseId: ASC}]` | not added | not added |

All connections use `ParseOrderBy`: root, one-to-many, many-to-many and edge lists, batched or not. The page condition, `before`, `last` and the cursor
already follow the directions, so nothing else changes. Vector search has its own order and stays as it is.

Mixed directions stay as they are because neither direction lets TiDB use the index, also with a filter on the first column (measured).

### What clients can notice

This only concerns orders where every clause is `DESC` and some of the key columns aren't named. Others don't change.

- **Rows with equal values come in the reverse order.** The docs name `ASC` for the added columns, so this is a breaking change.
- **Cursors from before the upgrade are refused,** also if no values are equal, with the existing error `invalid after cursor: cursor direction mismatch`.
  Clients restart from the first page. Accepting them would skip or repeat rows with equal values.
- **While old and new servers run together,** each refuses the other's cursors, so a client that restarts can be refused again. Stop the old servers first,
  or keep each client on one version.
- **To keep the old order and cursors,** name the key: `[{createdAt: DESC}, {databaseId: ASC}]`, with `orderByPolicy: ALLOW_NON_PREFIX` if no index starts with
  these columns. Keep the clauses that are there, and add each missing key column in the order of the table's columns, which can differ from the order in the key. Old and new servers treat that the same, so it also works during an upgrade and with a cursor from before.
  It is as slow as today. Columns that can be null and `FLOAT` columns are the exception: 0.15.0 changes their paging too (PLAN-025), so clients restart those lists anyway.
- The schema doesn't change.

## Rejected options

- **The direction of the last clause.** Gives the same for one clause, but also changes mixed orders, for no gain.
- **Only change tables where TiDB gains today.** The order would depend on the type of the key and the TiDB version.
- **Accept old cursors by following their directions.** It keeps the slow query, and adds a second order to support, although clients can already ask for the old order.
- **Leave out the key for a unique index.** It could help the last row of the first table, but changes the cursor and needs care with nulls. Separate.
- **An index hint.** TiDB can't use an index for an order that it doesn't give.

## Steps

1. Unit tests for the table in Design, failing first, then the change.
2. Update the expected order in `TestEnumWithoutLabel`, `TestNullablePaging` and `TestNullablePagingTwoColumns`, which have equal values. In
   `TestNullableCursors`, the old `DESC` cursors stay, and are now refused. Cursors in the new direction are added. After `a` 6, `id` 4 come 3, 2, 1, and after `b` null, `id` 1 comes nothing.
3. New integration tests, see Validation.
4. Docs:
   - `docs/reference/filters.md` and `docs/reference/graphql-schema.md`: the direction of the added columns.
   - `docs/explanation/performance-constraints.md`: for large tables, end the index of a sort column with the primary key columns, in the order of the table's columns, such as
     `KEY (created_at, id)`. An index on the sort column alone is enough if it isn't unique and the key is one signed integer column and clustered. Keep a unique index that
     the data needs, and add the other one next to it.
   - `docs/how-to/upgrade.md`: equal values, old cursors, servers of both versions, and how to keep the old order.

## Validation

- **Unit:** each row of the table in Design, multi-column keys with some of their columns named, and a table whose sort column is part of the key. An old
  cursor is refused, for `after` and `before`. With the key named as `ASC`, the SQL is as today and the old cursor is accepted.
- **Integration, on v8.5.5 and v8.5.8:** paging with `first` and `last`, page size 1 and 2, in `ASC`, `DESC` and mixed orders, with equal values and nulls.
  Each row comes once, and `last` gives the same order as `first`. For root, one-to-many, many-to-many and edge lists, with and without batching, where
  the first page is batched and the next isn't. The batched tests have several parents and count statements, so that they can't fall back unnoticed. The
  expected order comes from a separate SQL query.
- **Rows read:** `EXPLAIN ANALYZE` of the server's own query for a first page and a page from the middle, `DESC`, signed integer key, a few thousand rows. It
  checks `keep order:true, desc`, no sort, and a scan of at most a few hundred rows, because a plan without a sort can still read half the index. It
  doesn't check times.
- **Broken on purpose:** always `ASC`, always `DESC`, and the last clause's direction. A test must notice each.
- The full suite, race tests and lint. Compare complete schemas with `main`: no change.

A prototype of the change passes the unit tests and the integration suite on both versions, except for the four tests in step 2, which fail only on the order of
rows with equal values.

## Release

`perf!: read pages in descending order from the index`, with a `BREAKING CHANGE` note on equal values and cursors. By the rules of this repository, a change that
breaks an existing client needs the `!`. It goes into 0.15.0, which already has a breaking change, so the 0.15.0 release PR stays open until this is merged. A
`Release-As: 0.15.0` line in the squash message keeps release-please from going to 1.0.0.

## Decisions

1. Rows with equal values change order, and old cursors for descending lists are refused, unless the client names the key. Accepted.
2. Breaking title. Released in 0.15.0 instead of the suggested 0.16.0.

## Reviews

- 2027-01-01, Codex, read-only, plan review of SHA-256 `d3fd45bd`: changes requested, same design. All accepted:
  - P1: this is a breaking change. Title and release changed.
  - P1: servers of both versions refuse each other's cursors. Guidance added. Naming the key avoids it.
  - P2: the plan check could pass while reading half the index. It now limits the rows read.
  - P2: old cursors stay in the tests as refused, and the batched tests must really batch.
  - P2: the index advice left out unique indexes.
- 2027-01-01, Codex, read-only, second plan review of SHA-256 `27d5efbd`: both P1s resolved, and the way to keep the old order confirmed in the code. Two P2s,
  both fixed: the expected results of the new cursors in the tests, and the index advice only holds for a clustered key. The design didn't change.
- 2027-01-01, Codex, read-only, code review 1 of `d57b503`: changes requested, no fault in the order itself. All accepted:
  - P1: the way to keep old cursors didn't say that it can't help with columns that can be null or `FLOAT`, which 0.15.0 also changes. Docs and release note fixed.
  - P1: the server adds key columns in the order of the table's columns, not of the key, so the advice was wrong for some keys. Docs and plan fixed, test added.
  - P2: the test on rows read now declares a clustered key, and checks the keys read where TiKV reports them.
  - P2: the batched test now checks the size of each page.
  - P3: the upgrade guide now names the exact condition.
- 2027-01-01, Codex, read-only, code review 2 of `0e4b2f6`: all findings resolved, ready for approval of the push. One P3 on the wording of the Outcome, fixed.

## Approval

- 2027-01-01, Ben approved file SHA-256 `acb62e5bcfdf` in the Claude Code session, with the release changed from 0.16.0 to 0.15.0. Ben wrote "plan-016", in
  answer to the question whether to approve PLAN-028. PLAN-016 was already complete, and Ben confirmed PLAN-028 by name
  before the push.
  The design is as approved. Since then the release, the records, and the two corrections from code review 1 changed.

## Outcome

The added key columns are `DESC` if every clause is `DESC`, as designed.

- Unit, race and lint pass. Each of the three deliberate breaks fails unit and integration tests.
- Full integration suite: 181 pass, 14 skipped, 0 fail on v8.5.5 and v8.5.8 without TiKV. With TiKV on v8.5.5: 196 pass, none skipped.
- Rows that the scans return: at most 500 of 5,000 for first, middle and last pages in both directions, in index order and without a sort.
- Key `(b, a)` in a table with columns `a, b`, 20,000 rows, both versions: the scans return 64 rows with the index `(num, a, b)`, all rows with `(num, b, a)` or `(num)`.
- Complete schemas with arguments, for the 13 schemas in `tests/fixtures`, on both versions: no change.
