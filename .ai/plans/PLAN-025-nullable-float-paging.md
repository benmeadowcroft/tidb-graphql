# PLAN-025: Paging by nullable and `FLOAT` columns

Status: Draft
Owner: Claude
Risk: High (public GraphQL API: cursors, IDs and which rows a page returns; the SQL condition for a page)
Last updated: 2026-12-31 (UTC)

## Objective

Paging by a nullable column or a `FLOAT` column returns each row once, in both directions. A row with a `FLOAT` key can be created, and found, updated, deleted and connected by its `id`.

## Scope

- Included:
  - The cursor and the page condition for every connection: root, one-to-many, many-to-many and edge lists.
  - Reading and writing `FLOAT` keys in IDs, cursors and creates.
  - A correction to a comment and to PLAN-024, asked for by Ben: see step 5.
- Excluded:
  - Paging by `SET` columns, and IDs with a `SET` key. That needs another design.
  - Filters on `FLOAT` columns, which keep following SQL.
  - Where nulls sort. They stay first ascending and last descending, as in TiDB.

## What happens today

Run on `0c7cfd8` with TiDB v8.5.5 and v8.5.8, with prepared and interpolated parameters.

| Case | Result |
|---|---|
| Nullable column, ascending, page after a row with null | An error for most types. For text, `DECIMAL` and `ENUM`, the other rows with null are skipped, with no error. For `TIME`, paging stops |
| Nullable column, descending | Rows with null are never returned, with no error |
| `FLOAT` column, a value such as 0.1 | The row repeats forever in one direction, or rows are skipped in the other |
| `FLOAT` key such as 0.1 | Its `id` finds nothing. An update by it changes nothing and says it succeeded. A create fails and is rolled back |

There are two causes:

- The cursor writes null as the text `<nil>`, and the condition compares with `<`, `>` and `=`, which are never true for null.
- A `FLOAT` is stored in 32 bits and compared in 64. 0.1 as 32 bits isn't 0.1 as 64 bits.

## Design

**1. The cursor holds a null as JSON null.** In `internal/cursor/cursor.go`, `vals` can hold `null` next to text, for example `"vals":[null,"7"]`. A cursor without nulls doesn't change by a byte. A null for a column that can't be null is refused, and so is any null in a vector search cursor.

**2. The page condition knows about nulls.** In `internal/planner/connection.go`, the condition stays a list of alternatives, one for each `orderBy` column. For a column `c` whose value in the cursor is `v`:

| | Rows after `v` | Rows after null | Rows with the same value |
|---|---|---|---|
| Ascending | `c > ?` | `c IS NOT NULL` | `c = ?`, or `c IS NULL` |
| Descending | `c < ?`, and `c IS NULL` as another alternative if the column is nullable | none | the same |

`before` reverses the directions, as today. For a cursor without nulls, the SQL only changes for a descending nullable column. To know which columns are nullable, `BuildSeekCondition` takes columns instead of names. Values stay parameters, and names stay quoted.

**3. A `FLOAT` value is rounded to 32 bits** in three places: when it is read from an ID or cursor, when a create looks up its new row, and when an ID is written. The last keeps the ID the same as the row's own, such as `0.12345679`, and not the longer 64-bit form. `DOUBLE` doesn't change.

**Cost,** measured on v8.5.8 with TiKV, for pages of 25 from 50,000 rows of which 10,000 are null. When all columns go in the same direction, a page reads 26 index entries, before and after the change, also after a null. When they don't, such as `c DESC` with the key ascending, today's page reads the rest of the index: 20,000 entries in this case, and 30,000 with the 10,000 null rows that were missing.

**What clients can notice**

- Descending lists have more pages, because rows with null are there now.
- Cursors and IDs that work today keep working, and keep their text.
- An old cursor from a row with null does what it does today: an error, or for text columns the wrong place. It can't be told apart from the text `<nil>`. Paging has to restart from the first page.

**Known limits**

- TiDB sends a `FLOAT` of 1e15 or more, or below 1e-15, with only 6 digits. If it has more, paging and IDs are as wrong as today.
- Whether a column is nullable comes from the schema snapshot. After an `ALTER TABLE`, descending pages can miss nulls until the next refresh.

The PR title is `fix:`, for release 0.14.1.

## Rejected options

- **Replace null with a value,** such as `COALESCE(c, …)`. No value is free in every type, and the index can't be used.
- **Sort by `c IS NULL` first.** It would change where nulls sort, or add a sort column that has no index.
- **Use `<=>` for equal values.** Shorter, but the greater and smaller cases still need to know about null, so it saves nothing.
- **A separate list of null positions in the cursor.** Two fields that can disagree, for no gain.
- **Read the text `<nil>` as null for types that can't hold it.** It would save some old cursors, but adds a rule that has to stay.
- **Select `FLOAT` columns as `DOUBLE`.** It would remove the 6-digit limit, but changes the SQL and the values shown for every query.
- **Refuse `orderBy` on nullable columns.** It would break first pages that work today.

## Steps

1. Add the failing tests.
2. Points 1 and 2.
3. Point 3.
4. In `docs/reference/graphql-schema.md`, say where nulls sort, that paging should restart from the first page after the upgrade if it was ordered by a nullable or `FLOAT` column, and the limit for very large and very small `FLOAT` values.
5. Correct what is said about TiFlash and all-zero vectors, in the comment in `buildVectorConnectionSQL` and in point 2 of PLAN-024. TiFlash gives such a vector a `COSINE` distance of 1. It doesn't treat it as matching every condition. The SQL is right and doesn't change.

## Validation

- **Integration tests,** on v8.5.5 and v8.5.8, with prepared and interpolated parameters:
  - Each row once and in the order of the same SQL without paging, for each supported type except `SET`, nullable, with more nulls than a page holds. Ascending and descending, forward and backward, in pages of 1, 2 and 3.
  - Two nullable columns, in all four combinations of direction, in a root, one-to-many, many-to-many and edge list.
  - `FLOAT`, `FLOAT(7,4)` and `FLOAT UNSIGNED` keys: paging, and create, find, update, connect and delete by `id`. The `id` in each answer is the row's own.
  - Fixed cursors and IDs from today, without nulls, still work and are still what the server gives. A null for a column that can't be null is refused.
- **Unit tests:** the condition for each cell of the table in point 2, with and without a table name, and the order of the parameters. Cursors with nulls, there and back.
- **Index:** repeat the measurement above with the final code.
- Deliberate mistakes, one at a time, in each rule of points 1 to 3 make a test fail.
- `TestEnumWithoutLabel` expects today's wrong pages for nulls, so its expected rows change. Unit tests that call the changed functions directly are adapted, with the same expected SQL and values. No other test is edited.
- `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version of this design, outside the repository, got all of the integration cases above right on both versions, except that edge lists weren't tried. In the existing suite, `TestEnumWithoutLabel` failed as expected, and 13 tests that need the full stack were skipped. A few tests about timeouts and shutdown failed while two runs shared this computer, some of them with today's code too, and passed when run again.

## Reviews

None yet.

## Outcome

Not started.
