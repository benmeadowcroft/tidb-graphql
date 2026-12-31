# PLAN-025: Paging by nullable and `FLOAT` columns

Status: Draft
Owner: Claude
Risk: High (public GraphQL API: cursors, IDs and which rows a page returns; the SQL condition for a page)
Last updated: 2026-12-31 (UTC)

## Objective

Paging by a nullable column or a `FLOAT` column returns each row once, in both directions. A row with a `FLOAT` key can be created, and found, updated, deleted and connected by its `id`. The limits for `FLOAT` are listed below.

## Scope

- Included:
  - The cursor and the page condition for every connection: root, one-to-many, many-to-many and edge lists.
  - Reading and writing `FLOAT` values in IDs and cursors.
  - Creating a row with a key declared as plain `FLOAT`, without decimals. This wasn't in the request. It has the same cause, and approving this plan approves it.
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

**3. A `FLOAT` value is rounded to 32 bits** when it is read from an ID or cursor, and when a create looks up its new row. `DOUBLE` doesn't change.

- **IDs and creates refuse** a key value `v` unless it is 0 or `1e-15 < |v| < 1e15`. This is checked before rounding. TiDB often sends other `FLOAT` values with only 6 digits, so two rows can have the same `id`. Trials without this check could delete the wrong row, or attach nested rows to the wrong parent. With a few values, today's code does both.
  - In a create, the check covers the key of the new row and of each nested row, before that row is written. It also covers a `FLOAT` copied from a parent row into a foreign key, which can refer to a unique column that isn't the parent's key. If one is refused, nothing is saved. A foreign key that the request gives as a plain value isn't checked, because it is stored as given.
- **Cursors round every value,** because a cursor only says where the next page starts.
- **Creates don't round** if the column has declared decimals, such as `FLOAT(9,2)`. TiDB rounds to the decimals first. In a trial without this rule, creating `100000.004` returned the existing row `100000.01`.

An ID is written with the shortest text for 32 bits, such as `0.12345679`, so it is the same as the row's own.

**Cost,** measured on v8.5.8 with TiKV, for pages of 25 from 50,000 rows of which 10,000 are null. When all columns go in the same direction, a page reads 26 index entries, before and after the change, also after a null. When they don't, such as `c DESC` with the key ascending, today's page reads the rest of the index: 20,000 entries in this case, and 30,000 with the 10,000 null rows that were missing.

**What clients can notice**

- Descending lists have more pages, because rows with null are there now.
- Cursors that work today keep working, and so do IDs, except those with a `FLOAT` key outside the range above. IDs and cursors keep their text.
- **For Ben to decide:** nearly all such IDs find nothing today, and nearly all such creates fail with an internal error. Now both get an error that says why: a query error, or an `InputValidationError` from a mutation. The few that work today, for values that are exact in 32 bits such as `1.31072e15`, are refused as well, because they can mean another row. Strictly, that is a breaking change, so `fix!:`. This plan proposes `fix:`, because such keys are very rare and using them isn't safe.
- An old cursor from a row with null does what it does today: an error, or for text columns the wrong place. It can't be told apart from the text `<nil>`. Paging has to restart from the first page.

**Known limits**

- A row whose `FLOAT` key is outside that range is still listed, but can't be created through the API, or found or changed by its `id`.
- Paging by a `FLOAT` outside that range works if the value has at most 6 digits. With more, a page can still repeat or skip rows, as today, and starting again doesn't help.
- Creating a row with a `FLOAT(M,D)` key fails unless the value is exact in 32 bits, as today. Such keys do work in IDs, cursors, updates and deletes.
- The check doesn't see a key that is left out of a nested row and filled in by the database default. If that default is outside the range, the row is saved with an `id` that is refused. No other row is affected.
- Whether a column is nullable comes from the schema snapshot. After an `ALTER TABLE`, descending pages can miss nulls until the next refresh.

The PR title is `fix:`, for release 0.14.1, if Ben agrees with that above.

## Rejected options

- **Replace null with a value,** such as `COALESCE(c, …)`. No value is free in every type, and the index can't be used.
- **Sort by `c IS NULL` first.** It would change where nulls sort, or add a sort column that has no index.
- **Use `<=>` for equal values.** Shorter, but the greater and smaller cases still need to know about null, so it saves nothing.
- **A separate list of null positions in the cursor.** Two fields that can disagree, for no gain.
- **Read the text `<nil>` as null for types that can't hold it.** It would save some old cursors, but adds a rule that has to stay.
- **Select `FLOAT` columns as `DOUBLE`.** It would remove the 6-digit limit, but changes the SQL and the values shown for every query.
- **Allow creates with such a key** when there are no nested rows, or keep the exact value for those. The new row would have an `id` that doesn't work.
- **Leave IDs with such a `FLOAT` as they are,** without rounding. In a composite key, rounding the other `FLOAT` could then make a wrong row match that doesn't match today.
- **Refuse them in cursors too.** Some lists with such values can be paged today.
- **Refuse `orderBy` on nullable columns.** It would break first pages that work today.

## Steps

1. Add the failing tests.
2. Points 1 and 2.
3. Point 3.
4. In `docs/reference/graphql-schema.md`, say where nulls sort, that paging should restart from the first page after the upgrade if it was ordered by a nullable or `FLOAT` column, the range in which a `FLOAT` key works in an `id` and a create, and that paging by values outside it can be inexact.
5. Correct what is said about TiFlash and all-zero vectors, in the comment in `buildVectorConnectionSQL` and in point 2 of PLAN-024. TiFlash gives such a vector a `COSINE` distance of 1. It doesn't treat it as matching every condition. The SQL is right and doesn't change.

## Validation

- **Integration tests,** on v8.5.5 and v8.5.8, with prepared and interpolated parameters:
  - Each row once and in the order of the same SQL without paging, for each supported type except `SET`, nullable, with more nulls than a page holds. Ascending and descending, forward and backward, in pages of 1, 2 and 3.
  - Two nullable columns, in all four combinations of direction, in a root, one-to-many, many-to-many and edge list.
  - `FLOAT`, `FLOAT(7,4)` and `FLOAT UNSIGNED` keys: paging, and find, update, connect and delete by `id`. Create for the two without decimals. The `id` in each answer is the row's own.
  - Pairs of `FLOAT` keys that TiDB sends with the same 6 digits, such as `1.31072e15` and `1.3107203e15`, alone and in a composite key with 0.1, and pairs on each side of both limits: every find and delete by such an `id` is refused, and no row is removed. 0 works. Pairs inside the range that differ in the last digit: a delete removes the right one.
  - Creates with `1.3107203e15` next to `1.31072e15`, alone, with nested rows and with a many-to-many connect: refused, and nothing is saved. The same if only the second nested row has such a key, and if the nested rows refer to a unique `FLOAT` column. With 0.1, 1e14 and 0, the nested rows belong to the new row.
  - Paging with 1e20 and 1e-20.
  - A create with a `FLOAT(9,2)` key next to an existing row, such as `100000.004` and `100000.01`, alone and in a composite key: it never returns the other row.
  - Fixed cursors and IDs from today, without nulls, still work and are still what the server gives. A null for a column that can't be null is refused.
- **Unit tests:** the condition for each cell of the table in point 2, with and without a table name, and the order of the parameters. Cursors with nulls, there and back.
- **Index:** repeat the measurement above with the final code.
- Deliberate mistakes, one at a time, in each rule of points 1 to 3 make a test fail.
- `TestEnumWithoutLabel` expects today's wrong pages for nulls, so its expected rows change. Unit tests that call the changed functions directly are adapted, with the same expected SQL and values. No other test is edited.
- `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version of this design, outside the repository, was run on both versions. Its output was compared by a script or by eye, not asserted:

- Paging was right for each nullable type except `SET`, for two nullable columns in all four kinds of list, and for the `FLOAT` types, also with values such as 1e20 and 1e-20.
- Finding a row by `id` worked for all three `FLOAT` types. Create, update, connect and delete were only tried with plain `FLOAT`.
- The pairs of keys and the creates above behaved as described, with prepared and interpolated parameters.
- The existing suite was run on the last version, one half on each TiDB version. Only `TestEnumWithoutLabel` failed, as expected. 13 tests that need the full stack were skipped.

## Reviews

- 2026-12-31, Codex, read-only, plan review, commit `465e232`, file SHA-256 `7c3d8ef3…`, base `0c7cfd8`: changes required. It would choose the same design, and finds the page condition right for every combination. Findings:
  - P1, fixed: rounding a `FLOAT` that TiDB sends with 6 digits could give another row's key, and a delete could remove that row. Reproduced in the trial. Such values aren't rounded now.
  - P1, fixed: creating rows is extra scope that Ben has to approve, and rounding to 32 bits doesn't cover keys with too many decimals. Both are stated now. Most such creates did work in the trial, but not all.
  - P2, fixed: the plan claimed more than the trial had shown.
- 2026-12-31, Codex, read-only, review of the changes, commit `0e4c9b4`, file SHA-256 `28361a39…`, base `0c7cfd8`: changes required. Findings:
  - P1, fixed: a create with a `FLOAT(9,2)` key could return an existing row, and nested rows could be attached to it. Reproduced in the trial. Such creates stay as they are today.
  - P2, fixed: the limits weren't exact, writing an ID wasn't covered by them, and an `id` outside them doesn't always find nothing. Tested with `1.31072e15`. Today's code does the same there.
- 2026-12-31, Codex, read-only, review of the changes, commit `24ecff7`, file SHA-256 `488b7a5e…`, base `0c7cfd8`: changes required. One P1, fixed: in a composite key, rounding one `FLOAT` could make another row match through a second one with an ambiguous value. It suggested not rounding any part of such a key. Refusing the `id` is simpler and also fixes the case that is wrong today, so the plan does that, and cursors always round.
- 2026-12-31, Codex, read-only, review of the changes and all of point 3, commit `bb50219`, file SHA-256 `f149cf6f…`, base `0c7cfd8`: changes required. Findings:
  - P1, fixed: a nested create with an ambiguous key could attach its rows to another parent. Reproduced with interpolated parameters. The trial had missed it, because its mutations always used prepared statements. That is corrected, and all cases were run again. Creates now refuse such keys, like IDs.
  - P1, for Ben: refusing IDs that work today is a breaking change, and creates are extra scope. Both are stated now.
  - P2, fixed: which errors clients get, and that paging by some values stays inexact.
- 2026-12-31, Codex, read-only, review of the changes, commit `3887756`, file SHA-256 `edf3fad5…`, base `0c7cfd8`: changes required. It finds the two decisions for Ben stated fairly. One P1, fixed: the key of a nested row wasn't checked. The check is now where input is collected, for new and nested rows, and where a value is copied from a parent row.
- 2026-12-31, Codex, read-only, review of the changes, commit `7cd63f6`, file SHA-256 `5c756032…`, base `0c7cfd8`: changes required. One P1: a nested row can leave out a key whose database default is outside the range. It suggested refusing such rows, or stating the limit. The limit is stated, because refusing would also hit safe defaults, and such a row can't be mistaken for another by its `id`. It also asked to say that plain foreign key values aren't checked, which is done. Both are text only, so there was no further review.

## Outcome

Not started.
