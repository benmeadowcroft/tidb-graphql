# PLAN-023: Paging by ENUM columns, and numeric ENUM labels

Status: Complete
Owner: Claude
Risk: High (public GraphQL API: values, IDs and paging. Data integrity: which row a mutation changes)
Last updated: 2026-12-31 (UTC)

## Objective

Paging by an `ENUM` column visits every row once, and an `ENUM` value is shown and used as the label that is stored, also when the label is a number.

## Scope

- Included:
  - Cursors that hold an `ENUM` value, as a key or as an `orderBy` column, for root and related lists and for vector search.
  - Reading an `ENUM` value whose label is a number or starts with a space. (TiDB drops spaces at the end of a label.) Cursors, IDs and relationships are built from that value, so paging can't be right without it.
- Excluded:
  - `SET`. TiDB compares a `SET` with a number as floating point, so the same fix is wrong for a column with more than 53 members. IDs with a `SET` key are also refused.
  - `FLOAT`. Its fault is precision, not order.
  - Nulls. Paging still stops at them or skips some, as for other types.
  - Labels with a backslash. See Known limits.

## What happens today

Run on TiDB v8.5.5 and v8.5.8 with the code that is now `7da430b`, with the same results.

| Case | Result |
|---|---|
| Paging by `ENUM('z','a','m')` | No error, but rows are skipped or repeated. Pages are right only if the labels are declared in alphabetical order |
| `ENUM('z','a','2')`, value `'2'` | Shown as `A`, because `2` is taken as a position |
| The `id` of a row with the key `'2'` | Finds, updates, connects and deletes the row with the key `'a'` |
| Relationships through such a key | A parent with `'2'` shows the children of `'a'` |
| A label that starts with a space, `' a'` | The query is an error if the column isn't nullable |

The first fault is that TiDB sorts an `ENUM` by position but compares it with text by its text, and the cursor holds text. The others come from `enumStringOrOrdinalValue` in `internal/resolver/resolver.go`. It was added with vector search because TiFlash can return
the position instead of the label, but it runs for every query.

**What TiFlash returns.** On a v8.5.8 cluster with TiFlash, the driver got the label as text in every query, never a position. That covers the SQL of our vector search, a search that used the vector index, plain reads, `GROUP BY`, a filter, a join and a window function, with
prepared and interpolated parameters, for an `ENUM` in the key and in another column. The conversion was added in the same change as the TiDB Cloud Zero tutorial, so positions were perhaps seen there. That hasn't been tested, and neither has v8.5.5 with TiFlash.

## Design

1. **Cursors keep the label.** Only the reader changes: `parseValue` in `internal/cursor` turns a label into its position, from `Column.EnumValues`, and gives the SQL an integer. TiDB then compares by position for `<`, `>` and `=`, which is how it sorts. The SQL text
   and the planner don't change.
2. **Text that isn't a label is passed on as today.** That covers the empty value that TiDB stores for invalid input, null, and a label that was removed. An empty value sorts first and compares right as text.
3. **A value that is exactly a label is that label.** `enumStringOrOrdinalValue` checks this first, before it trims spaces or reads a number. Anything else is handled as today, so a position from TiFlash is still turned into its label.
4. IDs need no change of their own. They hold the label, and an ID is compared only for equality.

**The index is still used.** On 50,000 rows with an index on the column, a page after a cursor read 64 index entries, forward and backward in ascending order, with prepared and interpolated parameters. Descending order read all the entries that are left, 14,999, because the server then sorts equal values by ascending `id`. An `INT` column reads the same number in each case.

**What clients can notice**

- Numeric labels, and labels that start with a space, now show the right value. The `id` of a row with such a key changes.
- **An old ID or cursor for such a label stays wrong.** With `ENUM('z','a','2')`, the old `id` for `'2'` holds `a`, so a mutation with it still changes the row `'a'`, as it does today. An old cursor holds `a` too, so it can repeat or skip rows. The same happens with `ENUM('a',' a')`. They can't be refused, because they are identical to a correct ID or cursor for `'a'`. Clients should drop saved cursors and fetch IDs again before they write.
- Other values, IDs and cursors stay the same, and a cursor from before the upgrade resumes at the right place.

**Known limits**

- If a database returns a position as text and that text is also a label, such as `2`, it is read as the label. The two can't be told apart. TiFlash v8.5.8 doesn't do this, but TiDB Cloud might. There, a vector search on a column with numeric labels that is right today could then show the wrong label. In every other query, the label is wrong today. A position that comes as a number isn't affected.
- Positions come from the schema snapshot. If labels are reordered with `ALTER TABLE`, pages can be wrong until the next refresh.
- The labels must have been read correctly. If the column definition can't be parsed, the server logs a warning and has no labels, and paging is as wrong as today. TiDB doesn't escape a backslash in the definition, but our parser takes it as an escape: `a\b` is read as `ab`. A label that ends in a backslash is read wrongly without a warning if it is the last one, and otherwise the definition can't be parsed. A wrong label could also be the same as another one, so a column with a backslash anywhere in its definition pages as it does today. Such columns aren't fixed here, because correcting the parser changes the names of values in the GraphQL schema, and also affects `SET`.

The PR title would be `fix:`, for release 0.14.1.

## Rejected options

- **Put the position in the cursor.** It would break the cursors that work today, and a cursor would mean another row after labels are reordered.
- **Compare `code + 0`.** It gives the right rows, but it read 15,072 index entries for the same page.
- **List the labels after the cursor,** as `code IN (…)`. It gives the right rows and uses the index, but it changes the SQL for each cursor and is longer.
- **Drop the conversion of positions.** Simpler, and v8.5.8 doesn't need it, but it could break vector search on TiDB Cloud, which hasn't been tested.
- **Also select the position in vector search,** as `code + 0`, and take the label from that. It can't be ambiguous, but it adds SQL and a second way to read an `ENUM` for a case that no test has shown.
- **Refuse text that isn't a label.** Paging by a nullable `ENUM` that gets past a null today would become an error.
- **Include `SET` and `FLOAT`.** A trial fixed `FLOAT` and small `SET` columns in the same reader, but not `SET` columns with many members.

## Steps

1. Add failing integration tests for everything in Validation, and unit tests for `parseValue` and `enumStringOrOrdinalValue`.
2. Points 1 and 2, in `internal/cursor/cursor.go`.
3. Point 3, in `internal/resolver/resolver.go`.
4. Docs: in `docs/reference/graphql-schema.md`, that `ENUM` columns sort in the order the labels are declared, and that after the upgrade, saved cursors should be dropped and IDs fetched again for labels that are numeric or start with a space.

## Validation

New tests check the rows and the stored data, not only that there is no error. They run on v8.5.5 and v8.5.8.

- **Paging.** Each row once, in pages of one, forward and backward, ascending and descending, for labels in alphabetical order, in another order, numeric, with spaces, with a comma, and that differ only in case. As a key, in a composite key, as an `orderBy` column, with a second
  column in the same and in the opposite direction, in a many-to-many list, and in vector search at equal distance.
- **Values.** Numeric labels are shown as themselves, in normal queries and in vector search, with prepared and interpolated parameters.
- **IDs and writes.** With a numeric key, each row is found, updated, deleted and connected by its own `id`, and no other row changes. Relationships give the right rows in both directions.
- **Unchanged.** A fixed cursor and a fixed ID from today, for labels that aren't numeric, still work and are still what the server gives. A nullable `ENUM`, and one with an empty value, page as alphabetical ones do today. A position that isn't a label is still turned into its label.
- **Old IDs and cursors.** One from today for `'2'` and for `' a'` does what is described above.
- **No labels.** When the definition couldn't be parsed, a cursor is passed on as text, with no error.
- **TiFlash.** Vector search with the final code on v8.5.8 with TiFlash, for numeric labels. Run by hand, because the test databases don't have TiFlash.
- **Index.** Repeat the measurement above with the final code.
- All other tests pass unedited, and `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version of this design, outside the repository, added about 10 lines. It put every row of the table right on both versions, and gave the results above for paging, writes, relationships, vector search, nulls and empty values. All unit tests passed. It didn't
cover the full integration suite. The TiFlash results come from the same SQL sent directly, not through the server.

## Reviews

- 2026-12-31, Codex, read-only, plan review, commit `1914c14`, file SHA-256 `3dbe9487…`, base `7da430b`: changes required. It would choose the same design for cursors, and agrees with the scope. Findings:
  - P1, tested: if TiFlash returns positions as text, a vector search that is right today would show the wrong label when that position is also a label. TiFlash v8.5.8 returns labels, so point 3 stays. TiDB Cloud is a known limit.
  - P1, fixed: old cursors for labels that start with a space are affected too, and what an old ID can do wasn't stated clearly. Whether to accept that is for Ben.
  - P2, fixed: without parsed labels, paging stays wrong. It is now a known limit, with a test. Checking it showed that labels with a backslash are read wrongly.
- 2026-12-31, Codex, read-only, review of the changes, commit `9475d31`, file SHA-256 `1373e524…`, base `7da430b`: ready. The earlier findings are dealt with, and it accepts the remaining risk on TiDB Cloud. Ben still has to accept that old IDs and cursors stay wrong for the affected labels. One P2, fixed: what happens to a label that ends in a backslash was described wrongly.
- 2026-12-31, Ben approved the plan in the Claude Code session, commit `99a1488`, file SHA-256 `defa5d89…`: "I approve plan-023 with the two risks." The risks are that old IDs and cursors stay wrong for the affected labels, and that TiDB Cloud is untested.
- 2026-12-31, Codex, read-only, code review of `7da430b...3bb5fc3`: changes required. One P1, fixed: for `ENUM('a\b','ab','c')`, paging that is right today could repeat a row, because both labels are read as `ab`. It suggested comparing text when a label is there twice. With two labels such as `x\\y` and `x\y` that isn't enough, so all columns with a backslash in the definition compare text, as today.
- 2026-12-31, Codex, read-only, code review of the change since, `3bb5fc3...8c1cd89`: ready, with no findings.

## Outcome

Implemented and code reviewed on 2026-12-31. GitHub Releases shows which version includes it.

One thing differs from the approved plan, because of the code review: a column whose definition contains a backslash still pages by text, as before, also for its other labels.

Passed locally, on an Apple silicon Mac:

- The new tests failed before the change where the table above says it was wrong, on v8.5.5 and v8.5.8. The alphabetical and backslash cases passed before it and still do. All pass on both versions after it.
- 10 deliberate mistakes, one at a time, each made at least one test fail. This was before the code review's fix. The tests added with that fix fail without it.
- `just fmt tidy vet lint test-race`.
- `just test-integration-local-full`, with TiKV and PD, on `8c1cd89`: all 164 passed and none were skipped.
- By hand on `740e9a1`, before the code review's fix, which doesn't affect the columns used: the index measurement above, and values, paging and lookups with numeric labels through the server on v8.5.8 with TiFlash. That vector search ran on TiFlash, but without the vector index.

Follow-up: paging by `SET`, `FLOAT` and nullable columns is still wrong, and labels with a backslash are still read wrongly.
