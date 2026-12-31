# PLAN-023: Paging by ENUM columns, and numeric ENUM labels

Status: Draft
Owner: Claude
Risk: High (public GraphQL API: values, IDs and paging. Data integrity: which row a mutation changes)
Last updated: 2026-12-31 (UTC)

## Objective

Paging by an `ENUM` column visits every row once, and an `ENUM` value is shown and used as the label that is stored, also when the label is a number.

## Scope

- Included:
  - Cursors that hold an `ENUM` value, as a key or as an `orderBy` column, for root and related lists and for vector search.
  - Reading an `ENUM` value whose label is a number or has spaces around it. Cursors, IDs and relationships are built from that value, so paging can't be right without it.
- Excluded:
  - `SET`. TiDB compares a `SET` with a number as floating point, so the same fix is wrong for a column with more than 53 members. IDs with a `SET` key are also refused.
  - `FLOAT`. Its fault is precision, not order.
  - Nulls. Paging still stops at them or skips some, as for other types.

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

## Design

1. **Cursors keep the label.** Only the reader changes: `parseValue` in `internal/cursor` turns a label into its position, from `Column.EnumValues`, and gives the SQL an integer. TiDB then compares by position for `<`, `>` and `=`, which is how it sorts. The SQL text
   and the planner don't change.
2. **Text that isn't a label is passed on as today.** That covers the empty value that TiDB stores for invalid input, null, and a label that was removed. An empty value sorts first and compares right as text.
3. **A value that is exactly a label is that label.** `enumStringOrOrdinalValue` checks this first, before it trims spaces or reads a number. Anything else is handled as today, so a position from TiFlash is still turned into its label.
4. IDs need no change of their own. They hold the label, and an ID is compared only for equality.

**The index is still used.** On 50,000 rows with an index on the column, the first page after a cursor read 64 index entries, in both directions, with prepared and interpolated parameters. That is the same as today's comparison.

**What clients can notice**

- Numeric labels, and labels that start or end with a space, now show the right value. The `id` of a row with such a key changes. An old one still finds the row that it finds today, which is the wrong one, so clients should fetch those rows again.
- Other values, IDs and cursors stay the same. A cursor from before the upgrade resumes at the right place, except for a numeric label, where it holds the wrong label.

**Known limits**

- If TiFlash returns a position as text and that text is also a label, such as `2`, it is read as the label. The two can't be told apart. Today, the label is wrong in every query instead. I couldn't test TiFlash, because the local and CI databases don't have it.
- Positions come from the schema snapshot. If labels are reordered with `ALTER TABLE`, pages can be wrong until the next refresh.

The PR title would be `fix:`, for release 0.14.1.

## Rejected options

- **Put the position in the cursor.** It would break the cursors that work today, and a cursor would mean another row after labels are reordered.
- **Compare `code + 0`.** It gives the right rows, but it read 15,072 index entries for the same page.
- **List the labels after the cursor,** as `code IN (…)`. It gives the right rows and uses the index, but it changes the SQL for each cursor and is longer.
- **Drop the conversion of positions.** Simpler, but it could break vector search with TiFlash, which I can't test.
- **Refuse text that isn't a label.** Paging by a nullable `ENUM` that gets past a null today would become an error.
- **Include `SET` and `FLOAT`.** A trial fixed `FLOAT` and small `SET` columns in the same reader, but not `SET` columns with many members.

## Steps

1. Add failing integration tests for everything in Validation, and unit tests for `parseValue` and `enumStringOrOrdinalValue`.
2. Points 1 and 2, in `internal/cursor/cursor.go`.
3. Point 3, in `internal/resolver/resolver.go`.
4. Docs: in `docs/reference/graphql-schema.md`, that `ENUM` columns sort in the order the labels are declared, and that rows with a numeric label need to be fetched again after the upgrade.

## Validation

New tests check the rows and the stored data, not only that there is no error. They run on v8.5.5 and v8.5.8.

- **Paging.** Each row once, in pages of one, forward and backward, ascending and descending, for labels in alphabetical order, in another order, numeric, with spaces, with a comma, and that differ only in case. As a key, in a composite key, as an `orderBy` column, with a second
  column in the same and in the opposite direction, in a many-to-many list, and in vector search at equal distance.
- **Values.** Numeric labels are shown as themselves, in normal queries and in vector search, with prepared and interpolated parameters.
- **IDs and writes.** With a numeric key, each row is found, updated, deleted and connected by its own `id`, and no other row changes. Relationships give the right rows in both directions.
- **Unchanged.** A fixed cursor and a fixed ID from today, for labels that aren't numeric, still work and are still what the server gives. A nullable `ENUM`, and one with an empty value, page as alphabetical ones do today. A position that isn't a label is still turned into its label.
- **Index.** Repeat the measurement above with the final code.
- All other tests pass unedited, and `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version of this design, outside the repository, added about 10 lines. It put every row of the table right on both versions, and gave the results above for paging, writes, relationships, vector search, nulls and empty values. All unit tests passed. It didn't
cover the full integration suite or TiFlash.

## Reviews

## Outcome
