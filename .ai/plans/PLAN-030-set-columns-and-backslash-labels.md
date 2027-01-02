# PLAN-030: `SET` columns as keys and in paging, and labels with a backslash

Status: Complete
Owner: Claude
Risk: High (public GraphQL API: values, IDs, paging, and which row a lookup or relationship returns)
Last updated: 2027-01-01 (UTC)

## Objective

- A `SET` column works like other columns when it is a key or is used to sort: lookups, IDs, relationships and paging return the right rows.
- An `ENUM` or `SET` label that contains a backslash is shown, filtered and written as it is stored.

Ben asked for both in one change, for release 0.15.0.

## Scope

- Included: lookups by a `SET` key, IDs, connects, relationships with and without batching, cursors for every connection and vector search, and `min` and `max` of a `SET` column. Labels of `ENUM` and `SET` columns.
- Excluded:
  - `SET` filters. They already work.
  - Labels with a line feed, a carriage return or a NUL. See Known limits.
  - The order of `min` and `max`. TiDB compares a `SET` there as text, not in the order that it sorts by.

## What happens today

Run on `e9bfb3f`, on TiDB v8.5.5 and v8.5.8 with the same results.

| Case | Result |
|---|---|
| Lookup by a `SET` key, `mark_by_code(code: [Z, A])` | The row with `z` or the one with `a`, never the one with `z,a`. An empty list finds nothing |
| Relationship from a child with `z,a` | The parent with `z` |
| Relationship from a parent with `z,a` | The children with `z` and with `a`, not its own |
| The same relationships in a batch | An error |
| `id` of a row with a `SET` key | Refused everywhere |
| Paging by a `SET` column | The same row again and again, or rows are skipped |
| `min` and `max` of a `SET` column | An error |
| `SET(' a')`, a label that starts with a space | An error if the column isn't nullable |
| `ENUM('q\b')`, a row with that label | The same error, or null. The label can't be filtered on or written |
| `ENUM('a\b','ab')` | Both GraphQL names stand for `ab`, so a client that picks the first one stores the second label |

There are three causes:

- **A `SET` value is turned into a list as soon as it is read.** IDs, relationships and cursors then use that list as the key. The SQL builder turns a list into `IN ('z','a')`. Lookup arguments are lists too.
- **TiDB sorts a `SET` by its bits,** where the first label is 1, the second 2, the third 4. It compares a `SET` with text by its text.
- **TiDB doesn't escape a backslash in `COLUMN_TYPE`,** but our parser reads it as an escape. TiDB's source confirms this, for v8.5.5 and for its main branch: only a quote, a line feed, a carriage return and a NUL are escaped.

## Design

1. **Rows keep the stored text of a `SET`,** such as `z,a`, and a field resolver splits it into a list when the field is shown. `UUID` columns already work like this. Relationships, batches and IDs then need no change of their own. The fields of `min`, `max` and the result of a delete get the same resolver. The text is split at commas only, without trimming, because a label can start with a space but can't contain a comma.
2. **Lookup arguments become that text** in `internal/planner/plan_query.go`, with `setutil.CanonicalizeAny`, as filters do today. It puts the labels in the declared order.
3. **Connect** splits a key that was read from a row or an ID, and orders it for the column that will hold it. That column can declare its labels in another order.
4. **Cursors keep the text, after `set:`, and the reader turns it into the number** that TiDB sorts by, as for `ENUM` since 0.14.1. The SQL text doesn't change.
   - Without `set:`, a cursor is refused. Old cursors hold a list such as `[z]`, which could also be a label. `BIT` has a prefix for the same reason. A label that isn't known is refused too.
   - TiDB compares a `SET` with a number as floating point, which is exact below 2^53. So a cursor whose value contains a label after the 53rd is refused with a clear error. All other cursors are exact, also in a column with 64 labels.
   - If the empty text is itself a label, an empty value can mean two different rows, so that cursor is refused.
5. **The parser keeps backslashes.** The escape branch in `internal/introspection/enum.go` goes, and so does the exception for columns with a backslash in `internal/cursor/cursor.go`.
6. **A `SET` with the empty text as a label isn't used as a key.** In `SET('','a')`, TiDB stores two different values that both read as an empty text, so the key doesn't identify a row. `MarkInexactKeys` marks it, as it does for `FLOAT` and `DOUBLE` since PLAN-025, with the same warning and the same effects on the table. The column can still be read, written and filtered.
   - A foreign key can have such a label on the referenced side only. So after all databases are merged, and before names are given, a second function marks every relationship that uses such a column on either side. That covers junction tables and foreign keys to another database. Marked relationships keep their names from others and are then dropped, as today, with a warning for each.

**Cost of a page.** TiDB never uses an index range for a `SET`, not even for `s = 'k,z'`. On 20,000 rows, a page reads the index from its start to the cursor, 16,480 entries in the test. Today's condition does the same. An `ENUM` reads 64.

**What clients can notice**

- Lookups and relationships through a `SET` key return the right rows, and their IDs work.
- An `id` with a `SET` key changes from `["Marks",["z","a"]]` to `["Marks","z,a"]`. The old form was never accepted, and still isn't.
- A table whose key has a `SET` with an empty label loses what a table with a `FLOAT` key loses. Relationships to or from such a column go too.
- Saved cursors for a `SET` column are refused. Paging has to restart from the first page.
- In a column with a backslash in a label, GraphQL names can change. `q\b` was `QB` and becomes `Q_B`. In `ENUM('a\b','ab')`, `ab` could be `AB` or `AB_2`, and becomes `AB`. A column whose labels couldn't be read used plain strings and becomes an enum.

**Known limits**

- TiDB writes a line feed in a label as `\n`, which looks the same as a backslash and an `n`. We read it as the latter, so a label with a real line feed still doesn't work. The same goes for `\r` and `\0`. If one column has both forms, paging by it can be wrong.
- If TiDB starts to escape backslashes, labels are read wrongly again. The new tests would show that on an upgrade.
- A row with all 64 labels, or nearly all, makes TiDB fail on any comparison of that column with a number ("overflows bigint"). Paging by such a column is then an error, also from an earlier row.
- A foreign key can declare the same labels in another order. TiDB checks such a key by the stored number, but compares text in a join. So it can refuse labels that the other table has, and accept ones that it doesn't have. Connect stores the labels of the chosen row, or fails if TiDB refuses them. Relationships compare text, so they find the same rows as a join in SQL, which can be none. `ENUM` columns already work this way. (Corrected during implementation. The plan first said that TiDB only accepts values that read the same.)
- As for `ENUM`, positions come from the schema snapshot. If labels are reordered, pages can be wrong until the next refresh.

**Title.** I suggest `fix!:`, because names that clients use can change. 0.15.0 is a breaking release already.

## Rejected options

- **Don't use `SET` columns as keys,** as for `FLOAT`. It is less code, and few tables have such a key. But a `SET` is exact, so it does identify a row, and the tables would lose their lists, which work today. Paging by a `SET` column would still need point 4.
- **Keep the list, and convert it wherever a key is used.** There are more places, and a new one that is forgotten returns wrong rows without an error.
- **Keep lists in IDs.** IDs that clients already have would start to work. But those never worked, and a second form would be needed for cursors.
- **Support paging past the 53rd label.** No SQL that I tried is exact: `CAST` to `UNSIGNED` or `DECIMAL`, `s | 0`, `s >> 0`, `s & …` and `CONV` all go through floating point. I tested them around 2^53 and 2^63 on both versions, with prepared and interpolated parameters. The comparison in this plan was right for every cursor below 2^53.
- **Keep the names of labels with a backslash.** Two labels can have the same name today, and then one of them can't be used.

## Steps

1. Add failing tests for everything in Validation.
2. Points 1 to 3 and 6, in `internal/resolver`, `internal/planner/plan_query.go`, `internal/introspection/inexact_keys.go` and `internal/schemarefresh/builder.go`.
3. Points 4 and 5, in `internal/cursor` and `internal/introspection/enum.go`.
4. Docs: `docs/reference/graphql-schema.md` (how a `SET` sorts, the form of its IDs, the limit of 53, and that an empty label rules out a key) and "To 0.15" in `docs/how-to/upgrade.md`.

Four existing tests expect today's faults and change: the `SET` case of `TestBatchKeyTypes`, the backslash case of `TestParseCursorValues_Enum`, and the escapes in `TestParseEnumValuesEscapes` and `TestParseSetValuesEscapes`.

**Found during implementation**

- TiDB checks a foreign key between two `SET`s by number and not by text. Known limits is corrected. The design stays the same.
- In a batch, a child whose parent isn't found got an error, and without batching it got null. This was so for every type, for example a row that was stored with `foreign_key_checks` off. A `SET` or `ENUM` with another order of labels can get there too, so it is fixed here: both give null now.
- `plan_query.go` also has a lookup by the singular field name with key arguments. No query of the API reaches it, because that field only takes an `id`, so it stays as it is.
- Because TiDB checks such a foreign key by number, a connect by the ID of a deleted row could succeed if another row had that number. This was so for `ENUM` before this change. If the two columns declare their labels differently, connect now reads the row first and refuses an ID without one. Other connects don't read more than before.
- The warning for a key with an empty label has its own text, because the one for `FLOAT` doesn't fit.

## Validation

New tests check the rows and the stored data, on v8.5.5 and v8.5.8, with prepared and interpolated parameters.

- **Keys.** Single and composite primary keys, a unique index and a foreign key, with no, one and several labels, and labels given in another order. Lookup, `node`, update, delete with the key in its result, connect by `id` and by unique key, and nested create each touch the right row and no other. Relationships in both directions and many-to-many, the same with and without batching.
- **Foreign key whose labels are declared in another order.** Connect stores the right value or fails, as TiDB allows. The relationship is then read in both directions, with and without batching.
- **Paging.** Each row once, in pages of one, in both directions, ascending and descending: as a key, as an `orderBy` column with a second column in the same and the opposite direction, nullable, with an empty value, in many-to-many lists and in vector search at equal distance.
- **More than 53 labels.** Right up to the 53rd, refused with the error after it, never a wrong page. With a row that has all 64, an error and not a wrong page.
- **An empty label.** As a primary key, a unique index and a foreign key, it isn't used, and there is a warning. The same with the label on the referenced side only, in a composite foreign key, through a junction table and to another database. As an ordinary column, it is read and written.
- **Refused.** IDs and cursors written out as 0.14.2 makes them, also for a label such as `[z]`, a cursor with an unknown label, and an empty value where the empty text is a label.
- **Labels.** A backslash at the start, in the middle, at the end, alone and next to a quote, for `ENUM` and `SET`: shown, filtered, written and paged by. `a\b` next to `ab`. A label that starts with a space.
- **Unchanged.** `SET` filters, and the IDs and cursors of other types.
- All other tests pass unedited, and `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version outside the repository changed about 150 lines. It gave the right result for these cases on both versions: single and composite keys, unique indexes, foreign keys, many-to-many lists, batches, writes and delete results, paging in both directions, vector search, labels with a backslash, old cursors, an empty label on one side of a foreign key, and the limits above. It didn't cover foreign keys to another database. All existing tests that ran passed, except the four above. 16 were skipped, because they need TiKV or a database where they may create roles.

## Reviews

- 2027-01-01, Codex, read-only, plan review, commit `64fbe6b`, file SHA-256 `e58b0b1e…`, base `e9bfb3f`: changes required. It would choose the same design. Findings:
  - P1, fixed: with the empty text as a label, two values read the same, also in IDs, lookups and writes. Point 6 is new.
  - P1, fixed: an old cursor could be taken for a label such as `[z]`. Cursors now have a prefix.
  - P1, fixed: the result of a delete has its own fields, which would have shown the text. They get the resolver too.
  - P2, tested: relationships through a foreign key with another order of labels. They are right in both directions.
  - P2, tested: no cast is exact above 2^53, so the limit stays. The test also showed the error for a row with all 64 labels. An earlier draft said that comparing two halves would work, which was wrong.
- 2027-01-01, Codex, read-only, review of the changes, commit `346843e`, base `e9bfb3f`: changes required. Four of the five findings are resolved. One P1, fixed: with an empty label on the referenced side only, a relationship could still show the wrong parent. A test showed that TiDB allows it. Every relationship is now checked on both sides.
- 2027-01-01, Codex, read-only, review of the change since, commit `7a3b6d4`, file SHA-256 `d586cdb5…`, base `e9bfb3f`: ready for Ben's approval, with no findings.
- 2027-01-01, Ben approved the plan in the Claude Code session, commit `fce162c`, file SHA-256 `0d24952e…`: "I approve plan-030 with the four effects and the fix! title".

- 2027-01-01, Codex, read-only, code review, commit `ccecc2b`, base `e9bfb3f`: changes required. Findings:
  - P1, fixed: a connect by the ID of a deleted row could succeed if the columns declare their labels in another order. See above.
  - P2, fixed: the test for labels with a backslash wrote with only one of the two driver modes.
  - P2, fixed: writes to a column with an empty label weren't tested. They are now, and the docs say that such a label can't be written on its own.
  - P2, fixed: the docs didn't mention foreign keys with another order of labels.

- 2027-01-01, Codex, read-only, review of the changes since, commit `ca5dcd4`, base `e9bfb3f`: the four findings are resolved, and no P0 or P1. Two new ones:
  - P2, fixed: the read before a connect took every column of the row. It now takes only those of the foreign key.
  - P3, fixed: one check of an update could pass if the update did nothing.

- 2027-01-01, Codex, read-only, review of the last changes, commit `b02b695`, base `e9bfb3f`: both findings are resolved, with no new ones.

## Outcome

Everything in the scope is done, as designed, with the additions under "Found during implementation". The full suite with TiKV passes on v8.5.5 and v8.5.8: 213 tests, none skipped. 24 faults were put into the code one at a time, and the tests notice each, except two in code that no query reached. That code was taken out again. The branch is ready for its PR, and for 0.15.0.
