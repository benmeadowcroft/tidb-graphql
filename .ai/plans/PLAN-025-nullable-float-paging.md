# PLAN-025: Page by nullable and `FLOAT` columns, and stop using `FLOAT` and `DOUBLE` as keys

Status: Complete
Owner: Claude
Risk: High (public GraphQL API: which fields a table gets, cursors, and which rows a page returns; the SQL condition for a page)
Last updated: 2027-01-01 (UTC)

## Objective

- Paging by a nullable column or a `FLOAT` column returns each row once, in both directions. The limit for `FLOAT` is stated below.
- A `FLOAT` or `DOUBLE` column never identifies a row. A table with one in its primary key is treated as a table without a primary key.

Ben asked for both in one change, for release 0.15.0.

## Scope

- Included:
  - The cursor and the page condition for every connection: root, one-to-many, many-to-many and edge lists.
  - Primary keys, unique indexes and foreign keys that contain a `FLOAT` or `DOUBLE` column.
  - A correction to a comment and to PLAN-024, asked for by Ben: see step 5.
- Excluded:
  - Paging by `SET` columns, and IDs with a `SET` key. That needs another design.
  - Filters on `FLOAT` columns, which keep following SQL.
  - Where nulls sort. They stay first ascending and last descending, as in TiDB.
  - Other changes to tables without a primary key.

## What happens today

Run on `0c7cfd8`, which has the same code as 0.14.1. Paging was run on TiDB v8.5.5 and v8.5.8, the rest on v8.5.8, all with prepared and interpolated parameters. Repeated on 0.14.2, with the same results.

| Case | Result |
|---|---|
| Nullable column, ascending, page after a row with null | An error for most types. For text, `DECIMAL` and `ENUM`, the other rows with null are skipped, with no error. For `TIME`, paging stops |
| Nullable column, descending | Rows with null are never returned, with no error |
| `FLOAT` column, a value such as 0.1 | The row repeats forever in one direction, or rows are skipped in the other |
| `FLOAT` key such as 0.1 | Its `id` finds nothing, and a create fails |
| `FLOAT` keys `1.31072e15` and `1.3107203e15` | Both rows have the same `id`. Deleting one can delete the other. Relationships through such a column return the wrong rows |
| `FLOAT` or `DOUBLE` key, table partitioned by that key, 0 and -0 | TiDB stores both rows. They have the same `id`, and deleting one deleted the other |

There are three causes:

- The cursor writes null as the text `<nil>`, and the condition compares with `<`, `>` and `=`, which are never true for null.
- A `FLOAT` is stored in 32 bits and compared in 64. 0.1 as 32 bits isn't 0.1 as 64 bits.
- A key has to be exact, and these types aren't. TiDB often sends a very large or small `FLOAT` with only 6 digits, and 0 and -0 are equal but can be two rows.

## Design

**1. The cursor holds a null as JSON null.** In `internal/cursor/cursor.go`, `vals` can hold `null` next to text, for example `"vals":[null,"7"]`. A cursor without nulls doesn't change by a byte. A null for a column that can't be null is refused, and so is any null in a vector search cursor.

**2. The page condition knows about nulls.** In `internal/planner/connection.go`, the condition stays a list of alternatives, one for each `orderBy` column. For a column `c` whose value in the cursor is `v`:

| | Rows after `v` | Rows after null | Rows with the same value |
|---|---|---|---|
| Ascending | `c > ?` | `c IS NOT NULL` | `c = ?`, or `c IS NULL` |
| Descending | `c < ?`, and `c IS NULL` as another alternative if the column is nullable | none | the same |

`before` reverses the directions, as today. For a cursor without nulls, the SQL only changes for a descending nullable column. To know which columns are nullable, `BuildSeekCondition` takes columns instead of names. Values stay parameters, and names stay quoted.

**3. A `FLOAT` value in a cursor is rounded to 32 bits** when it is read, so that it equals the stored value. `DOUBLE` doesn't change.

**4. `FLOAT` and `DOUBLE` aren't used as keys.** 0.14.2 added a mark, `UnusableKey`, for keys with a hidden column (PLAN-026). This change sets the same mark for another reason. A new function in `internal/introspection` marks each primary key, unique index and foreign key with such a column, also as one part of several. It goes by the database type, so it covers `REAL`, `UNSIGNED` and declared decimals. `DECIMAL` is exact and isn't affected. TiDB only allows the same type on both sides of a foreign key, so looking at the referencing column is enough.

`BuildSchema` calls it for each database right after the filters, before junction tables are classified and relationships are built. It doesn't have to run earlier: a key with a hidden column is already marked by the filters, and one that is hidden completely is already gone.

- **Primary key:** nothing else to do. `PrimaryKeyColumns` returns nothing for a marked table. Its lookup, list and vector searches keep their names from other tables, and no other column gets the name `id`.
- **Foreign key:** nothing else to do. One such column marks the whole foreign key. Without a constraint name, each column counts as its own foreign key, as it does today. Its relationships, also through a junction table, are built, named and then dropped. So no other relationship takes over a name, and junction tables stay what they are.
- **Unique index:** `Index` gets the mark too. The four places that offer or read lookups and connects skip a marked index. It still counts as an index for `orderBy` and filters, and for recognizing junction tables. Nothing else takes the name of a lookup that goes: only vector searches look for a free name, and theirs never contains `_by_`.

Each key gives one warning when the schema is built, with the database, the table and the key, as in PLAN-026. A key that the filters already marked gives no second one. A unique index with a hidden column gives none, because the filters already leave it out.

**What a table with such a primary key loses:** its root list and aggregates, `id`, `node`, lookups by key, vector search, and create, update and delete. Lists of its rows on other tables go too, so do many-to-many lists to and from it, and so does connecting to it by `id`.

**What it keeps:** its columns with their names, and lookups by, connecting through, and single-row relationships through its other unique columns. Its rows can still be added as nested rows in a create on a parent table, where that is possible today. That needs no `id`. A column called `id` that isn't part of the key isn't offered, as today, because the node ID has that name.

**What other tables lose:** `…_by_…` lookups and connects through a unique `FLOAT` or `DOUBLE` column, and relationships through a foreign key of that type. A connect through such a foreign key could fill in its required columns. They now have to be given, unless another connect can still fill them in. For a foreign key of several columns, that includes the ones of other types, such as an `INT`. All these columns can still be read, written, filtered, aggregated and sorted.

A table can lose every way to reach it. If all tables do, the API only has the placeholder field `_schema`, as for a database without any primary keys. Apart from that, nothing is added to the API or renamed, with or without filters. There are three kinds of exceptions:

- The two rare ones from PLAN-026 (its point 5), which can now also happen without filters: a key column `databaseId` that was hidden behind a relationship, and a namespace called `node` if no table has a key left. Old queries for them fail validation.
- If two junction tables want the same field name, which one gets it can differ between builds. That exists today and stays.
- Found in the code review: in a connect, two unique indexes of a table can want the same name. See the first code review below.

**Cost,** measured earlier with the same page condition on v8.5.8 with TiKV, for pages of 25 from 50,000 rows of which 10,000 are null. When all columns go in the same direction, a page reads 26 index entries, before and after the change, also after a null. When they don't, such as `c DESC` with the key ascending, today's page reads the rest of the index: 20,000 entries in this case, and 30,000 with the 10,000 null rows that were missing.

**What else clients can notice**

- Descending lists have more pages, because rows with null are there now.
- Cursors without nulls, and IDs of tables that keep their key, keep working and keep their text. An old `id` of a table that loses its key gets an error from `node`.
- An old cursor from a row with null does what it does today: an error, or for text columns the wrong place. It can't be told apart from the text `<nil>`. Paging has to restart from the first page.

**Known limits**

- Paging by a `FLOAT` of 1e15 or more, or 1e-15 or less, ignoring the sign, works if the value has at most 6 digits. With more, a page can still repeat or skip rows, as today.
- Whether a column is nullable comes from the schema snapshot. After an `ALTER TABLE`, descending pages can miss nulls until the next refresh.

**The release.** The PR title is `fix!:`, with a `BREAKING CHANGE:` note that says what goes away and what to do: give the table another primary key, such as an integer, and keep the number as an ordinary column. As for 0.14.0, `Release-As: 0.15.0` sets the version.

**Decided by Ben on 2027-01-01,** both as suggested here:

- Relationships through a `FLOAT` or `DOUBLE` foreign key work today for ordinary values, and an existing test covers 1.25 and 2.5. This plan removes them, because a foreign key is a use as a key, and close `FLOAT` values give wrong rows. For `DOUBLE`, no wrong relationship was found. The alternative is to keep them for reading only.
- The two rare name exceptions above. Ben accepted them for PLAN-026. I suggest the same here: the old queries fail with an error, and reserving the names would make the key column and the namespace unreachable.

## Rejected options

- **Keep such keys, and refuse only the values that can be mistaken.** The earlier version of this plan. It needed checks in IDs, creates, nested rows and copied foreign keys, each review found another gap, and it didn't cover 0 and -0.
- **Only refuse `FLOAT`.** 0 and -0 go wrong for `DOUBLE` too, and one rule is easier to explain.
- **Keep the root list of such a table.** Paging needs a key that tells rows apart. With two equal keys, a page can skip a row.
- **A setting to turn the old behaviour on.** It would keep the wrong deletes, and all the code for them.
- **Leave out the whole table.** Its other unique columns still work.
- **Remove the keys from the schema that was read,** instead of marking them. A junction table could become an ordinary one, with new ways to write to it.
- **A mark of its own for these keys,** set before the filters. The previous version of this plan, from before PLAN-026. It would repeat what 0.14.2 does now.
- **Replace null with a value,** such as `COALESCE(c, …)`. No value is free in every type, and the index can't be used.
- **Sort by `c IS NULL` first.** It would change where nulls sort, or add a sort column that has no index.
- **Use `<=>` for equal values.** Shorter, but the greater and smaller cases still need to know about null.
- **Select `FLOAT` columns as `DOUBLE`.** It would remove the 6-digit limit in paging, but changes the SQL and the values shown for every query.
- **Refuse `orderBy` on nullable columns.** It would break first pages that work today.

## Steps

1. Add the failing tests.
2. Points 1 to 3.
3. Point 4. The comments on `UnusableKey` also name this reason.
4. In `docs/reference/graphql-schema.md`: which keys aren't used, what to do about it, and a link to "Keys with hidden columns" in `docs/reference/schema-filters.md`, which lists what such a table loses. Also where nulls sort, that paging ordered by a nullable or `FLOAT` column should restart from the first page after the upgrade, and the limit for paging by `FLOAT`.
5. Correct what is said about TiFlash and all-zero vectors, in the comment in `buildVectorConnectionSQL` and in point 2 of PLAN-024. TiFlash gives such a vector a `COSINE` distance of 1. It doesn't treat it as matching every condition. The SQL is right and doesn't change.

## Validation

- **Integration tests,** on v8.5.5 and v8.5.8, with prepared and interpolated parameters:
  - Each row once and in the order of the same SQL without paging, for each supported type except `SET`, nullable, with more nulls than a page holds. Ascending and descending, forward and backward, in pages of 1, 2 and 3. `FLOAT` with 1e20 and 1e-20, and `FLOAT` and `DOUBLE` with 0 and -0.
  - Two nullable columns, in all four combinations of direction, in a root, one-to-many, many-to-many and edge list.
  - Fixed cursors from today, without nulls, still work and are still what the server gives. A null for a column that can't be null is refused.
  - For `FLOAT`, `DOUBLE`, `REAL`, `FLOAT(9,2)` and `DOUBLE UNSIGNED`: a database with such primary keys (one column, one of several, and named `id`), unique indexes and foreign keys (two to one table, and in junction tables with two and three foreign keys). The new schema is compared with a recorded one from today. It may only lose types and fields, or make a column required as described above, which a foreign key of an `INT` and such a column also covers, with and without another connect for the `INT`. The same with part of these keys hidden by a filter, with whole keys hidden, and with writes to some tables and columns denied. A key that is hidden completely loses nothing more.
  - Two relationships that want the same field name, one of them through such a key: the other keeps the name that it has today, and its data. Comparing schemas doesn't show a mix-up here, so the rows are checked. For a single-row, a one-to-many and a many-to-many relationship, and for a foreign key to another database.
  - A database in which every table has such a key still starts.
  - A marked table with another column called `id` doesn't offer it. The two rare name exceptions give a validation error for old queries.
  - In the database with all these keys: an old `id` gets an error, lookups and connects by another unique column work, nested rows can be added, and other tables can still write, filter and sort such columns.
  - One warning per key, with its attributes, also if a filter hides part of a primary or foreign key.
- **Unit tests:** the condition for each cell of the table in point 2, with and without a table name, and the order of the parameters. Cursors with nulls, there and back. Point 4 for each kind of key, with a `DECIMAL` key that doesn't change, and with unnamed foreign keys next to each other.
- **Index:** repeat the measurement above with the final code.
- Deliberate mistakes, one at a time, in each rule of points 1 to 4 make a test fail.
- Existing tests that change: `TestEnumWithoutLabel` expects today's wrong pages for nulls. `TestBatchKeyTypes` has a `float` and a `double` case that use such keys, which move to the new tests. Unit tests that call the changed functions directly are adapted, with the same expected SQL and values. No other test is edited.
- `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version of this design, outside the repository, was run on top of 0.14.2 on both versions. Point 4 took one new file, the mark on `Index`, the four places that read it, and one line in `BuildSchema`.

- Paging was right for each type except `SET`, nullable, and for two nullable columns in all four kinds of list.
- Compared with 0.14.2, the schemas for all five types only lost things, or made a column required, in four filter settings. This was checked by a script.
- For competing names, the remaining single-row and one-to-many relationships kept their names and returned the same rows, also to another database. Many-to-many was only compared by schema.
- A foreign key of an `INT` and a `FLOAT` or `DOUBLE`: the `INT` becomes required, and stays optional if another connect can fill it in.
- The two rare name exceptions happen as described.
- The existing suite was run completely on each version: 157 passed, 13 skipped, and only the two tests named above failed. The unit tests of the cursor and the page condition don't compile until they are adapted.

## Reviews

- 2026-12-31, Codex, read-only, six reviews of an earlier version that kept `FLOAT` keys, commits `465e232` to `7cd63f6` (before a rebase), base `0c7cfd8`: changes required each time. They found the page condition right for every combination, and would choose the same cursor design. Nearly all findings were about `FLOAT` keys: other rows found or deleted, new rows returned as existing ones, and nested rows added to the wrong parent. Ben then asked whether such keys should be used at all. This version removes them, which needs a new review.

- 2026-12-31, Codex, read-only, plan review of this version, commit `588180e`, file SHA-256 `f7423bc8…`, base `acf9dba`: changes required. It agrees with points 1 to 3, and would remove relationships through such keys for reading and writing. Findings:
  - P1, fixed: the rule ran after the filters, so a hidden key column was missed. It runs before them now.
  - P1, fixed: removing foreign keys changed which tables are junction tables. It suggested keeping that information, and keys are now marked instead.
  - P2, fixed: the plan left out some losses. Marking also avoids two of them, a new field name and a new meaning for `id`.

- 2026-12-31, Codex, read-only, review of the changes, commit `6e5c189`, file SHA-256 `78b99c70…`, base `acf9dba`: changes required. The earlier findings are addressed, and it found no use of a key that bypasses the marks. Findings:
  - P1, fixed: if two relationships want the same name, leaving out the first gave its name to the second. They are now left out after naming. Tried in the trial with all three kinds of relationship.
  - P2, fixed: a test was described for the wrong database.

- 2026-12-31, Codex, read-only, review of the changes, commit `25b33d8`, file SHA-256 `4ee00ccd…`, base `acf9dba`: ready. It notes that the trial compared schemas but not rows for names that clash, which the planned tests do. One P2, fixed in the text only: the order of junction tables isn't fixed today, so their names aren't either.

- 2027-01-01: PLAN-026 was released in 0.14.2, so this plan now reuses its mark. The branch was rebased, so the commits named above are no longer in it.

- 2027-01-01, Codex, read-only, review of the changes, commit `a585595`, file SHA-256 `681a3cf6…`, base `57e4a7d`: changes required. Marking after the filters is sound, and nothing uses the unmarked keys in between. Findings:
  - P1, fixed: the plan only said that the `FLOAT` or `DOUBLE` column can become required, and not the other columns of such a foreign key. Confirmed in the trial.
  - P2, fixed: the trial treated all unnamed foreign keys of a table as one. The plan now says how they count, and a unit test covers it.
  - The text on warnings left out unique indexes that a filter removes. Fixed.

- 2027-01-01, Codex, read-only, review of the changes, commit `f8db6f9`, file SHA-256 `ad6184c1…`, base `57e4a7d`: ready. The earlier findings are resolved, and it has no new ones.

- 2027-01-01, Ben approved the plan with both suggestions under "For Ben to decide", in the Claude Code session, at commit `48d2509`: relationships through `FLOAT` and `DOUBLE` foreign keys go, and the two rare name exceptions are accepted.

- 2027-01-01, Codex, read-only, code review, base `57e4a7d`, head `6c6c2de` (now `fa662a6`, with the same files): changes required. The page condition, cursors and marks are right, and no path uses a marked key. Findings:
  - P1, accepted by Ben, see below: a third name exception. Two unique indexes can want the same name in a connect, such as `(tax, rate)` and `(tax_rate)` for `byTaxRate`. If the first is no longer used, the second gets the name. Run on 0.14.2: such a connect fails with the fields of either index, in both orders, because the schema has the fields of one index and the server reads those of the other. So no request that works today changes its meaning, and the connect now works. Reserving the name would only keep it broken. Tested in both orders.
  - P1, fixed: the schema comparison accepted any loss with part of the keys hidden or writes denied, and left out arguments. Each setting now has an exact list of differences, with arguments, in `tests/integration/testdata/inexact_keys`. The same lists were checked against the schemas that 0.14.2 itself makes.
  - P2, fixed: tests for nulls in many-to-many lists in the unit tests, the number of warnings with filters, and the exact error for a null. The commit message and docs say where `FLOAT` paging is limited.
  - P3, fixed: a comment, two sentences in the docs, and the approved commit in this list.

- 2027-01-01, Codex, read-only, second code review, base `57e4a7d`, head `8fd9d9b`: ready, once Ben accepts the third name exception. It agrees that no request that works on 0.14.2 can change its meaning through it. Findings:
  - P2, fixed: the comparison treated the filters for `Float` and `Decimal` as one, and the paging tests didn't check the size of a page. The lists of differences stayed the same.
  - P3, fixed: a comment in the test.
- 2027-01-01, Codex, read-only, review of the changes since, commit `06c2114`, with the last entries here and the PR text: ready, with the same condition. P2, fixed: the release note also says to restart paging. P3, fixed: the skipped tests are listed below.

- 2027-01-01, Ben accepted the third name exception in the Claude Code session, at commit `cf38db2`, and approved pushing the branch and opening the PR.

## Outcome

Implemented as planned. GitHub Releases shows which version includes it.

- Integration tests on v8.5.5 and v8.5.8 without TiKV: 169 pass and 13 are skipped on each, because they need TiKV or a TiDB that nothing else uses. `just test-integration-local-full` on v8.5.5 with TiKV: all 182 pass. An earlier run of it, next to other test databases, hit the time limit after 150 tests had passed. Unit tests, lint and the race detector pass.
- The schemas were compared with those that 0.14.2 itself makes: five types, four filter settings, both versions. The differences are the ones in `tests/integration/testdata/inexact_keys`. The same tables with `DECIMAL` keys have no differences.
- The index measurement gave the same numbers as in Cost.
- 22 deliberate mistakes were tried, one at a time. Two weren't always noticed. Two new unit tests catch them.
- Not in the plan: a section for 0.15 in `docs/how-to/upgrade.md`, and the new comparison in `just update-schema-snapshot`.

Not covered: TiDB Cloud wasn't tested, and TiFlash wasn't tested with this change.
