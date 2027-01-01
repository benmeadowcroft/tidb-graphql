# PLAN-027: Use the table and columns that a foreign key names

Status: Complete
Owner: Claude
Risk: High (data integrity, SQL: which rows are read and linked, public GraphQL API)
Last updated: 2027-01-01 (UTC)

## Objective

Every relationship reads, filters and writes the table and columns that its foreign key names, also with several databases.

## Scope

- Included: many-to-many and edge-list relationships, relationship filters, connects, how the table of a relationship is found, and when the
  schema is refreshed.
- Excluded, and the same as today:
  - Many-to-many relationships across databases. The docs list them as unsupported.
  - Which tables count as junction tables, and those whose foreign key has another number of columns than the primary key of its table.
  - Foreign keys across databases that refer to a column hidden by a filter.
  - The order in which two junction tables get a name that both want.

## Design

1. **Columns.** Many-to-many and edge-list relationships use the columns that the foreign key names, in its order. If several rows share
   the value, a link belongs to all of them, as in the database. If a filter hides one of the columns, the fields on both sides are left
   out, or for an edge list the field on that side, as in point 3.
2. **Connects.** If an `id` doesn't contain all columns that the foreign key needs, the row is read first, in the same transaction. That is
   one more query, only in this case. If there is no such row, or a needed column is null, the connect fails with an `InputValidationError`
   and nothing is saved. The rule for null applies to all connects, and to nested creates whose new parent row has the null.
3. **Junction tables with a foreign key to another database.** The junction keeps the referenced database. If it isn't its own, the
   many-to-many fields on both sides are left out. For an edge list, only the field on that side is. They are marked with the existing
   `UnusableKey`, so they still take their names and nothing else gets them. The log has a warning.
4. **Tables are found by database and name,** in the resolver, in relationship filters and in the check that filters use an index. The case
   of the database name doesn't matter, as in TiDB. If the table isn't in the schema, the field is left out. Only relationships without a
   database, which exist in tests, are still found by name alone.
5. **Schema refresh.** The fingerprint includes the referenced database of a foreign key.
6. **Foreign keys read from `SHOW CREATE TABLE`** keep all their columns. TiDB v8.5.5 and v8.5.8 don't need this fallback.

`ForeignKey.ReferencedDatabase` keeps the value that TiDB reports, so filters, junction tables and names work as before.

### What changes in the schema

A field that goes takes its connect, nested create and filter with it. An input can lose its last connect, and a column that has to be set
then becomes required, as in 0.14.2. Apart from the last two rows, nothing is added or renamed.

| Case | Change |
|---|---|
| No foreign keys to other databases, and database names in the same case as in the configuration | None |
| Junction table with a foreign key to another database | The fields in point 3 go, if they exist today |
| Foreign key to a table that isn't in the schema | Its field goes, if it exists today |
| Database name in another case than in the configuration, and a junction's referenced column is hidden | The fields in point 1 go |
| Database name in another case, and two tables with the same name | A to-one field gets the type of the table that its foreign key names, also in its filter and connect. If only one of the tables has a usable key, the connect can appear or go, and the column becomes optional or required |
| TiDB versions that need point 6 | A one-to-many field for part of a key goes, and another relationship can get its name. A to-one field uses the whole key, so its connect can appear or go, and the columns of the key become optional or required |

### Decisions

- **Release:** in 0.15.0, together with PLAN-025. Ben decided this on 2027-01-01, after PR 98 was merged. The release PR waits for this change.
- **Title:** `fix:`. Ben accepted the changes in the table above. 0.15.0 is a breaking release anyway, and the
  changelog and the upgrade guide name them.

## Rejected options

- **Support many-to-many across databases.** It adds fields, so it isn't for a patch.
- **Treat junction tables with a foreign key to another database as ordinary tables.** It would add types and mutations, and rename fields.
- **Leave out junction relationships that don't use the primary key.** Simpler, but they can just work.
- **Change the database names of foreign keys to the configured ones.** It changes what filters hide and adds fields.

## Steps

1. Tests below, failing first.
2. Points 1 and 2 together, then 3, 4, 5 and 6.
3. Docs: `docs/reference/graphql-schema.md` and `docs/reference/configuration.md` on the columns, junction tables and several databases.

## Validation

The tests assert rows, schema and database state, and describe the new behaviour only. Most go through `BuildSchema`.

- **Columns:** a pure and an attribute junction whose foreign key names the primary key, another unique column, one that can be null, an index
  that isn't unique, and two columns in another order than the primary key. For each: both directions, first and last pages, with and without
  batching, counts and other aggregates, and filters with `some` and `none`.
- **Writes:** connects by `id` and by a unique column, for many-to-many, to-one and nested inputs. Nested creates. A parent whose key comes from a
  default. No such row, and a null in one of several columns: an error, and earlier writes of the mutation are undone. The stored
  link is checked in the table.
- **Several databases:** the same tables in two databases, with different indexes, for all four kinds of relationship. Foreign keys to another
  database, which is configured, isn't, or has its table hidden, with and without a table of that name in the own one. Database names in another
  case, also with filters that hide a referenced column, completely or in part, and with a usable key in only one of two tables of the same name.
- **Names:** relationships that compete with one that is left out keep their names and rows, over repeated builds.
- **Unit tests** for the marks and the warning, finding tables, the fingerprint and point 6. Role schemas are built the same way and get one test.
- **Schemas** compared with 0.14.2, with types, arguments and required inputs: only the differences in the table.
- Each part of the change is broken on purpose, one at a time, and a test has to notice.
- `just fmt tidy vet lint test-race`, and the integration suite on TiDB v8.5.5 and v8.5.8, and on v8.5.5 with TiKV.

Not covered: TiDB Cloud and TiFlash.

## Reviews

- 2027-01-01, Codex, read-only, plan review of a first draft against `57e4a7d`: changes required. The design is right. Findings:
  - P1, fixed: changing the database names of foreign keys could change what filters hide and which tables are junction tables. They now keep
    their value, and the case is ignored when finding a table. That also settles its P1 on other schema changes, and one on names.
  - P1, fixed: a connect to a row with a null in a needed column. See point 2.
  - P1, not in this plan: a hidden column that a foreign key from another database refers to. Checked before and after the change: schema and
    results are the same.
  - P2, fixed: what a link to a shared value means, tests for names over repeated builds, and the wording.
  - P2, rejected: failing when a many-to-many query doesn't find its junction table. It can't happen with a schema from `BuildSchema`, the
    query has the right database then too, and two unit tests rely on it.
  - P3s, fixed. Separate finding on the schema refresh: included as point 5.
- 2027-01-01, Codex, read-only, second plan review: changes required. The other findings are resolved. Findings:
  - P1, fixed: a junction whose referenced column is hidden, with the database name in another case, would have used that column. See point 1.
  - P1, fixed: the table of schema changes missed the last two rows' connects, required columns and names.
- 2027-01-01, Codex, read-only, third plan review: one P1 left, on two rows of the table of schema changes. Fixed in the text. The design has no
  open findings.
- 2027-01-01, Codex, read-only, check of that fix, file SHA-256 `2500cbd2…`: ready for Ben's approval.
- 2027-01-01, Ben: approved with both suggestions. PR 98 was merged at 18:02 UTC the same day, before this work started, so Ben moved
  this to 0.15.0. The design is unchanged, and the work starts from `b517bc1`.
- 2027-01-01, Codex, read-only, code review of `3389409`: changes requested. Findings:
  - P1, fixed: a new row with a null in a column that the others refer to gave a `ConstraintError`. It is now checked first, like a connect. For
    one-to-many relationships that allow null, the new rows were saved without a link. That is refused too.
  - P1, fixed: the read tests didn't use batching. They now run with and without it, and count statements.
  - P2, fixed: tests for a name that depends on a relationship that is left out, for the extra read and its transaction, for aggregates of edge
    lists, and for nested connects by a unique column. The text on single databases, here and in the upgrade guide.
  - P2, fixed: the results below are for this branch, not the prototype.
  - P3s, fixed: the level of the warning, and wording.
- 2027-01-01, Codex, read-only, second code review, of `094c081`: all findings resolved, none new. Ready for Ben's approval once the TiKV
  results were in.

## Outcome

On `fix/foreign-key-columns`, based on `b517bc1`:

- The integration suite passes on TiDB v8.5.5 with TiKV (all 192 tests), and on v8.5.5 and v8.5.8 without it (178 each, 14 need the full stack).
  Unit tests, race tests and lint pass.
- Complete schemas compared with `b517bc1`, with arguments and required inputs, for 15 setups on both versions: nothing is added. Fields go in 5
  of them, which are the junction table, hidden column and missing table of the table above. The last two rows are covered by tests instead.
- Each part of the change was broken on purpose, one at a time, 23 in all. A test noticed each.
- Not tested: TiDB Cloud and TiFlash.
