# PLAN-026: Apply column filters to whole keys and to nested creates

Status: Complete
Owner: Claude
Risk: High (access control, data integrity, public GraphQL API)
Last updated: 2027-01-01 (UTC)

## Objective

`allow_columns` and `deny_columns` treat a key as a whole: a key with a hidden column isn't used. `deny_mutation_columns` also applies to
the foreign key column that a nested create fills in.

Released as a patch on its own, before PLAN-025, which is a breaking release and can reuse the mechanism. Servers without these column
filters don't change.

## Scope

- Included: primary keys and foreign keys with several columns, of which a filter hides some. Nested creates.
- Excluded: unique indexes, which are already left out if a column is hidden. Keys that are hidden completely, or have one column, which
  already count as no key. What a filter hides or denies otherwise.

## Design

1. **Primary keys.** If a filter hides some columns of a primary key, the table counts as one without a primary key, as it already does
   when the whole key is hidden. See the table below.
2. **Foreign keys.** If a filter hides any column of a foreign key, its relationships are left out, as they already are for a foreign key
   with one column. This applies to hidden columns on either side within a database, and to hidden columns on the referring side of a
   foreign key to another database. If the hidden column is on the other side there, the relationship stays, as today, because it uses all
   its columns. A many-to-many relationship also needs a usable key on both sides. An edge list needs a usable key on its own side and in
   the junction table, besides the checks it has today.
3. **Nested creates.** `nestedCreateInputForRel` returns nothing if `deny_mutation_columns` lists a column that the nested create would
   fill in from the parent. Both the schema and the resolver use this function. The check comes before its cache.
4. **Mark, don't remove.** `schemafilter.Apply` sets a flag on the table and the foreign key. `PrimaryKeyColumns` and `PrimaryKeyColumn`
   return nothing for a marked table. Relationships through a marked key are still built and named, and dropped at the end of `applyCore`
   in `internal/schemanaming`, so this change gives no relationship another name. Junction tables are classified as before.
5. **No query silently changes its meaning.** A query that worked before returns the same data or fails validation. A key column called `id`
   is still `databaseId`. If a marked table has another column called `id`, the type has no `id` field, because the node ID had that name.
   The type doesn't offer that column today either. The lookup, list and vector searches that a marked table loses keep their names from the
   vector searches of other tables. In two rare cases a field that was hidden behind another one appears under its name: the key column
   `databaseId` behind a relationship, and a namespace called `node` behind the lookup by node ID. Old queries for them fail validation.
6. **Warning.** Each build logs one warning per marked primary or foreign key, with the table and key name. Keys that are hidden
   completely give none, since nothing changes for them.

What goes and what stays for a table whose primary key is marked:

| Goes | Stays |
|---|---|
| `id`, `Node`, and `node` if no other table has a key | The type and its other visible columns |
| The list, lookup by key, aggregates and vector search | Lookups by a visible unique index |
| Create, update and delete | Nested creates from a parent, if the foreign key is usable and the input has a field left |
| To-many relationships to it, and connecting to it by `id` | To-one relationships that don't use the hidden column. Connects for them, if a visible unique index is left to select by |

An input can lose a connect field, or go if it has no fields left. A column that has to be set when inserting becomes required in the
input if it loses its last connect. One that can be null or has a default stays optional. If no query is left, the schema has the
placeholder `_schema`, as today.

### Decisions for Ben

- **Fields disappear in a patch release.** Affected tables lose the fields above. I suggest `fix:` without `!`, as the process asks for
  here, as a recorded exception to the rule on breaking changes, with a plain note in the PR and the changelog. Codex recommends the same.
- **What "denied" means.** I suggest that `deny_mutation_columns` covers every column filled in from a request, also through a
  relationship, as connects already do. The docs describe it as a limit on input fields. A server that expects nested creates to fill in a
  denied column loses those fields. Codex recommends the same.

## Rejected options

- Clear the primary key flag on the visible columns. A key column called `id` would change from `databaseId` to `id`, and some junction
  tables would become ordinary tables with new mutations.
- Use the hidden columns in `id` and cursors. They have to stay hidden, and encrypting them needs a key to manage, which is too much for a
  patch.
- Keep the lists and only remove updates and deletes. `id`, paging and relationships need a whole key too.
- Refuse to start. One filter such as `"*": ["*_secret"]` can match many tables, and the rest of the schema is fine.
- Drop relationships before they get names. Another relationship could then silently take over a name.

## Steps

1. Failing tests: the filter tests and integration tests below.
2. Points 1, 2, 4, 5 and 6.
3. Point 3.
4. Docs: `docs/reference/schema-filters.md` on keys with hidden columns and on nested creates, `tidb-graphql.yaml.example`, and the
   comment on `DenyMutationColumns`.

## Validation

The tests assert rows, schema and database state, and describe the new behaviour only.

- Unit tests in `internal/schemafilter` for which keys are marked: each column of a key hidden, by `deny_columns` and by `allow_columns`,
  on both sides of a foreign key. None are marked for a key that is hidden completely, or without a filter.
- Unit tests for the warnings: how many, and their attributes.
- Integration tests through `BuildSchema` for every row of the table above, with a pure and an attribute junction, two databases with the
  hidden column on either side, another column called `id`, foreign key columns that are required, can be null or have a default, connects
  with and without a unique index left, a nested input that loses its last field, and a schema with only one table. Every other field
  keeps its name and type, and the remaining relationships return the right rows.
- Two relationships that want the same name keep the names they had. Junction fields that compete for a name can already swap between
  builds. That doesn't change, and isn't tested.
- On both TiDB versions, without filters, and with filters that only hide columns outside keys, the schema is the same before and after.
- A nested create for a denied foreign key column isn't offered, for one-to-many and edge lists. It stays when another column is denied.
- Unit tests, `just lint`, and the integration suite on TiDB v8.5.5 and v8.5.8.
- A trial of this design, without the warnings, passed the existing integration suite (152 passed, 13 skipped, 0 failed, half on each
  version). Its schemas differed only as described in 13 filter settings that hide or deny part of a key, and were the same without
  filters.

### Results, 2026-12-31

- The new tests failed on the unchanged code, except those for behaviour that stays. They pass on v8.5.5 and v8.5.8. Nine deliberate
  faults in the change, one at a time, each made at least one test fail.
- Integration suite on each version: 159 passed, 0 failed, 13 skipped. Three of those need a disposable server, and passed on both when run
  with `TIDB_DISPOSABLE=true`. The other 10 are `TestAsOf*`, which need TiKV and PD. This change doesn't affect historical reads.
- Unit tests pass and `just lint` has no issues.
- Compared with 0.14.1, the schema is the same in the 6 settings without a partly hidden key or a denied parent column, and differs only as
  described in the other 13.
- Not tested, because it can't happen: a nested input that loses its last field. A connect is only offered if its columns are inputs too.

## Reviews

- 2026-12-31, Codex, plan review: changes required. One P1 on this scope: a column called `id` could take over the name of the node ID
  (fixed, point 5). Three P2s: the claim about names was too broad, the list of schema changes was incomplete, and the warning also covered
  keys without a change (all fixed). One P3: the example configuration (added). Wording was shortened as suggested.
- 2026-12-31, Codex, second plan review: changes required. Two P2s on connects and required columns, fixed in the text and added to the
  tests.
- 2026-12-31, Codex, third plan review: ready for approval, no new findings.
- 2026-12-31, Ben approved the plan with the decisions above as suggested, in the Claude Code session.
- 2026-12-31, Codex, first code review: changes required. A table whose key isn't used now also keeps the names of its vector searches from
  other tables (point 5). The tests compare the complete list of lost fields and the `Node` types, check that each field and request works
  without the filter, and cover more allow lists and a key with three columns.
- 2026-12-31, Codex, second code review: changes required. The other fields that are left out keep their names from
  vector searches too (point 5). The tests list every type and field that goes, and check that two databases give no new fields. The docs
  say what differs if the whole key is hidden. All checks above were repeated with the same results.
- 2026-12-31, Codex, third code review: the earlier findings are resolved. Two P1s: the two rare cases in point 5. Both
  were reproduced on both TiDB versions, and old queries fail validation.
- 2026-12-31, Ben waived these two P1s and agreed to the new wording of point 5, in the Claude Code session. Reserving the two names
  would make the key column and the namespace unreachable. The code didn't change after the third review.
- The branch was squashed before its first push, so these reviews name no commits.

## Outcome

Implemented as planned and code reviewed on 2026-12-31. GitHub Releases shows which version includes it.

Not covered:

- The two rare name cases in point 5.
- TiDB Cloud wasn't tested. Historical reads and TiFlash weren't tested locally with this change.
