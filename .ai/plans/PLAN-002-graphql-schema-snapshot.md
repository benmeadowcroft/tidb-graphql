# PLAN-002: GraphQL schema snapshot test

Status: Complete
Owner: Claude
Risk: Normal (tests only, so normally Light; this is the workflow trial from PLAN-001)
Last updated: 2026-12-28

## Objective

An unintended change to the structure of the generated GraphQL schema, for two representative
configurations, fails a test and shows up as a readable diff. An intended change is made visible in the
PR by updating a checked-in file.

## Background

Existing tests check chosen fields and queries. Nothing compares the whole generated schema, so a
renamed type, a changed nullability or a lost argument can go unnoticed.

A throwaway prototype against a four-table schema showed that:

- `graphql-go` v0.8.1 has no SDL printer, but its introspection query returns everything needed.
- 20 builds of the same schema gave 20 different introspection results, because type, field and enum
  value order comes from Go maps. After sorting, the printed output was the same in all 30 builds tried.
- Four tables printed to about 590 lines, so a snapshot is reviewable if the fixture stays small.

## Scope

Included:

- `internal/testutil/schemasnapshot` (new): turns a `graphql.Schema` into sorted SDL. Test use only.
- `tests/integration/schema_snapshot_test.go` (new): two snapshot tests.
- `tests/fixtures/schema_snapshot_schema.sql` (new), and `tests/integration/testdata/*.graphql` (new).
- `justfile`: an `update-schema-snapshot` recipe. `tests/README.md`: how to read and update a snapshot.

Excluded:

- Any change to production code. If a snapshot reveals a bug, it is reported and fixed separately.
- Making the `integration` job a required check. That is still a separate follow-up, and this test makes
  it more worthwhile, since GitHub alone won't block a merge on a snapshot failure until then.
- Behaviour that isn't in the schema: cursor and node ID encoding, scalar parsing, resolver results and
  what each role can see. The existing tests still cover these.
- Classifying a diff as breaking or not. The reviewer decides that.
- Auto-embedding vector columns, which need TiDB Cloud. Existing unit tests cover their fields.

## Design

**Go through the real pipeline.** The tests load SQL into TiDB and call `schemarefresh.BuildSchema`, the
same function the server uses. This covers introspection, junctions, relationships, naming and the
resolver together. It runs in the existing `integration` CI job and needs no new setup.

**Print what clients see.** The printer runs the standard introspection query, then prints types, fields,
arguments, input fields, enum values, union members, interfaces, directives, defaults, deprecations and
descriptions. Everything is sorted by name. `__` types and built-in scalars are left out. It fails, and
never prints a partial result, if the query returns errors, a type is nested deeper than the query
reaches, or a default value isn't a plain string, number or boolean. `graphql-go` reports list, enum and map
defaults wrongly, and no generated field has a default today.

**Two snapshots:**

1. *Single database*, with no namespace set, because setting one switches even a single database to the
   namespaced layout. One small fixture covers each category of generated output:
   - Every GraphQL type mapping, including enum, set, JSON and vector. UUID and one of two `tinyint(1)`
     columns are mapped through configuration (`UUIDColumns`, `TinyInt1IntColumns`).
   - Nullable, required and defaulted columns, a generated column, and table and column comments.
   - Single and composite primary keys, a unique key, a table without a primary key, and a view.
   - Indexed and unindexed columns, and a composite secondary index, since these decide the ordering inputs.
   - One-to-many, a pure junction and an attribute junction.
   - The vector column is on a table with a primary key. `VectorMaxTopK` is set and `VectorRequireIndex`
     is off, because the CI database has no TiFlash.
2. *Two databases with namespaces.* Two or three tables with a cross-database foreign key, to cover the
   prefixed type names and namespace root fields. Database names are random per run, so both namespaces
   are set explicitly.

Before comparing, each test checks its root shape: table fields directly on `Query` and `Mutation` for the
first, namespace fields for the second. It also fails if a database name appears in the output. Fixtures
name their constraints and indexes and state their defaults, so nothing depends on what TiDB fills in.

**Updating.** `just update-schema-snapshot` rewrites the files by setting `UPDATE_SCHEMA_SNAPSHOT=1`. A
missing file fails the test instead of being created. The failure message shows the diff, names the
recipe, and says that a change here is a public API change: High risk, and `!` in the PR title if it
breaks clients. The tests don't skip when a feature such as `VECTOR` is missing; they fail.

## Rejected options

- **Hand-written table definitions in a unit test.** Fast, and it would run in the required `test` job,
  but it skips introspection and has to repeat the steps in `BuildSchema`, which can then drift.
- **Mocking the introspection queries with `sqlmock`.** Several queries per table would tie the snapshot
  to query text and order.
- **Splitting `BuildSchema` so a unit test can start after introspection.** Changes production code on a
  protected path for the sake of a test. Reconsider if the integration route proves too slow.
- **Storing raw introspection JSON.** About 90 KB for four tables, and hard to review.
- **A third-party SDL printer.** Adds a dependency to replace a small, testable function.
- **Snapshotting the existing fixtures.** They change for other reasons, and overlap heavily.

## Steps

1. Write the expected SDL for a small hand-built schema by hand, then the printer that produces it.
2. Write the fixtures and the two tests. Generate the snapshots once, against standalone TiDB v8.5.5, and
   read them through by hand: a snapshot of a wrong schema would lock in the mistake.
3. Add the recipe and the `tests/README.md` section.
4. Run the checks below.

## Validation

- Printer unit tests pass in `just test-unit`. The output equals the handwritten SDL, which includes
  nested list and non-null wrappers, root types, arguments, input fields, defaults, descriptions,
  directives with arguments, deprecations, an interface, a union and an enum. Introspection errors, types
  nested too deeply, and list, enum and map defaults are each reported as errors.
- Both snapshot tests pass 10 times in a row (`-count=10`) and don't skip.
- With updates off, the same files match on a local standalone TiDB v8.5.5 and in the `integration` CI job,
  which uses the same version. A difference is explained before the snapshot is accepted, not worked
  around. TiDB Cloud and other TiDB versions are not checked, so a snapshot may differ there.
- Each of these temporary edits makes a snapshot test fail, and is then reverted: a renamed field, a
  nullability change, a removed argument, a changed SQL type mapping, and a table's fields missing from
  the un-namespaced root.
- `just fmt tidy vet lint test-race` passes, with no change to `go.mod` or `go.sum`.
- The two snapshot tests together take under 30 seconds in CI, by their own reported times.

## Reviews

- 2026-12-28 — Codex, read-only — plan review, pass 1, file SHA-256 `f29cea68…`, base `ee6766d` —
  changes requested. Five findings, all checked and accepted. P1: the single-database snapshot would have
  used the namespaced layout, and the printer checks didn't prove it was complete. P2: the fixture needed
  explicit mappings and indexes, the time limit had no baseline, and the cross-environment check was vague.
- 2026-12-28 — Codex, read-only — pass 2 (changes only), file SHA-256 `cca8a3a2…` — ready for approval. All
  five resolved. One new P2, checked and fixed since: list and enum defaults are misreported too, not just
  maps.
- 2026-12-28 — after pass 2, the TiDB Cloud check was replaced with local TiDB and CI, because the test
  database is local. Not re-reviewed.
- 2026-12-28 — Ben approved the plan in the Claude Code session, file SHA-256 `eb234a63…`, base `ee6766d`.

## Outcome

Built as planned on 2026-12-28, in PR #70.

Passed locally, against a temporary standalone TiDB v8.5.5:

- Printer unit tests, with the expected SDL written before the printer.
- Both snapshot tests, 10 times each, with no skips. They take about 0.3 seconds together.
- The full integration suite: 111 passed, and only the 8 `@asOf` tests skipped, as in CI.
- All five deliberate breaks were caught.
- `just fmt tidy vet test-race`, with `go.mod` and `go.sum` unchanged.

Passed in CI on commit `0bbf873`: every job that applied, including lint, which wasn't run locally because
`golangci-lint` isn't installed there. The snapshots generated locally matched, and the two tests took about
0.3 seconds together.

Differences from the plan:

- The single-database test sets `ScanViewsEnabled`. Views are left out by default, so the fixture's view
  would otherwise have tested nothing.
- The printer also rejects defaults of other Go number types, such as `int64`, which `graphql-go` reports as
  strings.
- The two snapshots are about 1,900 lines together, longer than the prototype suggested, because arguments
  are printed one per line to keep diffs small.
