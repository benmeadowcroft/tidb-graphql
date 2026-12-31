# PLAN-021: Use the stored value of BIT and tinyint(1) keys

Status: Complete
Owner: Claude
Risk: High (data integrity, and the public GraphQL API: node IDs and cursors)
Last updated: 2026-12-30 (UTC)

## Objective

A key read from a row finds that same row again, whatever its value. This holds for relationships, node IDs, cursors and writes, with `BIT` and `tinyint(1)` columns.
Fields keep their types, and existing node IDs and cursors for `tinyint(1)` values 0 and 1 don't change.

## Scope

- Included: values scanned from `BIT` columns and from `tinyint(1)` columns shown as `Boolean`, and everywhere the server uses them again. Node IDs and cursors for
  unsigned integers above 2^63-1, which fail in the same function.
- Excluded:
  - **The type of wide `BIT` columns.** They stay `Int`, so a value above 2^31-1 still can't be shown. Changing the type would break clients.
  - **Filters and lookups by a Boolean.** `eq: true` still means `= 1`, so it doesn't match 2.
  - **IDs and cursors for `UUID`-mapped keys, and cursors for binary keys.** The IDs always fail with an error. The cursors nearly always do,
    but if a key's bytes happen to be valid base64, the next page starts in the wrong place. The cause is different, so this is separate work.
  - **`SET` keys.** They fail with an error in batches (PLAN-018) and need their own fix.

## What happens today

`scanRows` converts each value for display, and the converted value is then used as the key. For `tinyint(1)`, everything except 0 becomes `true`, which is sent back as 1.
`BIT` bytes become text, which the database reads as another number. Tried on `5cd26ed` with TiDB v8.5.5 and v8.5.8, with the same results on both:

| Path | `tinyint(1)` other than 0 and 1 | `BIT` |
|---|---|---|
| Relationships, batched or not, with their counts and aggregates | The rows of 1 | The rows of 0, of another key, or none |
| Find, update or delete by `id` | Acts on row 1, and reports success | An error. If the bytes are digits, another row: 49 is the character `1`, so it finds row 1 |
| Paging by cursor, also when only `orderBy` uses the column | Repeats rows and never ends | An error |
| `connect` by another unique key | Stores 1 as the foreign key | Correct |
| Selecting the column | Correct | Null, or an error if it can't be null |

`INT` keys, and `tinyint(1)` mapped to `Int` by `tinyint1_int_columns`, are correct. For `BIGINT UNSIGNED` above 2^63-1, the `id` and cursor fail with an error.

## Design

1. **The row holds the stored value.** `convertColumnValue` returns an `int64` for a Boolean column and a `uint64` for `BIT`, read from its big-endian bytes. A value it can't read
   as an integer is handled as today. The `Boolean` scalar already shows 0 as `false` and any other integer as `true`. `UUID` columns already work this way. Every later use of the row is then right without
   changing the resolvers.
2. **Node IDs and cursors.** For a Boolean column, 0 and 1 are still written as `false` and `true`, so those IDs and cursors stay the same. Any other value is written as its number. One helper in
   `internal/nodeid` does this for the four places that write them: the `id` field, mutation results, connection cursors and vector search cursors.
3. **Reading them back.** `ParsePKValue` returns `false` and `true` as 0 and 1, and a number as itself instead of as `true`. Integers that don't fit `int64` are read as
   `uint64`, but only for `BIT` and unsigned columns. A signed column still refuses them.
4. **Old values that were wrong.** An old ID or cursor for a `tinyint(1)` value such as 2 says `true`, exactly like the one for 1, so it still means 1. Clients have to fetch it again. An old `BIT` ID holds text where new
   ones hold a number, so text is refused for `BIT`, and an old ID can't change the wrong row. Cursors hold all values as text, so an old one for 49 would look like a new one for 1. New ones write `BIT` values as
   `unsigned:49`, and anything without that prefix is refused. The prefix is longer than the 8 bytes a `BIT` can hold, so no old cursor can match it.
5. **Batches.** `keyCast` returns `UNSIGNED` for `BIT`, so that the values joined in a batch are compared as numbers. `EXPLAIN` shows the index on the `BIT` column still being used, for batches and single lookups.
6. **`min` and `max`** of a `BIT` column use the same conversion. They return null today.

**Type mappings.** The settings in `type_mappings` match by table and column, so a key and its foreign key can be mapped differently. They can also change while clients hold IDs and cursors.

7. **Mixed mappings.** The stored value doesn't depend on the mapping, so relationships and `connect` are right for every mix of `Boolean` and `Int`. Today they are only right when the
   side that the value is read from is `Int`. `BIT` can't be mapped to another type.
8. **`Int` changed to `Boolean`.** Old IDs and cursors hold numbers and keep working. Today 2 finds row 1.
9. **`Boolean` changed to `Int`.** Old IDs and cursors that say `true` or `false` are refused with an error, as today. An old `true` can mean any value except 0, so guessing could pick the wrong row. Numbers,
   which the fix writes for values such as 2, keep working.
   The field's type changes too, so clients have to change anyway. The docs will say so.
10. **`UUID`.** `uuid_columns` can't match `BIT` or `tinyint(1)` columns, and rows already hold the stored value, so nothing changes. The separate faults in `UUID` IDs and binary cursors stay
    as they are.

What clients can notice: the corrected results, `BIT` fields that now show their value, and new IDs for `tinyint(1)` rows other than 0 and 1 and for `BIT` rows. The stored number of a `tinyint(1)` key or
sort column can now be read from the `id` or cursor, as it can for every other integer type.

**Release.** Title: `fix: use stored values for BIT and tinyint(1) keys`, as a patch. The PR description lists what clients can notice, and tells anyone who wrote through such keys to check that data.

## Rejected options

- **Keep the display value in the row, and the stored value beside it under a private name.** Rows stay as they are, but every place that uses a key has to choose the right one, and one that is missed is wrong without an
  error. There are at least ten, in relationships, batches, IDs, cursors and nested writes.
- **Write every `tinyint(1)` ID as a number.** Simpler, but it changes the ID of every row with such a key, including the ones that are right today.
- **Only for `BIT`: leave cursors without a prefix.** An old cursor would repeat rows once, which is no worse than today, but the prefix costs only a few lines.
- **Refuse `tinyint(1)` keys other than 0 and 1.** The data is valid in the database, and reading it would become an error.
- **Map `tinyint(1)` keys to `Int` by default.** It breaks clients. The setting stays available.
- **Fix only relationships**, as first described. The writes to the wrong row have the same cause and are worse.

## Steps

1. Add the failing integration and unit tests.
2. Change the conversion, the ID and cursor values, and the batch cast.
3. Correct the existing tests that expect the old values: the `bit` and `boolean` cases of `TestBatchKeyTypes` and `TestBatchKeyCasts`, `TestConvertColumnValue_BooleanCoercion` and
   `TestParsePKValue_BooleanNumeric`.
4. Update `docs/reference/graphql-schema.md`: add `bit` to the type mapping, and say how these keys appear in IDs and that a Boolean filter doesn't match values other than 0 and 1. In `docs/reference/configuration.md`, say that changing a `tinyint(1)`
   mapping from `Boolean` to `Int` makes existing IDs and cursors invalid where they hold `true` or `false` for that column. Also say that old `BIT` cursors are refused, so paging has to start again.

## Validation

Each row in the test data has its own label, and the expected labels are written out, so a wrong match can't look right. Keys: `tinyint(1)` -1, 0, 1, 2 and 3; `BIT(1)` 0 and 1; `BIT(8)` 0, 1, 2, 49 and 200;
`BIT(64)` 1 and the two largest values; `BIGINT UNSIGNED` with the two largest values; and a composite key with a `tinyint(1)` column.

- **Relationships.** One-to-many, many-to-one, many-to-many, edge list and nested, with `totalCount` and aggregates, batched and not, with prepared and interpolated parameters. Batches run no more
  statements than today.
- **IDs.** Every row is found, updated and deleted by its own `id`, and no other row changes. `node(id:)` works too. The IDs of `tinyint(1)` 0 and 1 are compared with fixed strings from today. An old `BIT` ID is refused,
  including one whose bytes are digits. Values just below and above 2^63-1 and 2^64-1 are tried for `BIT`, unsigned and signed columns.
- **Cursors.** Pages of one row visit every row once, forward and backward, ordered by the key and by another column. A fixed `tinyint(1)` cursor from today still works for 0 and 1, and an old
  `BIT` cursor is refused. Vector search pages the same way, over rows at the same distance.
- **Mappings.** Relationships and `connect` for all four mixes of `Boolean` and `Int` on the two sides. IDs and cursors from each mapping, used under the other: from `Int` they find the same rows. From `Boolean`, new
  ones for 2 find the same row under `Int`, and `true` and `false` are refused.
- **Writes.** `connect` by `id` and by a unique key, nested creates and many-to-many connects store the right foreign key.
- **Duplicates.** Several parents with the same key share one batch entry and all get the same rows. Parents with 1 and 2 don't share one.
- **Column access.** For a role that can't see a column used by a relationship or as a key, the schema and the results are the same as before.
- **Display.** `tinyint(1)` fields still show `true` and `false`, and null stays null. `BIT` fields, `min` and `max` show the number.
- **Nothing else changes.** The other cases of `TestBatchKeyTypes` and all other tests pass unedited.
- `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass, and the new tests also pass on v8.5.5 and v8.5.8.

A throwaway version of this design, outside the repository, got every one of 222 checks right on both TiDB versions. They cover most of this list, but not edge lists, nested creates, many-to-many connects, `node(id:)`,
backward paging, old IDs and cursors, `min` and `max`, or what the review added. A further test of the mappings behaved as described above, on both versions.

## Reviews

- 2026-12-30, Codex, read-only, plan review, file SHA-256 `74ff6b83…`, base `5cd26ed`: changes required. It would choose the same main design. Findings:
  - P1, waived by Ben: an old ID for `tinyint(1)` row 2 still changes row 1, because it is identical to the ID of row 1. Refusing `true` and `false` would prevent that, but
    makes every existing ID with such a key invalid, including the correct ones.
  - P1, fixed: an old `BIT` cursor for 49 looks like a new one for 1. New ones have a prefix.
  - P2, fixed: the `uint64` fallback applied to signed columns too.
  - P2, fixed: tests for vector search cursors, roles with restricted columns and parents with the same key were missing.
- 2026-12-30, Ben waived that P1 in the Claude Code session: "I am okay with keeping old IDs, issues will be rare, we are pre 1.0.0 and experimental so adoption is low." This doesn't approve the plan.
- 2026-12-30, Ben asked whether the plan allowed for type mappings that change with the configuration. It only partly did. Points 7 to 10 and their tests were added.
- 2026-12-30, Codex, read-only, review of the changes, file SHA-256 `7435a9ae…`, base `5cd26ed`: the earlier findings are resolved and the mappings are covered correctly. Changes required for two statements in the
  plan, both fixed without changing the design. P2: binary cursors don't always fail with an error. P3: only IDs and cursors that hold `true` or `false` become invalid under `Int`.
- 2026-12-30, Ben approved the plan in the Claude Code session, file SHA-256 `9a327238…`, base `5cd26ed`.
- 2026-12-30, Codex, read-only, code review of `5cd26ed...e6a8cd1`: ready, with no defects in the fix. Three small findings, all fixed: every owner in the tests had the same number of pets, no test used a
  database role that can't read a key column, and a sentence in the docs was too broad.
- 2026-12-30, Codex, read-only, code review of the change since, `e6a8cd1...541fad6`: ready, with no findings.

## Outcome

Implemented as planned and code reviewed on 2026-12-30. GitHub Releases shows which version includes it.

One detail was added during the work: a `BIGINT UNSIGNED` key above 2^63-1 is written in an ID as text, as it was before, by mutations as well as queries. Otherwise a delete returned a different `id` from the one it was given.

Passed locally, on an Apple silicon Mac:

- The new integration tests failed before the change, on v8.5.5 and v8.5.8, apart from the `INT` control, `BIGINT UNSIGNED` relationships, and the role test, which was added after the change. They pass on both versions after it.
- Nine deliberate mistakes, one at a time, each made at least one test fail. The cast in batches and the refusal of large values for signed columns are caught by unit tests only.
- `just fmt tidy vet lint test-race`, with no dependency change.
- `just test-integration-local-full`, with TiKV and PD: all 154 passed and none were skipped.

Existing tests changed only where the plan said: the `bit` and `boolean` cases of `TestBatchKeyTypes`, the `bit` case of `TestBatchKeyCasts`, and the two unit tests that expected `true` and `false`.

Before v8.5.6, TiDB refuses a role even the columns that it was granted, so there the role test can only check that everything is refused. `docs/how-to/db-user-for-roles.md` already says this.
