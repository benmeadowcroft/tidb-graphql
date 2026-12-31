# PLAN-022: IDs, cursors and writes for UUID, binary and time keys

Status: Complete
Owner: Claude
Risk: High (public GraphQL API: IDs and cursors. Data integrity: which row a mutation reads and connects)
Last updated: 2026-12-31 (UTC)

## Objective

For `UUID`, binary, date-time and `YEAR` columns, the `id` and the cursor that the server gives for a row find that row again, and a `UUID` key can be created and connected like any other key.

## Scope

- Included:
  - Node IDs with a `UUID` or `YEAR` key, wherever an ID is read: lookup, `node(id:)`, update, delete and `connect`.
  - Cursors that hold a binary value (mapped to `UUID` or not), a `UUID` stored as text, or a time with a fraction of a second. This covers keys, `orderBy` columns and vector search.
  - Creating a row with a binary `UUID` key, and connecting rows through a `UUID` foreign key.
- Excluded:
  - Cursors for `ENUM`, `SET` and `FLOAT` columns, and IDs with a `SET` key. The value is written correctly or could be, but the SQL comparison doesn't match the sort order, so it needs a change in the planner that keeps
    the index in use. To be planned separately.
  - Paging by a nullable column, which stops at the nulls. Also separate.
  - Filters and `set`, which already accept a `UUID` in any common form and store it in lowercase.

## What happens today

Run on TiDB v8.5.5 and v8.5.8 at `44e2f4e`, with the same results. 20 column types were tried as a key and as an `orderBy` column, in pages of one row in both directions. `INT` was the control.

| Case | Result |
|---|---|
| `UUID` key, `BINARY(16)`, `VARBINARY(16)` or `CHAR(36)` | The `id` from a query is refused everywhere. It holds base64, and the reader expects the UUID's text |
| `UUID` key as `BINARY(16)`: create | `InternalError`, and nothing is stored. The new row is looked up by the text from the input instead of the stored bytes |
| `UUID` foreign key: `connect` by a unique key | Refused with "uuid value must be a string", because a stored value goes through the check for client input |
| `BINARY`, `VARBINARY`, or `UUID` stored as binary: cursor | The second page is an error, because raw bytes are damaged in JSON |
| `VARBINARY` with bytes that are valid base64, such as `YQ==` | No error, but rows are skipped or repeated |
| `DATETIME(6)`, `TIMESTAMP(6)`: cursor | No error. The fraction is dropped, so ascending pages repeat a row forever and descending pages skip rows |
| `UUID` stored as text in uppercase: cursor | No error. It is changed to lowercase, so with the default case-sensitive collation rows are skipped or repeated |
| `YEAR` key | The `id` is refused. It holds a number, and the reader expects text |

`INT`, `DATETIME` without a fraction, `DATE`, `TIME(6)`, `DECIMAL`, `DOUBLE` and `VARCHAR` are right.

## Design

As in [PLAN-021](PLAN-021-stored-keys.md), IDs and cursors hold the stored value, and that value is never treated as client input. The changes stay in the functions that plan introduced, plus the mutation code.

**IDs**

1. A `UUID` stored as binary keeps the ID it has today, the base64 of its bytes. `ParsePKValue` accepts that as well as the UUID's text. The two can't be confused, because base64 of 16 bytes has 24 characters and a UUID's text has at least 32.
2. A `UUID` stored as text is written as the stored text, `["Texts","12345678-…"]`, however it is spelled. This is the form that the reader, and an unmapped column, already use. Today's ID for these rows, base64 of the text, is still
   refused, as it is everywhere today.
3. For a `UUID` stored as text, `ParsePKValue` returns the text it was given, once it is known to be a UUID. It no longer changes it to lowercase with hyphens, because the stored value may be spelled another way.
4. `YEAR` is read as an integer.
5. So an ID doesn't depend on whether the column is mapped to `UUID`, and adding or removing the mapping keeps the IDs that were right.

**Cursors**

6. A binary value is written as its base64, with no marker. The reader already expects that. Nearly every old cursor for a binary column is still refused, as today, because its bytes aren't valid base64. One that happens to be valid base64 is misread,
   as today, so paging can resume in the wrong place. That can happen only with a cursor from before the upgrade, and not for a binary `UUID`, whose length would be wrong. Ben accepted this.
7. Times are written with their fraction (`RFC3339Nano`). A time without a fraction gives the same text as today, and the reader already accepts both.
8. A `UUID` stored as text is written as it is today, and point 3 fixes the reading.

**Writes**

9. In a create, `connect` still puts the key in the same map as the client's scalar fields, so the checks for required columns, and for two inputs that give the same column, stay as they are. The key is marked as a stored value, and the input
   conversion checks that a marked `UUID` is one, as today, and then keeps its bytes or spelling. The check matters when only the foreign key is mapped to `UUID`, because the parent's key can then be any text. Every other type is converted
   as today, which `SET` needs. Nested creates use the same code.
10. A created row is looked up by the values that were inserted, not by the input.

**What clients can notice**

- IDs and cursors that the server gives today, and that work, stay the same and keep working.
- The `id` of a row whose `UUID` is stored as text changes. No operation accepts the old one, today or afterwards. A client that caches by `id` sees a new one.
- A hand-written ID or cursor for a `UUID` stored as text is used as it is spelled. Today it is changed to lowercase with hyphens first. So one that works today can find nothing, or another row if the table has the same `UUID` in both spellings.
- Filters and unique selectors, such as `where: { code: { eq: … } }`, still change a `UUID` to lowercase with hyphens. So they still miss a row stored in another spelling, unless only the case differs and the collation ignores case. The docs will say so.
- A cursor that lost its fraction is still accepted and resumes where it does today. The cursors after it are right.

The PR title is `fix:`, as Ben decided. The description lists these points.

## Rejected options

- **Mark new binary cursors,** with a prefix (the first draft) or with a cursor version of their own (Codex's choice). A version is the only one of the three that never misreads an old cursor. Ben chose plain base64 because it is the simplest, and he doesn't
  expect such cursors to exist in practice.
- **Accept today's ID for a `UUID` stored as text.** It has never worked, and recognising it needs a rule for each spelling.
- **Write every `UUID` as its text, for binary storage too.** Easier to read, but it changes more IDs, and they would depend on the mapping.
- **Add connected keys to the `INSERT` separately** (the first draft). Two relationships that share a column could then overwrite each other, and `SET` keys would miss a conversion they need.
- **Let the input conversion accept bytes, for `connect`.** A stored uppercase `UUID` read from an ID would still be changed to lowercase.
- **Fix `ENUM`, `SET`, `FLOAT` and nulls here.** They need different SQL, and a check that the index is still used. This plan would become much larger.

## Steps

1. Add failing integration tests for everything in Validation, and unit tests for the formats.
2. IDs and cursors: points 1 to 8, in `internal/nodeid` and `internal/cursor`.
3. Writes: points 9 and 10, in `internal/resolver/mutation.go`.
4. `TestParsePKValue_UUIDText` expects lowercase from an uppercase ID. Change it to expect the same text. No other existing test should need a change.
5. Docs: in `docs/reference/graphql-schema.md`, how these keys are written in an ID, and that a hand-written ID needs the stored spelling, and that filters and unique selectors look for a `UUID` in lowercase with hyphens.

## Validation

New tests check the rows and the stored data, not only that there is no error. They run on v8.5.5 and v8.5.8.

- **Paging.** Every included type, as a key and as an `orderBy` column, forward and backward in pages of one, visits each row once. Values include UUIDs in uppercase and without hyphens, empty and base64-like `VARBINARY`, bytes that aren't valid UTF-8, and times that
  differ only in the fraction. Also vector search at equal distance with a binary key, and a composite key.
- **IDs.** Each row is found, updated, deleted and connected by its own `id`, `node(id:)` works, and no other row changes. Query, create, update and delete return the same `id` for a row.
- **Existing IDs and cursors.** Fixed strings from today: the IDs of a binary `UUID` and of unmapped `Bytes` find their rows, and are still what the server gives. A cursor for a whole second is unchanged. An old cursor for a binary `UUID`, and one with
  bytes that aren't base64, are refused.
- **Mappings.** IDs and cursors from a mapped column work when it is unmapped, and the reverse, for binary and text storage.
- **Writes.** Create, create with children, `connect` by `id` and by a unique key, `connect` in a nested create, and many-to-many `connect`, for `UUID` keys that are binary, lowercase, uppercase and without hyphens. `connect` by a unique key with a `SET` key.
- **Only one side mapped.** `connect` by `id` and by a unique key, with only the key or only the foreign key mapped to `UUID`, for binary and text storage. If the parent's key isn't a UUID and the foreign key is mapped, it is refused.
- **Checks that must stay.** Two `connect` fields that share a column are refused, with the same and with different values, in a create and in a nested create. So is a `connect` with a scalar for the same column, and a missing required key. When a nested
  create or a many-to-many `connect` fails, nothing is stored.
- **Bad input.** An ID that isn't a UUID, or has base64 of the wrong length, is refused.
- **Nothing else changes.** All other tests pass unedited, including the ones from PLAN-021.
- `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version of this design, outside the repository, put every case in the table right on both versions, along with the writes. `connect` with a `SET` key works, and two `connect` fields that share a column are refused, both as on `main`. The unit
tests all passed except the one in step 4. It didn't cover vector search, composite keys, `node(id:)`, `connect` without hyphens or with one side mapped, or shared columns and failures in nested creates.

## Reviews

- 2026-12-31, Codex, read-only, plan review, file SHA-256 `7a246d89…`, base `44e2f4e`: changes required. It would choose the same design except for cursors, where it would give those with a binary column their own version. Findings:
  - P1, waived by Ben: an old binary cursor could be misread. It was about a prefix that could collide. The prefix is gone, and the risk that remains is described in point 6.
  - P1, fixed: two `connect` fields that share a column could overwrite each other. The existing check is kept, and tested.
  - P1, fixed: skipping the conversion for every connected value would break `SET` keys. It is skipped for `UUID` only.
  - P2, fixed: UUIDs stored without hyphens were missed, and the limits of filters weren't stated.
  - It also suggested a `fix!:` title. Ben decided on `fix:`.
- 2026-12-31, Ben decided in the Claude Code session: "yes, use plain base64". He had been told that an old binary cursor could occasionally resume in the wrong place after the upgrade. He also agreed to the wider scope. This doesn't approve the plan.
- 2026-12-31, Codex, read-only, review of the changes, file SHA-256 `128e3497…`, base `44e2f4e`: changes required. The earlier findings are dealt with. Both new ones are fixed as it asked:
  - P1: with only the foreign key mapped to `UUID`, `connect` could store a key that isn't a UUID. The check stays.
  - P2: two statements about what clients notice were too broad, on hand-written IDs and on filters.
- 2026-12-31, Ben approved the plan in the Claude Code session, file SHA-256 `37a18d67…`, base `44e2f4e`.
- 2026-12-31, Codex, read-only, code review of `44e2f4e...bb347ff`: changes required. One P1, fixed: the parent's key in a nested create, and both keys in a many-to-many `connect`, were stored without the UUID check. `main` didn't check them either.
- 2026-12-31, Codex, read-only, code review of the change since, `bb347ff...378925a`: ready, with no findings.

## Outcome

Implemented as planned and code reviewed on 2026-12-31. GitHub Releases shows which version includes it.

Two effects of the code review's fix weren't in the plan:

- A nested create or a many-to-many `connect` is now refused if it would store text that isn't a UUID in a column mapped to `UUID`. Before, only an ordinary `connect` was. It takes a relationship with only the foreign key mapped.
- Both now work with a `SET` key. They gave an internal error.

Passed locally, on an Apple silicon Mac:

- The new tests failed before the change, on v8.5.5 and v8.5.8, apart from the `INT` and whole-second `DATETIME` controls, vector search with a `YEAR` key, and the `connect` checks that had to stay. All pass on both versions after it.
- 12 deliberate mistakes, one at a time, each made at least one test fail. This was before the code review's fix. The tests added with that fix fail without it.
- `just fmt vet lint test-race`, with no dependency change.
- `just test-integration-local-full`, with TiKV and PD, on `378925a`: all 160 passed and none were skipped.

`TestParsePKValue_UUIDText` is the only existing test whose expected result changed.

Follow-up: paging by `ENUM`, `SET`, `FLOAT` and nullable columns is still wrong, and needs its own plan.
