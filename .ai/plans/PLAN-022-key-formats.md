# PLAN-022: IDs, cursors and writes for UUID, binary and time keys

Status: Draft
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
2. A `UUID` stored as text is written as the stored text, `["Texts","12345678-…"]`. This is the form that the reader, and an unmapped column, already use. Today's ID for these rows, base64 of the text, is accepted too: it has 48
   characters, more than any form of a UUID's text.
3. For a `UUID` stored as text, `ParsePKValue` returns the text it was given, once it is known to be a UUID. It no longer changes it to lowercase, because the stored value may be uppercase.
4. `YEAR` is read as an integer.
5. So an ID doesn't depend on whether the column is mapped to `UUID`, and adding or removing the mapping keeps the IDs that were right.

**Cursors**

6. A binary value is written as `base64:` and its base64. A cursor for a binary column without that prefix is refused. An old one that happens to be valid base64 would otherwise mean another value. This is the approach used for `BIT`.
7. Times are written with their fraction (`RFC3339Nano`). A time without a fraction gives the same text as today, and the reader already accepts both.
8. A `UUID` stored as text is written as it is today, and point 3 fixes the reading.

**Writes**

9. In a create, `connect` adds the stored key to the values of the `INSERT` after the client's input has been checked and converted, as nested creates already do for the parent's key. It no longer passes through the input conversion.
   The connected values are gathered by column first, so that two relationships which share a column still give it once.
10. A created row is looked up by the values that were inserted, not by the input.

**What clients can notice**

- IDs and cursors that work today stay the same and keep working, apart from a cursor with bytes that are valid base64, which is refused. Paging then restarts from the first page.
- The `id` of a row whose `UUID` is stored as text changes. No operation accepts the old one today. After this change every operation accepts both, but a client that caches by `id` sees a new one.
- A hand-written ID or cursor with a `UUID` in another case than the stored text no longer matches it, if the collation is case-sensitive.
- A cursor that lost its fraction is still accepted and resumes where it does today. The cursors after it are right.

## Rejected options

- **Write every `UUID` as its text, for binary storage too.** Easier to read, but it changes more IDs, and they would depend on the mapping.
- **Keep today's ID for a `UUID` stored as text.** No ID changes, but the ID would differ from the one an unmapped column gives, and from the one a delete returns.
- **Accept old binary cursors when they are valid base64.** They would sometimes resume in the wrong place without an error.
- **Raise the cursor version.** It refuses every open cursor, including the ones that are right.
- **Let the input conversion accept bytes, for `connect`.** It is smaller, but a stored uppercase `UUID` read from an ID would still be changed to lowercase.
- **Fix `ENUM`, `SET`, `FLOAT` and nulls here.** They need different SQL, and a check that the index is still used. This plan would become much larger.

## Steps

1. Add failing integration tests for everything in Validation, and unit tests for the formats.
2. IDs and cursors: points 1 to 8, in `internal/nodeid` and `internal/cursor`.
3. Writes: points 9 and 10, in `internal/resolver/mutation.go`.
4. `TestParsePKValue_UUIDText` expects lowercase from an uppercase ID. Change it to expect the same text. No other existing test should need a change.
5. Docs: in `docs/reference/graphql-schema.md`, how these keys are written in an ID, and which old cursors are refused.

## Validation

New tests check the rows and the stored data, not only that there is no error. They run on v8.5.5 and v8.5.8.

- **Paging.** Every included type, as a key and as an `orderBy` column, forward and backward in pages of one, visits each row once. Values include uppercase UUIDs, empty and base64-like `VARBINARY`, bytes that aren't valid UTF-8, and times that
  differ only in the fraction. Also vector search at equal distance with a binary key, and a composite key.
- **IDs.** Each row is found, updated, deleted and connected by its own `id`, `node(id:)` works, and no other row changes. Query, create, update and delete return the same `id` for a row.
- **Existing IDs and cursors.** Fixed strings from today: the IDs of a binary `UUID`, a `UUID` stored as text, and unmapped `Bytes` find their rows, and the first and last of these are still what the server gives. A cursor for a whole second is unchanged. An
  old binary cursor is refused.
- **Mappings.** IDs and cursors from a mapped column work when it is unmapped, and the reverse, for binary and text storage.
- **Writes.** Create, create with children, `connect` by `id` and by a unique key, `connect` in a nested create, and many-to-many `connect`, for binary, lowercase and uppercase `UUID` keys. Two relationships that share a column.
- **Bad input.** An ID that isn't a UUID, or has base64 of the wrong length, is refused.
- **Nothing else changes.** All other tests pass unedited, including the ones from PLAN-021.
- `just fmt tidy vet lint test-race` and `just test-integration-local-full` pass.

A throwaway version of this design, outside the repository, put every case in the table right on both versions, and the tests for writes and mappings too. The unit tests all passed except the one in step 4. It didn't cover vector search,
composite keys, `node(id:)` or two relationships that share a column.

## Reviews

## Outcome
