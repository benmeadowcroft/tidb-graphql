# PLAN-013: Finish a mutation before answering it

Status: Complete
Owner: Claude
Risk: High (transactions, public GraphQL API)
Last updated: 2026-12-29 (UTC)

## Objective

A mutation's response always agrees with the database. A client can rely on this:

- A typed error in `data` other than `NotFoundError`, or anything in `errors`, means that nothing in the request was saved.
- Otherwise, everything that `data` reports as done was saved.
- The one exception is the error code `COMMIT_OUTCOME_UNKNOWN`, for when the server can't find out.

`NotFoundError` is a result and not a failure, as now: there was no row to delete, and nothing else is undone. It is a `MutationError` too, so
a client that checks only for that can't tell them apart. Clients should select `__typename` on every mutation, or they can get an empty
object for one that failed.

## Scope

- Included: `internal/gqlhandler` (`transaction.go`, `response.go`, `handler.go`), `MutationContext` and `withMutationContextUnion` in
  `internal/resolver`, what `roleTx` returns in `internal/dbexec`, tests and docs.
- Excluded: queries; the schema, including new error types; the messages of today's typed errors; time limits; retrying a transaction;
  the attributes of each mutation's own span, which describe that mutation and not the commit.

## Design

A request's mutations share one transaction, as now. The handler takes these steps in order. Nothing is sent before step 5, and every
transaction that starts is finished exactly once, in step 3 or 4.

1. **Start.** If the transaction can't start: 500, as now. If there is no executor, there is no transaction, and each mutation returns
   `InternalError`, as now.
2. **Run** the operation.
3. **Decide.** The first of these that applies:

   | | Case | Transaction | Answer |
   |---|---|---|---|
   | a | The request was cancelled | Roll back | 200, `data` null and the cancellation error |
   | b | graphql-go refused to run it (`neverRan`) | Roll back | 422, as now |
   | c | The result has errors, such as a related field that can't be read, or a panic | Roll back | 200, `data` null and the same errors |
   | d | A mutation failed, and another returned a result | Roll back | 200, from a second run |
   | e | A mutation failed, and none returned a result | Roll back | 200, the result as it is |
   | f | No mutation ran, because all were skipped or only `__typename` was selected | Roll back | 200, the result as it is |
   | g | Every mutation returned a result | Step 4 | Step 4 |

4. **Commit**, for case g only.
   1. Encode the result. If that fails, roll back and answer 500, as now.
   2. If the request has been cancelled by now, roll back. The answer is case a's.
   3. Commit. The transaction is now finished, whatever happens, and only the answer is left to decide:
      - It worked: the encoded result.
      - Nothing was saved: the answer comes from a second run, or is case a's if the request was cancelled.
      - Unknown: 200, `data` null and `COMMIT_OUTCOME_UNKNOWN`.
5. **Encode and send** the answer. Unless the commit worked, the result encoded in step 4 is thrown away and the new answer is encoded. If
   that fails: 500. If sending fails after a commit, the data is saved and the client doesn't hear. No server can avoid that.

**The second run.** The client chose which fields it wants from each type, so only graphql-go can build the answer. The operation runs
again, but each mutation returns an error at once: its own if it failed, otherwise `InternalError` with "nothing was saved, because another
mutation in the request failed" or "nothing was saved, because the changes could not be committed". Error types have no fields that need the
database, so no statement runs. It gets a copy of the recorded failures and the message, but not the transaction, and uses the same
document, variables and schema snapshot. It ignores cancellation, so the answer doesn't depend on timing. It doesn't record batching
attributes, which would overwrite the real ones. If it has an error itself, that is case c's answer. A prototype gave the right answers with
aliases, variables and `@include`, and made no database calls.

**What a commit error means.** Nothing was saved if it is an error reply from the database (`*mysql.MySQLError`), `driver.ErrBadConn`,
`sql.ErrTxDone` or a context error. A driver may return `ErrBadConn` only if the database can't have done the work, and the last two are
only returned if `COMMIT` was never sent. Any other error is unknown. When TiDB can't tell whether a commit worked it
[closes the connection][undetermined] and sends no error, so a reply can be trusted. The real error is logged and never sent.

**Database roles.** Ending a transaction also resets the session. If the reset fails, `roleTx` returns a new `dbexec.CleanupError`, which
keeps the transaction's own error (nil if it worked) apart from the reset's. The handler logs the reset's error and judges only the
transaction's. The connection is discarded, as now.

**Cancellation doesn't end the transaction.** `database/sql` normally rolls back by itself when a request is cancelled, in the background,
so the handler couldn't wait for it or see whether it worked. `BeginTx` now starts the transaction with a context that isn't cancelled once
it has started, so only the handler ends it. Statements still stop when the request is cancelled, except for `totalCount` and aggregates,
which already ignored it, so the rollback waits for those. If the request is cancelled while the transaction starts, `database/sql` still
rolls back by itself, and without roles the 500 can be sent first. Nothing has run by then. (Added after the code review.)

**A failed rollback** is logged and doesn't change the answer, because nothing was committed. After a cancellation, an error saying so is
expected and isn't logged. `roleTx` discards the connection after any failure, even if the reset works. Without roles, `database/sql` drops a connection that has failed. A connection that still works but answers `ROLLBACK` with an error isn't handled, because no cause for
that is known.

**Resolvers that are still running.** graphql-go stops waiting for them only when the request is cancelled. `MutationContext` records each
failure by its path, and whether any mutation returned a result, under its lock. The handler reads that only if the request isn't
cancelled, so nothing can still be changing it. A late write fails, as now.

**Panics.** One that reaches `runInTransaction` before the commit rolls back and continues, as now.

**In the code.** `MutationContext.Finalize` becomes `Commit` and `Rollback`, so the handler knows which one happened. The status and kind of
answer are decided once, in step 3 or 4, and passed to the code that encodes and sends. `neverRan` looks only at the first run's
result. A commit that didn't work counts as an error in the metrics.

**What changes for clients.** The title has `!`, because a related field that can't be read, including one that the role may not read, now
undoes the mutation. Nothing was saved, so sending it again can't repeat a change.

## Rejected options

- **Keep the changes when only a related field failed.** Many clients treat any `errors` as a failure and would send the mutation again.
- **Put typed errors in `errors` with null `data`.** One rule and less code, but it gives up the typed results that
  [mutation-design.md](../../docs/explanation/mutation-design.md) promises.
- **`data` null for mixed results and refused commits.** No second run, but a client would need another way to handle the same failures.
- **A new error type for undone mutations.** Clearer than `InternalError`, but it changes the schema and could have the same name as a
  table's type. It can be added later.
- **A typed error for an unknown commit.** It would have only a message, and a client needs a code to know that sending the mutation again
  isn't safe.
- **Status 294 for `data` null with `errors`.** The specification recommends it, but [PLAN-011](PLAN-011-http-statuses.md) chose 200 for every
  response with both, and queries follow the same rule.
- **A transaction for each mutation.** The tutorial promises that a failure undoes the whole request.

## Steps

1. Write the tests in Validation and record which fail.
2. `dbexec`: add `CleanupError`.
3. `resolver`: record outcomes, add the second run's behaviour, and replace `Finalize`.
4. `gqlhandler`: the steps above.
5. Docs: "Responses" in `reference/endpoints.md`, `explanation/mutation-design.md`, `explanation/middleware-architecture.md` and
   `tutorials/mutation-basics.md`. Include when it is safe to send a mutation again, `NotFoundError`, and
   that 200 is used where the specification recommends 294.

## Validation

- **Every case and commit outcome above**, using generated mutations and a fake database: the exact response, exactly one commit or
  rollback, and nothing sent before it. Both response content types.
- **Combinations:** a typed failure with a related-field error, with `NotFoundError` and with a cancellation; every mutation skipped and only
  `__typename`, which never commit; an answer that can't be encoded, before the commit and after each kind of failed one.
- **Second run:** failures before and after a mutation that worked, aliases, fragments, variables, a namespace, a client that selects only
  the success type, and no statements.
- **Metrics:** a refused commit counts as an error, although its answer has no `errors`.
- **Related fields:** a single row, a list, `totalCount`, and access denied.
- **Commit errors:** each kind, wrapped and unwrapped, and one that isn't recognised.
- **Roles, with sqlmock, for commit and rollback:** only the transaction fails, only the reset fails, and both fail. That includes an
  unknown commit error with a database error from the reset. The connection is discarded each time the reset or the rollback fails.
- **Cancellation, with and without roles:** the rollback waits for the database, a failed one is seen, the session is still reset, and the
  next request on that connection has no role or transaction left over. Also cancelled while the transaction starts.
- **Cancelled** while a mutation runs, after it finishes, just before the commit and during it. The first three save nothing. In the last,
  the commit's own outcome counts. A late write and a late typed failure don't change the answer, with `-race`.
- **Panics** in a mutation, after its first write, and while sending.
- **On TiDB**, new integration tests through the HTTP handler. A mixed result and an unreadable related field leave the tables unchanged. So
  does a refused commit, made by using optimistic transactions and changing the same row from another connection just before the commit.
- **No change** to the responses for queries, one mutation that works and one that fails.
- `go test -race ./internal/...`, `go vet -tags=integration ./...` and `just test-integration-local` pass, apart from the `@asOf` tests that
  always skip there.

**Results**, 2026-12-29, on macOS with Go's race detector where it says so:

- Before the change, every new handler test failed.
- `go test -race ./internal/...`, the other packages' tests, `go vet` with and without `-tags=integration`, and `golangci-lint` pass.
- `just test-integration-local` on TiDB v8.5.5: 118 passed and none failed. The nine `TestAsOf*` tests were skipped, as always there.
- Only one recorded response changed: one of two mutations fails.
- All 127 integration tests pass against TiKV and PD v8.5.5, and none skipped, so the nine `TestAsOf*` tests ran too.
- With the change to `BeginTx` taken out, the tests for cancellation fail.
- Not tested: the answer for an unknown outcome failing to encode, because it is fixed text and can't.

## Release

PR title: `fix!: finish mutations before responding`. It is a breaking change, so Ben merges the release PR.

## Reviews

- 2026-12-29, Codex, plan review, `ce6ba2aee776`: changes required. It would have put every typed error in `errors`. Ben chose to keep typed
  errors, and to use them for undone mutations too, which added the second run. Fixed: the outcomes are now ordered steps that cover the
  missing combinations; `neverRan` can't match a commit error; cancellation is checked again before the commit; a reset error can't be
  taken for the commit's; late resolvers can't change the answer; `ErrBadConn` means that nothing was saved; failed rollbacks are
  covered; and the wording is shorter.
- 2026-12-29, Codex, second plan review, `6b155f4dce7d`: changes required, with no change to the design. All five findings are fixed. A new
  answer is encoded after a commit that didn't work, and the transaction isn't finished twice. A request in which no mutation ran is
  rolled back, not committed. The promise to clients covers `NotFoundError` and `__typename`. Tests cover cancellation with roles. The
  reason for `ErrBadConn` is corrected.
- 2026-12-29, Ben approved `4071404b6845` in the Claude Code session, which is `baa74190224e` with the two notes about status 294 that he agreed to.
- 2026-12-29, Codex, code review, `740d69b...6264494`: changes required. Fixed: after a cancellation, the response could be sent before
  `database/sql` had finished rolling back, and a failed rollback wasn't seen, so the handler now ends every transaction itself. Also
  fixed: tests that could pass for the wrong reason, the advice about sending a mutation again, and deciding a case in two places.
  Rejected: that status 294 is recommended only for `application/graphql-response+json` (section 5.4 doesn't depend on the type), and that
  the link to TiDB's source is wrong (lines 1161 to 1164 are the ones meant).
- 2026-12-29, Codex, review of the fixes, `6264494...c62a44d`: changes required. It confirmed that the first review's findings are fixed and
  withdrew the two that were rejected. Fixed: the advice about unique values, and what this plan says about `totalCount`. Left for Ben:
  one P1, that a request cancelled while its transaction starts can be answered before the rollback finishes. Waiting for a connection
  instead would give up `database/sql`'s retry when a pooled connection has died. The new handling of cancellation also needs his approval,
  because it came after the plan was approved.
- 2026-12-29, Ben accepted both in the Claude Code session, for `f1c5c5d`: the new handling of cancellation, and the remaining P1.

## Outcome

The whole design is implemented, with one change: the handler ends every transaction itself, and cancelling a request no longer does. One limit
remains: without roles, a request cancelled while its transaction starts can be answered before the rollback finishes.

Follow-up: `totalCount` and aggregates still ignore cancellation, as they did before.

[undetermined]: https://github.com/pingcap/tidb/blob/v8.5.5/pkg/server/conn.go#L1161-L1164
