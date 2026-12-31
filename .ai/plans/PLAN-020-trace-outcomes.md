# PLAN-020: Show failed requests in traces, and fix the traced depth

Status: Complete
Owner: Claude
Risk: High (resource limits: it changes a walk over queries that haven't been validated yet)
Last updated: 2026-12-31 (UTC)

## Objective

The `graphql.execute` span shows that a request failed, whether it was refused, and why. What this adds to the span never contains
anything the client sent. Two operations that differ only in the order of their selections get the same `graphql.query.depth`.

## Scope

- Included: the `graphql.execute` span, the depth count in `internal/gqlrequest/analysis.go`, their tests, and `docs/reference/observability.md`.
- Excluded:
  - Responses, HTTP statuses, metrics, logs and limits. The limits count depth separately, in `internal/gqlcost`.
  - Mutations that fail with only a typed error. The response has no `errors`, the metrics don't count it as one, and the resolver's span already shows it.
  - The attributes the span already has. They include the operation's name, which the client chooses.
  - Requests that never get this span: ones refused by authentication, ones without a schema for their role, and pages.

## What happens today

Tried on `284120d` with temporary tests:

| Request | HTTP | `graphql.execute` |
|---|---|---|
| Syntax error, unknown field, unknown operation, too many selections, body too large | 400, 413 or 422 | Status unset, no reason |
| A field that fails, such as `company(id: "bad")` | 200 | Status unset, no reason. The HTTP span doesn't show it either |
| `{ ...F a { b { ...F } } }`, where `F` is `{ x { y } }` | - | Depth 3 |
| `{ a { b { ...F } } ...F }`, with the same `F` | - | Depth 4, which is right for both |

The field count is the same in both orders. It counts each fragment once, however often it is used.

## Design

**Failed requests**

1. **When.** The span is marked when the response has errors, or there is no GraphQL response because the server failed. That is the rule for
   `has_errors` in the metrics, so the two agree. Successful requests get nothing new.
2. **What.** A marked span has:
   - Status `Error`, without a description.
   - `error.type`, OpenTelemetry's standard attribute, from the fixed list below.
   - `graphql.request.refused: true`, only if the HTTP status is 4xx, so that nothing ran.
3. **`error.type`** is the code in the response if it has one. The other names are only for traces.

   | Failure | `error.type` |
   |---|---|
   | Refused with a code, such as `QUERY_TOO_LARGE` | That code |
   | Syntax error | `SYNTAX_ERROR` |
   | The query fails validation | `VALIDATION_FAILED` |
   | Refused by graphql-go before any field ran, such as an unknown operation or a variable with the wrong value | `OPERATION_INVALID` |
   | It ran, and has errors | The first code among them, such as `REQUEST_TIMEOUT` |
   | It ran, and no error has a code | `_OTHER`, OpenTelemetry's fallback, or `REQUEST_CANCELLED` if the client had gone |
   | The commit failed and nothing was saved | `COMMIT_FAILED` |
   | A plain 500, or a panic | `INTERNAL_ERROR` |

4. **No messages.** Error messages can contain values from the query or variables, so they aren't recorded as a description, an attribute or an event.
5. **Code.** `answer` and `responseWriter` in `internal/gqlhandler/response.go` get an `errorType` next to `hasErrors`. Every response already goes through
   them. `observation.finish` sets the span from it, just before the span ends.

**Depth**

6. `countFieldsAndDepth` works out each fragment's own depth once, remembers it, and adds it wherever the fragment is used. The work still grows only with the size of
   the document, however often fragments use each other. That matters because this runs before validation.
7. The field count keeps its meaning, and the docs will give it. The docs will also say that this depth isn't the one that `graphql_max_depth` limits,
   which leaves out levels such as `nodes`.
8. For fragments that use each other in a circle, no depth is right. The walk must still end. Validation refuses the query.

**Release.** Title: `fix: show failed requests as errors in traces`. No client is affected. Alerts on spans with errors, and collectors that keep every trace with an error,
will see more of them, including requests refused because of a client's mistake. The PR description will say so, and that `graphql.request.refused`
separates them. It was planned as a `feat:`. Ben chose `fix:` on 2026-12-31, because it corrects what traces show, so it can go out as a patch.

## Rejected options

- **Leave the status unset for refused requests**, as OpenTelemetry does for a 4xx on an HTTP server's span. The HTTP span still follows that. This span is for
  the GraphQL operation, which did fail, and failed requests are easiest to find by status. It would also disagree with the metrics. Leaving it unset
  would keep clients' mistakes out of error alerts without a filter. Ben chose to mark them as errors on 2026-12-31.
- **Mark only refused requests.** A field that fails in a 200 response is even harder to find today.
- **Add the new names to the responses as codes.** That changes the public API, and can be decided separately.
- **Record messages with the values removed.** Many come from graphql-go, so we can't be sure to remove everything.
- **Trace the depth from `internal/gqlcost`.** It only exists for valid operations, and would change what the attribute means.
- **Count a fragment's fields everywhere it is used.** Also reasonable, but it changes existing numbers without fixing anything.

## Steps

1. Add failing tests for the depth and for the span of each failure in the table.
2. Fix the depth.
3. Add `errorType`, and set it on the span.
4. Update the reference docs.

## Validation

- **Depth.** The two queries above both give 4. For a query with nested, repeated and inline fragments, every order of its selections gives the same depth
  and field count. The values that existing tests expect don't change.
- **Cost of the walk.** Tests that call `countFieldsAndDepth` directly, because the selection limit would refuse the first query before the walk. 40 fragments that
  each use the next one twice finish at once with the right depth, where a walk that repeats fragments would not finish. Fragments in a circle also finish.
- **Failures.** For each row of the `error.type` table, by GET and POST where both apply: the status, `error.type`, and whether `graphql.request.refused` is there. A
  successful query, a successful mutation and a typed error have none of them.
- **Agreement.** In the table of requests in `TestObservability`, a span has status `Error` exactly when the metrics count an error.
- **Nothing private.** Requests with a marker in a field name, a literal, a variable and malformed JSON fail in different ways. The marker isn't in any
  attribute, event or status of the `graphql.execute` span. The operation's name has no marker, because it is already recorded.
- **Nothing else changes.** Existing tests for responses, statuses and metrics pass unedited.
- `just fmt tidy vet lint test-race` and `just test-integration-local` pass, with only the historical reads skipped.

## Reviews

- 2026-12-31, Codex, read-only, plan review, file SHA-256 `7ce3c833…`, base `284120d`: ready. It would choose the same design. Two P2 findings, both
  accepted and fixed. The promise about privacy covered the operation's name, which the span already has. The test with 40 fragments would have been
  refused by the selection limit before it reached the depth count.
- 2026-12-31, Ben approved the plan in the Claude Code session, file SHA-256 `78350d84…`, base `284120d`. Marking refused requests as errors was his decision.
- 2026-12-31, Codex, read-only, code review of `284120d...7f6b876`: ready. One P2, fixed: no test had two different codes, so choosing the last one
  would have passed.
- 2026-12-31, Codex, read-only, code review of the change since, `7f6b876...20f3b43`: ready, with no findings.

## Outcome

Implemented as planned and code reviewed on 2026-12-31. GitHub Releases shows which version includes it.

Passed locally, on an Apple silicon Mac:

- The new tests failed before the change and pass after it. Leaving out `COMMIT_FAILED`, adding a description to the status, and marking only a 400 as refused each
  made one fail.
- `just fmt tidy vet lint` and `just test-race`, with no dependency change. After the last commit, which only adds a test, vet, lint and the race tests ran
  again for `internal/gqlhandler`.
- `just test-integration-local`, on standalone TiDB: 135 passed. Only the 10 `TestAsOf*` tests that need TiKV were skipped.
- `just test-integration-local-full`, with TiKV and PD: all 145 passed and none were skipped, including those 10.

Existing tests weren't changed, apart from one more check in `TestObservability`, that spans and metrics agree on what failed.
