# PLAN-011: Use the standard HTTP statuses

Status: Complete
Owner: Claude
Risk: High (public GraphQL API; also affects how mutations are accepted)
Last updated: 2026-12-29 (UTC)

## Objective

A client, proxy or monitor can tell from the HTTP status whether a GraphQL request ran, unless it was cancelled.
Responses follow the
[GraphQL over HTTP specification, September 2026](https://http-spec.graphql.org/September2026/), apart from the
differences listed here.

## Problem

- Most requests that never run get HTTP 200, including bad JSON, an unknown field, an XML body and a `PUT`. Only the
  limits in PLAN-009 and PLAN-004, and a few malformed requests, get a 4xx.
- Responses are always `application/json`. Apollo Client treats a 4xx of that type as a failed request, so an app
  doesn't easily see the error's code. It reads `application/graphql-response+json` normally.
- A request that never ran is answered with `"data": null`. In the specification that means it did run.
- A mutation can be sent by GET, which the specification forbids.

## Scope

- Included: the status, media type and body of every GraphQL response from `/graphql`, which methods and content types
  it accepts, and the docs and release text.
- Excluded: sign-in, role and rate-limit errors, a schema that isn't ready, and a transaction that can't start,
  which already have 4xx or 5xx statuses. Also excluded: the text of errors from the parser, validation and
  resolvers. Transactions work as they do today.

This is built last of the plans released together, after PLAN-004.

## Design

**Statuses.** 400 means the request couldn't be read. 422 means it was read, but is refused.

| Problem | Now | New |
|---|---|---|
| A body that isn't valid JSON or can't be read, a malformed form or URL, or a syntax error in the query | 200 | 400 |
| The body is too large | 413 | 413 |
| No query, or no operation to run | 200 | 422 |
| A query that fails validation | 200 | 422 |
| Over a query limit (`QUERY_TOO_LARGE`) or operation limit (`QUERY_LIMIT_EXCEEDED`) | 400 | 422 |
| Variables with the wrong values | 200 | 422 |
| A part of the request that is the wrong type, repeated or conflicting, and a bad `@asOf` | 200 or 400 | 422 |
| A mutation in a form, or in the URL of a POST | 400 | 422 |
| A mutation sent by GET or HEAD | runs, or 400 for HEAD | 405, with `Allow: POST` |
| A method other than GET, HEAD or POST | 200 | 405, with `Allow: GET, HEAD, POST` |
| A body with a content type that isn't supported, or without one | read as JSON | 415 |
| The operation ran, even if every field failed | 200 | 200 |

- The specification gives no status for limits, but describes them as extra validation rules, and 422 is its status
  for validation. Ben chose 422 on 2026-12-29. It covers every limit except the size of the body, including the
  length and nesting of the query text, which are checked before parsing, so that each limit's error code has one
  status. The 400 in this branch's code and docs, from PLAN-009 and PLAN-004, was never released.
- Every client gets the same status, whatever it accepts. Ben chose this on 2026-12-29, and the specification asks for
  it.
- Error codes that exist today don't change. New ones are `METHOD_NOT_ALLOWED` and `UNSUPPORTED_MEDIA_TYPE`.
  Problems with reading the URL or body, or its parts, have `BAD_REQUEST`, with either 400 or 422 depending on the
  check. Syntax, validation, operation and variable errors still have no code, and keep their text.

**Order.** The first problem found decides the status. The schema snapshot is still chosen first, as in PLAN-009.

1. **Method:** 405.
2. **Page.** If a page is wanted (see below) the request ends here. The URL is read as in step 4, and the length and
   nesting of its query are checked, so a page can be a 400 or 422. It can have no query, or one with a syntax error,
   and never runs anything.
3. **Body,** for a POST that has one: its content type (415), then its size (413). A GET or HEAD body is ignored, as now.
4. **Parts:** the URL and body can be read (400), a query isn't in both, each part is given once with the right type,
   and there is a query (422). An empty query counts as missing.
5. **Query:** its length and nesting (422), its syntax (400), its selections and aliases (422), then `@asOf` (422) if it
   is clear which operation to run.
6. **Operation:** validation, then an unknown or unclear operation, then the operation limits (all 422).
7. **How a mutation was sent:** 405 for a GET or HEAD, 422 for a form or the URL of a POST.
8. **Run.** For a mutation the transaction starts. graphql-go then reports, in this order, a definition that can't be
   run, such as a type, wrong variable values, or a kind of operation the schema doesn't have (all 422). Otherwise the
   operation runs (200).

So a mutation sent by GET that fails validation or is over a limit gets 422, but one with wrong variable values gets 405.

**Media type.** One function reads `Accept`, joining repeated headers. A type's quality is the `q` of the most
exact range that matches it, so a type's own name beats `application/*`, which beats `*/*`. A type is refused if
that `q` is 0, and only unmentioned if no range matches it. The first row that fits is used:

| The client | 2xx | 4xx |
|---|---|---|
| Refuses `application/graphql-response+json`, by name or through a wildcard | `application/json` | `application/json` |
| Names it, with at least the quality of `application/json` | new type | new type |
| Names it, but prefers `application/json` | `application/json` | `application/json` |
| Refuses `application/json`, but accepts the new type through a wildcard | new type | new type |
| Anything else: only `application/json`, `*/*`, no `Accept`, or nothing the server has | `application/json` | new type |

- A refused type is sent only if the client accepts neither. For example, `application/json, application/*;q=0` gets
  `application/json` for everything.
- The last row follows the specification, which changes the type for older clients only when the status is 2xx.
- **Pages.** One is wanted only for a GET or HEAD whose `Accept` names `text/html`, and neither JSON type, with a quality
  above 0. A wildcard isn't enough, so `*/*` alone still gets JSON. `raw` still turns pages off.
- Every GraphQL response and page adds `Accept` to `Vary`, keeping what is there, such as `Origin`. Both types give
  `charset=utf-8`.
- HEAD gets the same status and headers as GET, without the body. OPTIONS is still answered by the CORS middleware when
  it applies, and otherwise gets 405.

**`data`.** It is left out when nothing ran, and otherwise kept, even when it is `null`. Every refusal before step 8 is
known directly, except an unknown or unclear operation, which graphql-go still reports. It returns no data for that and
for the problems in step 8, but also when a non-null field fails. A result counts as "nothing ran" only if all of these
hold: there is no data, the request wasn't cancelled, and there is exactly one error, which has no path.

- Errors from fields have a path, unless a resolver returns graphql-go's own error type or the schema has an extension
  that fails. We have neither. A test fails if the schema gains an extension, and others cover those cases on a small
  schema, so that data is never sent with a 422.
- When a request is cancelled, graphql-go answers before it knows what ran, so the result is uncertain. It stays 200.

**Writing.** One function writes every GraphQL response. It encodes the body before sending the status. A result that
can't be encoded is a short plain-text 500, instead of an empty 200.

**Reading a request.** PLAN-009 kept some of the old library's leniency. This plan removes it, so there is only one way
to read each request:

- A body needs exactly one `Content-Type` that can be read without errors, ignoring capitals, and is JSON,
  `application/graphql` or a form. The same value decides how the body is decoded and whether it can hold a mutation.
- `query`, `operationName` and `variables` can each be given once, however their names are capitalised in JSON. In JSON,
  one of the wrong type is an error, where it was ignored. So are `variables` that aren't a JSON object in a form or
  URL. An empty or `null` one counts as missing, as now.
- A URL whose parameters can't all be read is an error, even if the query is in the body. The bad ones were dropped.
- A number in the variables that is too large to hold is an error, where it became `null`.
- A POST with its query in the URL and no body still works for queries. As in PLAN-009, a query in both places is
  refused, and `operationName` and `variables` are read only from the place that has the query. They are ignored in the
  other place, even if they are repeated or wrong there.

A mutation must then be in the JSON or `application/graphql` body of a POST.

**What changes for clients.** The statuses, the media type and the missing `data` above, and:

- A client that treats every 4xx as a network failure needs to read the errors in the body.
- Mutations sent by GET, and JSON sent as another content type or without one, stop working. The error for a mutation
  sent the wrong way no longer suggests GET.
- Some requests that used to run are refused: ones with repeated parts, parts of the wrong type, a malformed URL or
  numbers that are too large, and ones that use a method such as PUT with a query in the URL.
- Only GET and HEAD open a page. A POST that asks for HTML is handled as a request.
- A health check that opens `/graphql` without a query, and doesn't ask for HTML, gets 422. It should use `/health`.
- Requests that never run are logged as warnings instead of information, and monitoring will count more 4xx. The
  GraphQL metrics still count only POST requests. They already count failed ones as errors, and will also count the
  newly refused ones.

**Release.** It joins the release described in PLAN-004, in the same PR. Changelog entry: `fix: use the standard HTTP
statuses for GraphQL requests`. The changes above are breaking changes.

## Rejected options

- **200 for clients that accept only `application/json`.** Hot Chocolate does this, and graphql.org's guide leans
  towards it. It is gentler on older clients, but gives two sets of behaviour, and the specification has one.
- **400 for limits.** Apollo Router uses it for depth and similar limits, and it is more familiar. But Apollo's
  own server uses 400 for any query that fails validation, so copying it for limits alone would be an exception here.
- **294 for a response with both data and errors.** The specification recommends it, but it isn't registered yet and
  proxies may not know it. It can be added later.
- **406 for an `Accept` we can't meet.** The specification also allows ignoring it, which breaks fewer clients.
- **Checking variables ourselves before running.** It would avoid relying on error paths, but would either copy
  graphql-go's rules or read large variables twice.
- **Do this after 0.13.0.** Clients would have to adapt twice.

## Steps

1. Record today's status, media type and body for every kind of request in the table, for each format and `Accept`.
2. Decoding: methods, content types and strict types.
3. Statuses, media types and `data` in one place that writes every GraphQL response.
4. Docs: endpoints, middleware architecture, and any sample that sends a mutation by GET or no content type.
5. The draft release text, and the four earlier plans: that this one joins the release, and changes the statuses in
   PLAN-009 and PLAN-004. The release steps in PLAN-004 don't change.

## Validation

- **Statuses.** A test for each row of the table, in every format it can be sent in. Each checks the status, error code,
  message, type, `Vary`, `Allow`, and whether the raw JSON has `data`.
- **Order.** Requests with two problems, for each neighbouring pair of checks, within steps and between them.
- **`Accept`.** Each row of its table for a success and a 4xx, with `q` values, `q=0`, wildcards that refuse,
  repeated headers and an existing `Vary: Origin`.
- **Pages.** When one is and isn't wanted, with no query, a syntax error, a long query and a malformed URL. None runs
  anything. GraphiQL and Playground both show the errors of a refused query. Tried with a prototype on 2026-12-29, and
  they do. Playground sends `*/*` and GraphiQL `application/json`.
- **HEAD and OPTIONS.** HEAD through a real server, compared with GET, and with an empty body. OPTIONS with and without
  CORS and `Origin`.
- **Nothing runs** for any refused request, by exact counts of statements, writes and transactions. The exceptions are
  the problems in step 8, which open and commit an empty transaction for a mutation, as in PLAN-009.
- **Mutations.** PLAN-009's table of methods, content types, places and operations is updated, with a different operation
  name and variables in each place. Only a POST with a JSON or `application/graphql` body writes, exactly once.
- **Ran or not.** Each problem in step 8, resolver errors, panics, delayed results, null passed up to the root from a
  non-null field, and cancelled requests, alone and together, for queries and mutations.
- **Encoding.** A result that can't be encoded gives the 500.
- **Existing tests.** Ones that expect 400 for a limit, or send a body without a content type to test something else,
  are corrected so they still test what they were for.
- **Same bodies.** PLAN-009's recorded responses differ only in ways listed here. Every difference is read, not just
  accepted.
- The schema snapshots don't change. `just fmt tidy vet lint test-race` passes, and so do the integration tests on
  TiKV, with none skipped.

## Reviews

- 2026-12-29, Codex, read-only, plan review pass 1, file SHA-256 `6cdf8622…`, base `5d23a47`: changes required. It
  proposed the same approach before reading the design. Five P1, three P2 and one P3 findings, all accepted. P1: when a
  result counts as not having run, one way to read each request, the order of checks, pages and HEAD, and clients that
  prefer `application/json`. P2: `Vary` and OPTIONS, stronger tests, and encoding before sending the status. P3:
  health checks and the other plans.
- 2026-12-29, Codex, read-only, pass 2 on the changes, file SHA-256 `1f097129…`: changes required. Three of the
  nine were resolved and six partly. It found three P1 and three P2 problems in the changes, all accepted. P1:
  `Accept` rules that could choose a refused type, the order of graphql-go's own checks, and a missing query
  stopping a page from opening. P2: GET bodies, error messages that must change, and a fuller list of changes for
  clients.
- 2026-12-29, Codex, read-only, pass 3 on the changes, file SHA-256 `2b865a4d…`: changes required. Everything else
  was resolved. One P1 and one P2 finding, both accepted and fixed as it recommended: a wildcard that refuses a
  type, and `BAD_REQUEST` having two statuses. The `Accept` rule was then checked on every combination of the
  ranges that matter.
- 2026-12-29, Ben approved the plan in the Claude Code session, file SHA-256 `c83a9532…`, base `5d23a47`.
- 2026-12-29, Codex, read-only, code review of `57e8351..e785e3b`: changes requested. No way found to run a
  mutation other than once, in a transaction, from the body of a POST. One P1, three P2 and one P3 finding, all
  accepted. P1: commas inside quotes in `Accept`. P2: a body known to be too large was read first, and two tests
  were too weak. P3: docs.
- 2026-12-29, Codex, read-only, `e785e3b..4fce0a2`: all five resolved. One new P2 finding, a `charset` with an
  escaped character, fixed as it recommended.
- 2026-12-29, Codex, read-only, two reviews of the whole branch, `main..e55292c` and then its fixes in
  `b36543d`: changes requested. No problem found in how the five plans work together. The findings were about
  wording in tests, comments, docs and the draft PR text, and about reading quoted `charset` values exactly. All
  are fixed. The last ones changed only wording, and weren't sent back.

## Outcome

Built and validated locally on 2026-12-29. To be released with PLAN-004, 008, 009 and 010.

- **Statuses:** 14 kinds of request are each tested in six formats with five `Accept` headers, and as a page. 29
  requests with two problems check the order.
- **Same bodies:** 71 of PLAN-009's 100 recorded responses changed, in the status, the body or both. Each
  difference was read and is listed above. Three tests that sent no content type were corrected, so that they
  still test what they were for.
- **Mutations:** in every combination of method, content type, place, operation and variables, a mutation runs
  exactly once and in a transaction, or not at all.
- **The tests notice mistakes:** 12 deliberate mistakes in the code were each caught, such as allowing mutations
  by GET, or taking a failed result as one that never ran.
- **Pages:** the errors of a refused query were seen in GraphiQL and Playground with a prototype, not again with
  the final code. The tests check that both still get the same content type.
- **Different from the plan:** a range in `Accept` that asks for a character set other than UTF-8 is ignored.
- `just fmt tidy vet lint test-race` passes. All 126 integration tests pass against TiKV and PD v8.5.5, and none
  skipped.
