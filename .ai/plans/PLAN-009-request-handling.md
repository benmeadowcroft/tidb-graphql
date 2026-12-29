# PLAN-009: Handle each request in one place

Status: Complete
Owner: Claude
Risk: High (resource limits; also affects mutations, schema snapshots and the public GraphQL API)
Last updated: 2026-12-29 (UTC)

## Objective

The server reads, checks and runs each GraphQL request once, in a fixed order, against one schema snapshot. The
size of the request is checked before the work that depends on it.

## Scope

- Included: decoding, size checks, parsing, validation, execution and writing the response for `/graphql`, and
  serving the GraphiQL and Playground pages.
- Excluded: the wording of database errors, whether Playground is on, and the cost of running a query, including
  introspection (PLAN-004). Transactions work as they do today.

This is built second of the four plans released together (see Release in PLAN-004).

## Design

Today the request middleware decodes and parses the query, then the `graphql-go/handler` library does both
again. Each also picks the schema snapshot separately. This plan replaces the library with a short sequence of
steps that calls graphql-go directly:

1. **Authenticate** and work out the role, as now.
2. **Choose the snapshot** for that role. Every later step uses it, even if a refresh happens meanwhile.
3. **Decode** the body, up to a maximum size.
4. **Check the text:** its length, then its nesting, by counting open brackets as it is split into tokens.
5. **Parse.**
6. **Count selections**, and check the length of each alias.
7. **Pick the operation** and check its `@asOf`, then **validate** the document. As today, a missing or unknown
   operation is reported after any validation errors.
8. **Execute.** Batching wraps this step.
9. **Write** the response.

Metrics and tracing cover steps 3 to 9, so rejected requests are counted too. Fields that aren't known yet, such
as the operation name, are left empty. The mutation transaction covers steps 8 and 9, as today.

**Limits.**

| Limit | Setting | Default | Error |
|---|---|---|---|
| Body size | `server.graphql_max_body_bytes` | 4 MiB | HTTP 413, `REQUEST_TOO_LARGE` |
| Query text | `server.graphql_max_query_bytes` | 256 KiB | HTTP 422, `QUERY_TOO_LARGE` |
| Nesting | none, fixed | 100 levels | HTTP 422, `QUERY_TOO_LARGE` |
| Selections | `server.graphql_max_selections` | 5,000 | HTTP 422, `QUERY_TOO_LARGE` |
| Length of an alias | none, fixed | 256 bytes | HTTP 422, `QUERY_TOO_LARGE` |

This plan first had 400 for the last four. [PLAN-011](PLAN-011-http-statuses.md) changed them to 422 before
release. It also replaces the other statuses below, the lenient reading of requests and mutations sent by GET.

- Query text excludes variables, so large values belong there. A mutation with many values written into its text
  may need to move them to variables.
- Selections are fields, inline fragments and spreads. A spread counts again everywhere it is used, and every
  operation and fragment in the document is counted, because validation covers all of them. graphql-go's
  standard introspection query counts as 393.
- Each fragment is counted once and its total reused, so the count itself is quick. Totals stop at a maximum
  instead of overflowing. A fragment that includes itself adds nothing at that point, and validation rejects it.
- The alias limit covers every alias written for a field, even one the same as the field's name, in every operation
  and fragment, used or not. No other name has a limit of its own. Names in a schema can't have one, because some
  join a table's name with up to 16 column names of 64 characters each, and every field has to stay usable. Names
  of operations, fragments and variables don't appear in the data returned. A document that is over both limits
  gets the error about selections.
- The settings must be greater than zero, and none can be turned off. The query text limit can be lowered but
  not raised.
- The defaults are starting values. Step 1 checks them, and any change comes back to Ben. He chose the query
  text limit on 2026-12-28.

**Validation** uses graphql-go's standard rules, with these changes:

- **Field conflicts.** Our own rule replaces graphql-go's, and runs after the other rules pass. It follows the
  specification. Copies are fields with the same name in the response, including aliases. Copies that can run on
  the same object must be the same field with the same arguments. All copies must return the same shape: the
  same lists, the same non-null parts and the same scalar or enum. Only different object types can't both apply;
  an interface or union might. It walks the merged query once for each of the two checks, and compares copies
  only within such a group. Arguments, and fields inside an input object, can be in any order. The order of a
  list matters.
- **Suggestions.** Our own versions of the two rules that compare a name with the whole schema or a whole type,
  for named types and the fields of objects. They suggest the same names, but skip any whose length alone rules them out. The
  third such rule, for unknown arguments, compares with only a few names and is kept.
- **Values, variables and fragments.** Our own versions of the rules about values written into a query, a query's
  variables, and fragments that are unused or include themselves. They accept the same queries and give the same
  errors, but stop at the error limit and build little text beyond what is kept. They look at each distinct use of a
  variable in a fragment once for each operation.
- **At most 100 errors.** Validation then stops and says so, as graphql-js does. The time taken has its own
  targets, under Validation. Each error message, including a syntax error, is cut to 2,000 characters.
- **Error locations.** The query is parsed with graphql-go's `NoSource` option, which keeps positions but not
  the text. Lines and columns are worked out from one list of line breaks, after validation and again after
  execution. Errors without a position stay as they are.

**One decoder.** The query, operation name and variables always come from the same place: the URL if it has a
query, otherwise the body. Its rules:

- A POST with a query in both its URL and its body is rejected, even if they are the same. An empty one counts
  as missing.
- A mutation sent by POST must be in the body, in a format that works today. In a form or the URL it gets a
  clear error, and so does one sent with a method other than GET or POST. GET is unchanged.
- Content types are matched exactly as the library matches them.
- The operation that was checked is the one that runs. Whether it needs a transaction is decided from that
  operation, and resolvers still refuse to write without one.
- JSON variables sent as a string are still rejected.
- Numbers in variables are converted as they are today, for both the query and `@asOf`.

**Transactions.** A transaction starts only after every check of the query passes. As today, graphql-go checks the
values of variables after that, so a wrong value commits an empty transaction. It commits or rolls back in the same cases
as today, listed under Validation. If a request is cancelled before its commit starts, nothing is committed. A
commit that has started may still finish. The transaction is finished exactly once, by the step that opened it.

**Pages.** The server renders GraphiQL and Playground from its own copies of the library's templates. A query in
the page's URL is filled in but no longer run by the server. Pressing Run sends it as a normal request.

**What changes for clients.** Everything else about a response stays the same, including the order of checks and
the text of errors.

- Requests over the new limits are rejected.
- Conflicting copies of a field are always rejected. Copies whose input objects differ only in the order of
  their fields are accepted, in mutations too.
- Conflict errors have simpler text, and are reported only once a query has no other errors.
- A query with more than 100 errors gets the first 100, and very long messages are cut short.
- Suggested names for types and the fields of objects are in a fixed order, closest first. When more than five match, the five
  closest are listed, which can differ from today.
- Opening a page doesn't run its query.
- A POST with a query in both its URL and its body is rejected.
- A mutation sent in an unsupported format gets a clearer error.
- Logs, metrics and traces describe the query that ran. Requests refused because no schema is available for the
  role are no longer counted.

Found while building, and small:

- A query with two separate syntax errors may report the other one, because text that can't be read is now
  reported before the query is parsed.
- The checks on variables and `@asOf` are the same for every format. A GET can now set an `@asOf` time from a
  variable, and a bad `@asOf` in a form or URL is HTTP 400, as it is in JSON.
- A role with no schema is reported before any problem with the request itself.
- JSON with more than one `variables` is rejected. graphql-go merged them, but the checks saw only the last.
- When an input object has several problems, they are listed in a fixed order: unknown fields, then wrong values, both
  in the order of the query, then missing fields. It was random before.
- Two copies of `__typename` that conflict with another field are now caught.
- Batch cache counts now appear on traces. They were meant to, but the old code couldn't see them.

**Release.** Changelog entry: `fix: handle each GraphQL request in one place`. The new limits and rejections are
breaking changes. Detailed findings and test cases are in a private note until the release is out.

## Rejected options

- **Add checks in front of the library.** Smaller, but the request would still be decoded and parsed twice, and
  the check would have to match the library's choice of query.
- **Replace graphql-go.** The schema is built at run time, which rules out libraries that generate code. It
  would be a rewrite of the resolver.
- **Keep graphql-go's conflict rule.** PLAN-008 needs every group of copies checked consistently.
- **Drop the conflict rule.** The specification requires it, and PLAN-008 relies on it.
- **Patch or fork graphql-go.** It would cover the same changes, but every update would need merging. The rules
  can be replaced through its public API.
- **Drop suggestions.** Less code, but they help people writing queries.
- **Do this and PLAN-004 together.** PLAN-004 needs these steps, but its choices about cost and defaults are
  separate.

## Steps

1. Record today's responses and transaction outcomes for the requests below. Measure realistic large queries and
   mutations against the proposed defaults, and set the memory targets.
2. Add the decoder, with tests comparing it to today's behaviour.
3. Add the text and selection checks.
4. Add the three validation rules, the error limit and the error locations.
5. Build the sequence and move the existing middleware onto it.
6. Add the pages, then remove the library.
7. Add the settings, their validation and docs: configuration, endpoints and middleware architecture.

## Validation

- **Same responses.** Old and new give identical status, headers and body, apart from the changes listed above.
  Covers JSON, `application/graphql`, form and URL requests, variables sent as a string, several named
  operations, a missing or unknown operation name, empty and malformed requests, syntax and validation errors,
  large and decimal numbers in variables, requests with several kinds of error, and successful queries and
  mutations.
- **Which mutations run.** For every combination of method, format, query in the URL or body, operation name and
  variables, a mutation runs only if it runs today, apart from the input object change above. None runs without
  a transaction.
- **Limits.** A request exactly at each limit passes and one just over is rejected before the next step. No
  transaction starts and no statement runs.
- **Conflicts.** Our rule agrees with a direct, unoptimised version of the specification's algorithm on at least
  10,000 compared queries, generated from a recorded seed. Any disagreement fails the test. They include
  mutations, interfaces, unions, fragments, `__schema` and `__type`, variables, lists, `@skip` and `@include`,
  and three or more copies. The parts both versions share, such as comparing arguments, have their own tests
  with expected results. Every difference from graphql-go's rule is explained, and each kind is a fixed test. No
  generated schema nests one interface or union inside another, which the rule relies on.
- **Suggestions** are the same names graphql-go gives when it can list them all, for generated misspellings on a
  200-table schema. The test compares the names, not how many there are.
- **Values, variables and fragments.** Our rules give the same errors as graphql-go's on generated queries, right and
  wrong, for every kind of input type and scalar. graphql-go lists the problems in an object in a random order, so
  those are compared without their order.
- **Error locations** match graphql-go's for every kind of line break and for Unicode text, in validation,
  variable and resolver errors, errors passed up by non-null fields, cancelled requests, and errors with no
  location.
- **Time and memory.** Every document in the private note that is within the limits meets the targets there,
  with separate ones for checking, parsing and validation. Results that are large to build, such as
  introspection, are left to PLAN-004. Valid and rejected queries have separate targets, and allocations and
  response size have targets as well as time, on small and 200-table schemas. Step 1 sets the memory targets.
- **One snapshot.** A request that overlaps a schema refresh uses one snapshot throughout, and the same one in
  its logs. A role never gets another role's schema.
- **Transactions.** One per mutation. The outcome is the same as today in every case, each tested on its own. A
  request cancelled while a resolver is running commits nothing, and that resolver can't write afterwards.
- **`@asOf`.** `TestAsOf*` is run with `-count=1` against TiKV/PD, passing and not skipped.
- **Pages.** Both open and run a query. Opening one with a query in its URL runs no statement.
- **Observability.** Logs, metrics and traces have the same fields as today, and rejected requests are counted.
- **Aliases** of 256 bytes pass this check and longer ones are refused, in fields, nested fields, skipped fields,
  inline fragments, and fragments and operations that aren't used. A fragment that isn't used still gets its usual
  error. The longest lookup by a unique index, with 16 long column names, still works.
- The schema snapshots don't change. `just fmt tidy vet lint test-race` and `just test-integration-local` pass.

## Reviews

- 2026-12-28, Codex, read-only, plan review pass 1, file SHA-256 `15ba8a1d…`, base `fafaa02`: changes required.
  It proposed the same approach before reading the plan, and again in a separate session that wasn't shown it.
  Four P1 and two P2 findings, all accepted. P1: the limits and time targets were incomplete, and compatibility,
  transaction outcomes and the order of checks needed defining case by case. P2: metrics for rejected requests
  and the `@asOf` test run, and the release type.
- 2026-12-28, Codex, read-only, pass 2 on the changes, file SHA-256 `5068000a…`: changes required. Six P1, two
  P2 and one P3 findings, all accepted. P1: compare copies within every group that can run together, test
  against the specification and not only graphql-go, use the parser's own option for locations, bound the cost
  of the remaining rules, state exactly which mutations run, and define the order of checks and the life of a
  transaction. P2: metrics before decoding, and targets for memory. P3: a wrong reference to the next plan. A
  prototype of the conflict rule agreed with a direct version of the specification's algorithm on 20,000
  generated queries.
- 2026-12-28, Codex, read-only, pass 3 on the changes, file SHA-256 `c2503fba…`: changes required, with no
  further general review needed. Three P1, five P2 and one P3 findings, all accepted. P1: compatibility rules
  for each kind of request, targets that cover every validation rule, and when a cancelled request can still
  commit. P2: stronger tests for the conflict rule and suggestions, and memory targets. P3: tidying the private
  note.
- 2026-12-28, Codex, read-only, check of the corrections, file SHA-256 `17670ccb…`: ready for approval. One P2
  finding about the private note, fixed. The rule for other methods was added afterwards, and matches today.
- 2026-12-28, Ben approved the plan in the Claude Code session, file SHA-256 `f29806ad…`, base `fafaa02`.
- 2026-12-28, Codex, read-only, code review of `6e15704..ebf739f`: changes requested. Three P1, three P2 and two P3
  findings, all valid. P1: some rules ignored the error limit until they finished, JSON with `variables` twice was read
  differently from today, and the missed memory target needs Ben's decision. P2: very large selection limits, test
  comments with more detail than needed, and when variables are checked. P3: wording of the docs and an error. All
  fixed in `fdf2bdd` except the memory target.
- 2026-12-28, Codex, read-only, review of the fixes, `ebf739f..fdf2bdd`: changes requested. Two P1, one P2 and one P3
  findings, all valid and fixed. P1: the rule about fragments that include themselves also needed the error limit, and
  Codex advised meeting the memory target rather than waiving it, by replacing the rules about values. P2: the same for
  unused fragments. P3: wording about suggestions.
- 2026-12-28, Codex, read-only, review of the fixes, `fdf2bdd..d736084`: ready. Three P3 findings, all fixed: tests for
  three more scalars and for the numbers in errors, and wording about the order of errors.
- 2026-12-29, Ben approved adding the alias limit, and accepted the missed time target below, in the Claude Code
  session, from a description and before the plan was changed.
- 2026-12-29, Codex, read-only, review of that change to the plan, file SHA-256 `c36b7b08…`, base `000a9e2`: ready.
  Two P2 and two P3 findings, all accepted: which error comes first, fragments that aren't used, and clearer
  wording.
- 2026-12-29, Codex, read-only, code review of the alias limit, `000a9e2..1148734`: changes requested. No problem
  in the code. One P1 and two P3 findings: Ben's approval of the final text of this plan must be recorded, and two
  tests could pass for the wrong reason. The tests are fixed.
- 2026-12-29, Ben approved the plan with the alias limit in the Claude Code session, file SHA-256 `c687168e…`,
  commit `8e044b1`.

## Outcome

Built and validated locally on 2026-12-28. To be released with PLAN-004, 008, 010 and 011.

- **Defaults:** no change needed. The largest realistic requests measured fit within them, apart from 1,000 inserts
  with their values written into the query, which fit when the values are in variables.
- **Same responses:** 12,812 recorded requests were replayed on the final code. 9,335 gave exactly the same response and transaction
  outcome, and each kind of difference in the rest is a change listed above, apart from the order of errors from
  several fields, which already varied from run to run. A set of 100 responses is kept as a test.
- **Which mutations run:** tested for every combination of method, content type, place, operation and variables.
- **Conflicts:** the same as the specification's algorithm on 12,000 generated queries.
- **Values, variables and fragments:** the same errors as graphql-go's rules on 220,000 generated queries. The tests
  that are kept use fewer.
- **Time and memory:** meets the private targets, with one exception that Ben accepted on 2026-12-29. The
  details are in the private note.
- **Alias limit,** added on 2026-12-29: tested for every format a request can be sent in, and with a lookup whose name
  is 1,107 characters. All checks pass again, and so do all 126 integration tests on TiKV, with none skipped.
- **Pages:** GraphiQL and Playground both opened in a browser with a query filled in, sent no statement until Run
  was pressed, and then showed the result.
- **`@asOf`:** all 8 `TestAsOf*` tests passed against TiKV and PD v8.5.5, and none skipped.
- `just fmt tidy vet lint test-race` passes. `just test-integration-local`: 113 passed and the 8 `@asOf` tests
  skipped, as in CI.
