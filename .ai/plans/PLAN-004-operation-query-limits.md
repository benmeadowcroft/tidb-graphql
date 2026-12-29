# PLAN-004: Enforce query limits across the whole operation

Status: Complete
Owner: Claude
Risk: High (resource limits; also changes behaviour of the public GraphQL API and secure defaults)
Last updated: 2026-12-28 (UTC)

## Objective

One check, made before anything runs, limits the total depth, rows and complexity of a GraphQL operation, and
the size of an introspection result. The limits are on by default.

## Scope

- Included: a cost check for the whole operation that replaces the per-field one, an introspection budget,
  default limits, and docs.
- Excluded, each for its own plan: a deadline for reads; batching below to-one fields together with a limit on
  SQL statements; the cost of `where` filters and nested mutation inputs.

This is built last of the four plans released together, after PLAN-010, PLAN-009 and PLAN-008. The check is one
more step in PLAN-009's sequence, after validation and before the mutation transaction.

An earlier draft covered the excluded work too. Reviewers found it too broad, and its statement counts depended
on batching changes that weren't settled.

## Design

**What it relies on.** By this point the document is valid, has at most `server.graphql_max_selections`
selections with fragments expanded, and is tied to one schema snapshot. So the check can walk the operation
directly, with no cached results and no rules for invalid documents.

**How cost is counted.** Costs are estimates made from page sizes, before any rows are read. When the resolver
builds the schema, it records what kind each field is, from the table below, and its page-size rules. Nothing is
guessed from field names. A field with no recorded kind fails a test, so new kinds can't be missed.

| Field | Depth | Rows, for each parent row | Its selections are resolved |
|---|---|---|---|
| List of rows: root, relationship, edge list or vector search | 1 | page size, for each place the rows appear, and at least once | once per list |
| `nodes` | 0 | counted by the list | once per row |
| `edges` | 0 | counted by the list | once per row |
| `node` in an edge | 0 | 0 | once |
| Single row: root lookup, `node`, to-one | 1 | 1 | once |
| Row returned by a mutation | 1 | 1 | once |
| Other wrappers: namespaces and mutation results | 0 | 0 | once |
| About a list: `pageInfo`, `totalCount`, `aggregate` and what they contain | 0 | 0 | once |
| Plain value: a column, `id`, the values in mutation errors and deletions, and `_schema` in an empty schema | 1 | 0 | - |
| `__typename` anywhere, and an edge's `cursor`, `distance` and `rank` | 0 | 0 | - |

- **Places rows appear** are each `nodes`, and each `node` in `edges`, counting aliases. A query for both
  `nodes` and `edges { node }` returns every row twice, so it counts twice. A list with neither still counts its
  page once, because the rows are fetched.
- **Complexity** adds one for every selected field, for each object it is resolved on. So `cursor` on a page of
  100 adds 100, and `pageInfo` adds one. A column that holds a list of values, such as a `SET`, counts as one.
- Root fields are added together for rows and complexity. Depth is the deepest.
- Copies of one field are merged first, so they count once, as they run. Aliases count separately.
- Branches for different types are all counted, although only one can apply to a row. `@skip` and `@include` are
  ignored, so conditional fields count. Both can only make the estimate higher.
- Rows are those returned. The extra row fetched to see whether there is another page isn't counted.
- Arithmetic is checked. A total too large to hold is over any limit that is on.
- Today, plain columns count towards rows. They no longer will, so a row limit someone has set will allow wider
  queries, but now applies to the whole operation. The release notes say to review it.

**Page size** is the size that will be fetched. The check runs before graphql-go works out argument values, so
it does that itself for page-size arguments, as graphql-go does:

- A value written in the query is used as it is.
- A variable uses the value sent. If none was sent, or it is `null`, it uses the operation's default.
- If there is still no value, the argument counts as left out.

The planner's own functions then apply the server's defaults and maximums, which differ for ordinary and vector
lists, and for forward and backward pages. If a value is invalid the request will fail anyway, so the maximum is
used. The client may then see the limit error first.

`planner.EstimateCost`, `WithLimits` and the per-resolver calls are removed, so there is one answer to whether a
query is allowed.

**Introspection** is counted by walking the query over the real schema and adding one for every field on every
object it would return. It covers aliases, fragments, type references, and arguments such as
`includeDeprecated`. It reads the schema one object at a time without building lists first, and stops as soon as
it passes the budget. The budget is twice the cost of graphql-js's default `getIntrospectionQuery()`, stored in
the repository with its version. It is worked out once for each role's snapshot, so it scales with the schema
and needs no setting.

`__schema` and `__type` count only against this budget. Everything else counts only against the three limits. An
operation with both must pass both.

**Defaults.** Depth limits the shape of a query, not its size, so both size limits are turned on. `0` turns one
off.

| Setting | Now | Proposed | Effect at the default page size |
|---|---|---|---|
| `graphql_max_rows` | 0 | 100,000 | Two nested lists (10,100 rows) pass. Three (1,010,100) don't. |
| `graphql_max_complexity` | 0 | 250,000 | 10,100 rows with about 20 fields each pass. With 30 they don't. |

These are starting values. Step 1 checks them, and any change comes back to Ben.

**Errors.** The whole operation is rejected with HTTP 422, code `QUERY_LIMIT_EXCEEDED` and a message naming the
limit, its value and the query's cost. Today a limit error is returned with HTTP 200 against one field. This plan first
had HTTP 400. [PLAN-011](PLAN-011-http-statuses.md) changed it before release.

**Release.** All four plans are released together, and PLAN-011 joined them on 2026-12-29, so corrected queries
never ship without limits on what they can read. Ben chose this on 2026-12-28. It replaces the usual rule in
`.ai/README.md` that such a fix goes out alone as a patch, and approving this plan accepts that.

- They are built in the order PLAN-010, PLAN-009, PLAN-008, PLAN-004, on one local branch, one commit each. Each
  gets its own code review, and then the whole branch gets one. Nothing is pushed until they are all done,
  checked and reviewed. PLAN-011 is built last.
- One PR, with the `security` label, titled `fix!: return complete results and limit whole queries`. The squash
  message is written by hand, because GitHub's own would lose the entries. It has a `BREAKING CHANGE:` note,
  each plan's `fix:` entries on their own lines, and a `Release-As: 0.13.0` footer. Without that, release-please
  would propose 1.0.0.
- Ben approved the push and the PR in the Claude Code session on 2026-12-29. The branch is pushed as one commit
  with the final files, so the commits named in these plans aren't on GitHub.
- The automatic release skips minor versions, so Ben checks the changelog and merges the release PR. The work is
  done when the image is published.
- The release notes say which queries are now rejected and how to change the limits.

## Rejected options

- **Four PRs.** Each would be easier to read on GitHub, but the first to merge could be released without the
  others, and each push would show part of the work. If one plan gets stuck, what to release comes back to Ben.
- **Count each page once, however often its rows appear.** Simpler, but the response could then hold more rows
  than the limit.
- **Repair the existing estimator.** It sees one field at a time and has no types, so it can't total an
  operation or reliably recognise lists.
- **Add up the existing estimates across root fields.** Smaller, but it keeps the guesses from field names.
- **Share one prepared version of the query with the resolvers.** Would keep the two consistent, but it repeats
  graphql-go's own work and changes every resolver.
- **Include a statement limit now.** An accurate count depends on which fields are batched, which needs its own
  changes. Rows and complexity still bound the operation meanwhile, and PLAN-010 reduces statements for nested
  lists.
- **A fixed introspection limit, or a depth limit for it.** A fixed one would be wrong for large or small
  schemas. The standard query is already deep, and depth ignores repeated fields.
- **Leave the new limits off.** The default configuration would still accept very large queries.

## Steps

1. Record costs and timings for representative queries, and check the proposed defaults against them.
2. Add tests for each rule.
3. Record field kinds in the resolver and build the cost check.
4. Add the introspection budget.
5. Add the step to the request sequence and remove the per-field limits.
6. Set the defaults. Update the configuration, performance and query-planning docs, and
   `tidb-graphql.yaml.example`.

## Validation

- **Limits.** Each one accepts a query exactly at it and rejects one just over, with no transaction or
  statement. This holds for every kind of field in the table, aliases, several root fields, inline fragments and
  repeated spreads. A limit set to `0` rejects nothing.
- **Page size.** For requests that run, the value used matches the one the resolver receives. Covers values in
  the query, variables, `null` and missing variables with and without a default, server defaults, zero, and
  forward, backward and vector pages. A request with an invalid value always fails, with either error.
- **Estimates.** With full pages, rows and fields in the response never exceed the estimate. Covers three
  relationship levels, several root fields, `nodes` and `edges` together and under aliases, `cursor`, vector
  results, mutation results and an empty schema.
- **Introspection.** The count equals the fields in the actual result, on both snapshot schemas and on generated
  ones with 200 tables, many enums and many relationships. The queries used by GraphiQL, Playground and
  graphql-js pass on all of them. Three copies of the standard query under aliases are rejected. An operation
  that mixes both kinds is held to both sets of limits.
- **Speed and memory,** on the machine named in the results, at the default selection limit. The cost check
  takes under 10 ms. On 200 tables, working out the budget and rejecting an introspection query over it each
  take under 100 ms. An operation with both kinds takes no longer than the two together. Allocations are
  recorded.
- Every query in the docs and tutorials passes the new defaults, and the schema snapshots don't change.
- `just fmt tidy vet lint test-race` and `just test-integration-local` pass.

## Reviews

An earlier, wider draft had three Codex review passes on 2026-12-28 and two design reviews.

- 2026-12-28, Codex, read-only, plan review pass 1 of the narrower design, file SHA-256 `5143cb84…`, base
  `fafaa02`: changes required. It agreed with the narrower scope. Three P1 and two P2 findings, all accepted.
  P1: how page-size arguments are worked out, the rules for several kinds of field, and a fixed definition for
  the introspection budget. P2: clearer speed targets, and the release version.
- 2026-12-28, Codex, read-only, pass 2 on the changes, file SHA-256 `0577513b…`: revise before approval. Two P1
  and three P2 findings, all accepted. P1: rows that appear in two places were counted once, and fields inside
  an edge were counted once per list. P2: how `null` is handled, the `@asOf` check (moved to PLAN-008), and
  timing for operations of both kinds.
- 2026-12-28, Codex, read-only, pass 3 on the changes, file SHA-256 `e467f191…`: approve the design. Three P2
  findings, all accepted: which error an invalid page size gives, a few fields missing from the table, and the
  build order in the Release section.
- 2026-12-28, Ben approved the plan in the Claude Code session, file SHA-256 `62431d01…`, base `fafaa02`.
- 2026-12-28, Codex, read-only, code review of `affa1ca..54eb2de`: changes requested. One P1, four P2 and three P3
  findings, all accepted. P1: the check converted a variable again for each use. P2: costs could change after a schema
  was published, rows that mutations read but don't return (kept as designed, and documented), and tests that left out
  batching, a second database, 200 tables and simultaneous requests.
- 2026-12-28, Codex, read-only, review of the fixes, `54eb2de..d1dcb13`: changes requested. One P1, three P2 and two P3
  findings. The P1, that long names used many times are slow to process, was measured at 5 ms, which is inside the
  target, so it needs no change. It is now in the benchmark. The rest are fixed: variables with no value were
  looked up slowly, and some tests and claims were too weak.
- 2026-12-28, Codex, read-only, review of the whole branch, `fafaa02..d1dcb13`: the design is sound, changes requested.
  Findings about this plan are fixed, in the docs. The others are about behaviour that is the same in `main`, and were
  given to Ben directly.
- 2026-12-28, Codex, read-only, review of those fixes, `d1dcb13..ba1097a`: the code is right, changes requested to
  two claims in this plan. One P2 and one P3 finding, both corrected in the Outcome. More benchmarks were
  suggested, for long variable names, other sizes of variable and parallel requests. They weren't added, because
  the check now does the same work for each use of a variable however large its value is.

## Outcome

Built and validated locally on 2026-12-28. To be released with PLAN-008, 009, 010 and 011. Timings are on an Apple
silicon Mac with Go 1.26.12.

- **Defaults:** kept as proposed. Costs of representative queries on the tutorial tables:

  | Query | Rows | Complexity | Allowed |
  |---|---|---|---|
  | Every column of a page of 100 orders | 100 | 606 | yes |
  | A dashboard of orders, users and products | 200 | 616 | yes |
  | 25 orders, each with 25 items and their products | 1,300 | 7,152 | yes |
  | 100 orders, each with 100 items and their products | 20,100 | 110,802 | yes |
  | The same twice in one query | 40,200 | 220,404 | yes |
  | Three nested lists of 25, wide | 31,900 | 130,077 | yes |
  | Three nested lists of 40, wide | 65,640 | 332,922 | no |
  | Three nested lists of 100 | 1,010,100 | 1,020,202 | no |

  The largest query in the docs has a depth of 4, 1,005 rows and a complexity of 2,028.
- **Limits:** 30 queries, covering every row of the table, are each accepted at exactly their cost and, where that is
  above 1, rejected at one less. A rejected query or mutation starts no transaction and runs no statement.
- **Estimates:** for 50,000 random queries where every list was full, the complexity was exactly the number of fields in
  the response, and the rows were never fewer. The checked-in test runs 3,000. On TiDB, nine queries over every kind of
  relationship, one of them between two databases, match exactly, with batching and without.
  In total, each reads no more than the estimated rows plus one for each list.
- **Page size:** the 19 cases listed above match the number of rows the resolver returns.
- **Introspection:** the count equals the result for 12 kinds of query on three generated schemas, and for the
  graphql-js, GraphiQL and Playground queries on both snapshot schemas, and for the graphql-js one on 200 tables. All
  three are within the budget, also with 200 tables. Two copies of the standard query pass and three don't.
- **Speed:** measured by `BenchmarkCostCheck`, on 200 tables. Near the selection limit, with 4,800 of 5,000, the
  check takes 0.7 ms and allocates 1.1 MB. Long names and many variables take it to 5 ms at most. The first
  introspection query, which works out the budget, takes 1.7 ms. Rejected ones take 5 to 6 ms, with or without
  other fields, and the slowest found outside the benchmark took 12 ms. Using a 4 MB variable 2,400 times takes 1.3
  ms and allocates 10 MB.
- **Every field has a kind:** checked on flat, namespaced and empty schemas.
- **Different from the plan:** the error for introspection gives the budget but not the query's cost, because counting
  stops at the budget.
- **Mutations:** a mutation that returns no row still reads the one it created. As designed, only rows it returns count.
- **Also fixed:** a new test runs every query in the docs that uses the tutorial tables through validation and the
  limits, with searches by text checked as searches by vector. It found 11 that were already invalid, mostly lower-
  case enum values. They are fixed in their own commit.
- `just fmt tidy vet lint test-race` passes. All 126 integration tests pass against TiKV and PD v8.5.5, and none
  skipped.
