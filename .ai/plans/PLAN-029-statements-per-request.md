# PLAN-029: Run fewer SQL statements per request, and limit them

Status: Complete
Owner: Claude
Risk: High (resource limits, SQL, secure defaults, public GraphQL API)
Last updated: 2027-01-01 (UTC)

## Objective

The number of SQL statements follows the shape of a query, not the number of rows it returns, and a setting limits it for every request.
What a nested list needs is prepared once, not for every parent row.

## Scope

- Included: lists below to-one fields, vector search results and cursor pages, `totalCount` and `aggregate` in nested lists, nested `last`
  pages, and a limit on statements for queries and mutations.
- Excluded: nested pages with `after` or `before`, aliased root fields and mutations still run their own statements. The limit covers them.

## Design

1. **Every list of rows is a parent group,** so the lists below it are read for all its rows together. To-one fields, vector search and
   edge-list pages with a cursor didn't register theirs.
2. **Totals.** `totalCount` and each `aggregate` selection run once for a chunk of up to 1,000 parents, when the first parent asks. The
   statement joins the parents by position, as the batches for rows do, and groups by that position. A parent that isn't in the batch has
   no matching rows and needs no statement: counts, also distinct ones, are 0 and the rest is null, as in SQL. Before, some of these were
   null in a batch, and different when the list was read alone.
3. **`last`** without a cursor is read in the reversed order for all parents, and the rows are turned round.
4. **Preparing a list.** The page, order, filter, index check, columns and cache key are prepared once per parent group and field. Errors are
   kept too. The key has **all** field nodes that were merged, because a fragment can be merged with different fields in different places.
   A chunk has fewer than 1,000 parents if the filter and keys need more than TiDB's 65,535 parameters. A statement for one parent needs as
   many parameters as the query for it alone, so no filter stops working.
5. **Limit.** New setting `server.graphql_max_sql_statements`, default **1,000**, 0 for no limit.
   - There is one counter per request. Each statement that a resolver runs takes one, also if it fails. Statements for transactions, roles
     and snapshots don't count, so a rollback always works.
   - Each statement is counted in one place: in the transaction for a mutation, and where the executor is chosen for a query.
   - The statement over the limit doesn't run, and the request is cancelled. If a request reaches two limits, the first decides the answer.
   - The answer is HTTP 200 with no data and one error, with the code `QUERY_LIMIT_EXCEEDED`, the limit and the setting. A mutation is
     rolled back. The other limits use the same code with HTTP 422, because they refuse a request before it runs.

### Measured

100 customers with 100 orders each, one item per order, on v8.5.5 and v8.5.8:

| Query | Statements before | After | Time before | After |
|---|---|---|---|---|
| Three levels of lists | 12 | 12 | 400 ms | 399 ms |
| List below a to-one field | 102 | 3 | 98 ms | 23 ms |
| `totalCount` for 100 parents | 102 | 3 | 98 ms | 26 ms |

### Decisions

- **Setting.** Ben chose the name, which says that it counts SQL and not GraphQL operations.
- **Default of 1,000.** Most queries need tens of statements. The default mostly affects mutations with about 1,000 nested rows.
- **Title:** `fix!:`, because the limit can refuse requests that worked. The changelog and the upgrade guide name the setting.

## Rejected options

- **Work out the number before running.** Nothing would run for a refused request. But it has to repeat every batching decision of the
  resolvers and assume full pages, so it refuses queries that need few statements.
- **Only the limit, without batching.** It would refuse ordinary queries such as `totalCount` in a list.
- **Totals in the same statement as the page.** One statement less, but it complicates distinct counts, empty parents and index use.

## Steps

1. Tests, then points 1 to 3, point 4 and point 5.
2. Docs: configuration, endpoints, observability, upgrade guide, batching, performance and guardrails.

## Validation

- Batched and unbatched answers are equal, including cursors and page flags: key types, composite keys, all kinds of list, two databases,
  vector search, empty parents, more than 1,000 parents, and `@asOf`.
- Tests assert the number of statements, and that a list is prepared once: with other arguments, in merged fragments, and now next to the past.
- Room in the parameters for two parents, one and none, for keys of one and two columns.
- Limit: at it, one over, 0 and negative, for queries, mutations, nested creates, aliases and cursor pages, for concurrent requests and with a
  timeout. The pooled connection works afterwards, also with roles and `@asOf`.
- Plans on a large table read only the parents' rows. Lint, unit and race tests, full suite with TiKV and no skips on both versions.
- Each part of the change is broken on purpose, one at a time, and a test has to notice.

### Results

On 2027-01-01, with the final code:

- Lint, unit tests and race tests pass.
- The full suite with TiKV passes on v8.5.5 and v8.5.8: 204 tests each, no failures and no skips. That includes the tests with `@asOf`.
- After the code review only tests and docs changed. The changed unit and integration tests were run again, the latter on both versions.
- 20 deliberate breaks, one at a time. Tests noticed 19. Nothing noticed that the setting didn't reach the handler, so
  `TestStatementLimitSetting` was added. It fails with that break and passes without it.

## Reviews

- 2027-01-01, Codex, plan review in three rounds. Fixed: totals of empty parents, lists below vector search results, which statements count and
  which limit decides the answer, and the parameters of a statement for one parent.
- 2027-01-01, Ben approved the plan in the Claude session, with the name of the setting, its default, the title and the change to empty
  aggregates.
- 2027-01-01, Codex, code review of 6c8b158: changes requested, no P0. Fixed: the upgrade guide promised objects for `sum` and `avg` without
  rows, which are null as in any other list (P1), these results weren't recorded (P1), and tests for cursor pages at the limit, for preparing
  a list once and for both limits in one request (P2).
- 2027-01-01, Codex, code review of the changes up to bcc6d7b: approved, earlier findings resolved. Fixed afterwards: a test that needed the ones
  before it (P2) and a sentence in the docs (P3).

## Outcome

Everything in the scope is done, as designed. The branch is ready for its PR, and for 0.15.0. Nested cursor pages, aliased root fields and
mutations still run their own statements, within the limit.
