# PLAN-015: Limit how long a request can run

Status: Complete
Owner: Claude
Risk: High (resource limits, transactions, connection isolation, secure defaults, public GraphQL API)
Last updated: 2026-12-29 (UTC)

## Objective

A GraphQL request has a time limit, 10 seconds by default. A request that reaches it sends no more work to the database, and the client gets an
error that says so if possible. The database has matching limits for the statements it has already been given.

TiDB's own limits come first. A stricter one still applies, and when one stops a query the client gets a clear error code.

## Scope

- Included: queries and mutations, a new setting, the errors, and docs, with a guide to giving the server's TiDB user a resource group. Also how
  `server.write_timeout` applies to GraphQL, and its name.
- Excluded: separate limits for roles, clients or mutations (limits for each role, read from TiDB, get their own
  plan), other database errors, new limits on schema refreshes, and `read_timeout` and `idle_timeout`, which have accurate names.

It builds on [PLAN-013](PLAN-013-mutation-outcomes.md), which already undoes a mutation when its request is cancelled.

## Design

1. **Setting.** `server.graphql_timeout`, default `10s`, at most `1h`. `0` turns off points 2 to 5 and 7, as with the depth, row and complexity limits,
   but not the errors for TiDB's own limits. A negative value is an error.
2. **In the server.** The request's context gets a deadline once its body has been read. It covers waiting for a database connection, every statement
   sent for the request, and the lazy fields `totalCount` and `aggregate`. It is checked again just before the operation runs.
3. **In the database.** The connections that serve requests also have session limits, one second longer than the setting, so that the server's is
   normally reached first. Both count within a statement:
   - `max_execution_time`, in milliseconds, for `SELECT`.
   - `innodb_lock_wait_timeout`, in seconds, for waiting for a row lock. TiDB allows at most 3600.

   Both are rounded up. A stricter limit already set in TiDB is kept.
4. **In the driver.** `readTimeout` and `writeTimeout`, five seconds longer than the setting. They are for each read or write, so they aren't a limit on
   the whole request, but a connection that stops answering can't hold up a commit, a rollback or a session reset for ever.
5. **Setting them.** The driver's timeouts are added to its configuration, which is parsed from the DSN as the driver does now. The user's DSN isn't
   rewritten. The session limits are set by one statement of the server's own on each new request connection, after the driver has applied the DSN.
   - The strictest limit wins: ours, one in the DSN, or one set in TiDB. The statement takes the lowest of ours, the session's value and TiDB's global
     value, such as `LEAST(@@SESSION.innodb_lock_wait_timeout, @@GLOBAL.innodb_lock_wait_timeout, 11)`. `0` means no limit, so it never wins.
     `server.graphql_timeout` is the way to allow more.
   - Because it runs last and by itself, nothing in a DSN can raise the limits, however it is written. So a DSN needs no rules of its own.
   - If it fails, the connection is closed and isn't used. The startup check uses one of these connections, so the server doesn't start if the limits
     can't be set.
   - It costs one round trip for each new connection, not for each request.
6. **A separate pool for the schema manager.** Reading a very large schema can take longer than a request should, so refreshes get at most 2
   connections of their own, without these limits. A refresh uses one at a time, so a manual one can overlap a scheduled one. Requests, health checks and
   the other startup checks use the main pool. The docs say that the total is `database.pool.max_open` plus 2.
   TLS is still set up once, and the pool metrics cover only the main pool.
7. **What the client gets.** HTTP 200, `"data": null` and one error, `the request took longer than the limit of 10s`, with the code
   `REQUEST_TIMEOUT`. There is never partial data. This is how PLAN-013 answers a cancelled request. For a mutation:

   | When the time runs out | Answer |
   |---|---|
   | Before the commit starts, including while the transaction starts | Rolled back, then `REQUEST_TIMEOUT` |
   | During a commit that works | The normal result |
   | During a commit that is refused | `REQUEST_TIMEOUT`, because nothing was saved |
   | During a commit whose outcome isn't known | `COMMIT_OUTCOME_UNKNOWN` |

   PLAN-013's `NothingSaved` decides between the last two, and doesn't change. A lost reply is unknown, and a commit that was never sent is refused.

   A query that had already finished without errors is also answered normally. A client that disconnects, or any other cancellation, is treated as now.
8. **When TiDB's own limit stops a query.** This works whatever the setting is, even `0`:

   | TiDB error | Code for a query | Message |
   |---|---|---|
   | 3024 execution time, 8175 memory for a query, 8253 and 8254 runaway query rules | `DATABASE_LIMIT_EXCEEDED` | `the database stopped this because it reached a limit` |
   | 1205 lock wait, 8176 memory for the server, 8252 resource group quota | `DATABASE_BUSY` | `the database is too busy, so try again later` |

   The first will probably happen again for the same request. One function recognises these errors, and is used in two places:
   - **Queries, and rows that a mutation returns:** in the errors of the finished result, which still have the original one, so that lists, batches and
     lazy fields are all covered. The field fails like any other, so other data can still be returned. For a mutation nothing is saved, as in PLAN-013.
   - **Mutations:** before the error becomes a typed result, because the original is lost there. It stays an `InternalError`, which has no code, with the
     message above.

   `REQUEST_TIMEOUT` and `COMMIT_OUTCOME_UNKNOWN` come before these. Messages don't name resource groups or settings.
9. **Resource groups.** A new page, `docs/how-to/limit-database-use.md`, shows how to give the server's TiDB user a group with a `QUERY_LIMIT`, using
   `EXEC_ELAPSED` and `KILL`. It needs no code. The page covers that:
   - It applies to new connections. Restarting the server applies it at once. Otherwise it depends on `database.pool.max_lifetime`.
   - It applies to schema refreshes too, which only escape the server's own limits.
   - It stops reads and lock waits, but in our test on v8.5.5 not an `UPDATE` that was running.
   - TiDB Cloud Starter and Essential don't have it. That is one reason why the server has limits of its own.
   - `WATCH` is optional, and separate. With `KILL` and `SIMILAR` it can block queries from other clients that only look alike.
10. **What operators get.** A warning in the log for 7 and 8, one for each TiDB error number in a request, with the operation's name and hash,
    which the request's logger already adds.
11. **Time to send the answer.** Today `write_timeout` starts when a request's headers have been read, so it also counts reading the body and running the
    query. If it runs out first, the client loses the connection without an error, and the query goes on. So the two settings had to be kept in step.
    When `graphql_timeout` is on, that clock stops once a GraphQL request's body has been read:
    - The write deadline is lifted then. No part of the answer is sent while the request runs, and points 2 to 4 limit the work.
    - When an answer is ready, it gets the whole of `response_timeout` (point 12) to be sent. A client that reads too slowly is still dropped. `0`, or
      less, is no limit, as now.
    - Answers are sent in two places, `sendEncoded` and `fail`. Both set the deadline first, through one function. If the handler ends without an answer,
      the deadline is set again too.
    - The two settings don't have to be kept in step, so there is no warning at startup. `COMMIT_OUTCOME_UNKNOWN` can be sent after a commit that stalled.
    - Sign-in and reading the body keep the deadline they have now, so uploads aren't less protected. Over HTTP/2, a request whose sign-in and upload take
      longer than `response_timeout` therefore still fails, as now, because Go can't bring back a stream that has expired.
    - With `graphql_timeout: 0`, and for every other endpoint and the GraphiQL page, it works as now.
    - It uses Go's `http.ResponseController`, which needs `Unwrap` on the logging wrapper. OpenTelemetry's has it. If one doesn't support it, the
      server's own deadline still applies, and a warning is logged once.
12. **A clearer name.** `server.write_timeout` becomes `server.response_timeout`, still `15s`. The old name keeps working in the config file, in
    `TIGQL_SERVER_WRITE_TIMEOUT` and as `--server.write_timeout`, with a warning at startup that gives the new one.
    - The usual order applies, whichever name is used: flag, then environment, then file. So an old environment variable still overrides a file that has
      the new name.
    - If both names are in the same place, the server doesn't start, and the error names both.
    - An explicit `0` is kept, and an empty environment variable is ignored, as for other settings. An old name that is only in the environment has to be
      looked for, because viper doesn't list it.
    - The docs and examples use the new name, with one note about the old one. Removing the old one would be a breaking change, for later.

**Limits of this.** The docs will say that:

- It stops work in the database, not in memory. That is bounded by the limits on rows, fields and selections.
- The last statement can run for its own full limit, and TiDB has no such limit for a write that is running.
- An answer can still be lost, for example if the network fails or the client gives up. No answer never means that nothing was saved.
- A request can hold its HTTP connection or stream for longer than before: until it has run, and then up to `response_timeout`. There is no exact limit
  on the first part, because the driver's limits are for each read or write. With the defaults it is normally 10 seconds, and 15 more if a commit,
  rollback or reset stalls. `shutdown_timeout`, and time limits in proxies, should allow for this.
- By default, a connection now fails if one read or write stalls for 15 seconds. That includes connecting, resetting a session and committing. If the
  reply to a commit is lost, the client gets `COMMIT_OUTCOME_UNKNOWN`.
- TiDB can sometimes report a time limit as its general error 1105. That isn't recognised, because it can mean anything.
- Proxies must keep session settings, as roles and `@asOf` already need.

## Decisions for Ben

- **10 seconds by default.** Anyone who raised `write_timeout` for slow queries must now set `graphql_timeout` instead, so this is a breaking change.
- **The name `response_timeout`.** With point 11, the old name would be right for GraphQL, but still wrong for every other endpoint, where the time
  includes the work.
- **The same limit for mutations.** One that runs out of time before its commit is undone, so a separate setting would only add something to configure.

## Rejected options

- **Only the server's limit, or only the database's.** The first can't end a statement that is running. The second is for one statement, and a request
  can send many.
- **Only resource groups.** TiDB has no rule by default, not every TiDB has them, and they are also for one statement.
- **A code for each TiDB limit.** A client can only do two things: change the request or try later. The log has the exact error.
- **`KILL` from another connection.** It needs a free connection when the server is busiest, and the right server behind a load balancer.
- **An optimizer hint on each query.** Every query builder would have to add it, and it doesn't cover locks.
- **One pool, with session limits set for each request or lifted for each refresh.** That adds round trips, or a reset that can fail.
- **Shortening `write_timeout`.** It closes the connection without an error.
- **A write deadline of `graphql_timeout` plus a few seconds.** A commit that stalls is only given up after the driver's own limit, so its answer would
  be lost. A client with a slow connection could also get less time than now to read a large answer.
- **Working out one setting from the other.** It hides a database limit in an HTTP setting, and needs rules for `0` and short values.
- **Other names.** `request_timeout` is too close to `graphql_timeout` and `REQUEST_TIMEOUT`. `http_response_timeout` doesn't match the settings beside it.
- **Partial data after `REQUEST_TIMEOUT`.** A client could take a missing value for a real one, and it would depend on timing.
- **HTTP 504 or 408.** The operation ran, and the server uses 200 for that.

## Steps

1. Move this branch and PLAN-013's onto `main`, for `just test-integration-local-full`.
2. Write failing tests for a slow query, a lazy field and a mutation that waits.
3. Add the setting, its checks and the DSN function. Add the schema manager's pool, and close both at shutdown and if startup fails.
4. Add the deadline and the errors to the handler. Give lazy fields the request's context.
5. Write the resource group guide. Update `configuration.md`, `endpoints.md`, `ops-guardrails.md`, `config/defaults.yaml` and the example
   configs, with advice for anyone who raised `write_timeout`.
6. Add points 11 and 12, with failing tests first.

## Validation

Unit and handler tests, with a fake database:

- A query, a lazy field, and a mutation in each row of the table above, with and without a failed session reset.
- A client that disconnects gets the same as before, and isn't logged as too slow. A finished result without errors is sent.
- A commit that fails before anything is sent, partway through sending, or while waiting for the reply, and one that is slow but works.
- The connection settings: default, `0`, negative, fractions, the maximum, and a DSN with driver timeouts that are stricter, weaker,
  `0` or negative. Everything else in the DSN stays the same: credentials, special characters, TLS, DSN files, and roles on or off.
- Startup fails if the limits can't be set, and closes both pools.
- Each TiDB error in the table, with the setting on and at `0`: in a list, partway through its rows, in a nested list, a cached batch, both lazy fields,
  a mutation, a row it returns, and a request where another mutation worked. Error 1105 and others don't change.
- One failed batch gives one warning.

Handler tests: every kind of answer sets the deadline before it is sent, including a 500, each refusal and a mutation's. With `graphql_timeout: 0`,
nothing touches it. A panic doesn't leave it lifted.

With a real HTTP server, over HTTP/1.1, TLS and HTTP/2, and with every wrapper on (logging, OpenTelemetry, CORS, rate limits, sign-in):

- With `response_timeout` shorter than the time a request runs, the client gets the normal answer, and the next request on the connection works.
  `REQUEST_TIMEOUT` and `COMMIT_OUTCOME_UNKNOWN` once each.
- A client that stops reading a large answer is dropped after `response_timeout`. Over HTTP/2, another stream on the connection isn't.
- With `graphql_timeout: 0`, and for `/health` and the GraphiQL page, the deadline is the same as before.
- A slow upload, and a slow sign-in, that take longer than `response_timeout` fail over HTTP/2, as before.

Configuration tests: each name alone in the file, the environment and flags, the order between them with the names mixed, `0`, an empty variable, both
names in one place, and the warning.

Integration tests, on TiDB alone and on the full stack:

- A slow list, `totalCount` and `aggregate` get the error on time. Each statement ends within its own limit plus 2 seconds, one that starts late too.
- A mutation that waits gets the error, saves nothing, and holds no locks after its lock wait limit plus 2 seconds.
- A connection that stops answering during a commit, rollback or reset is given up on time, with the answer from the table.
- Slow queries and lazy fields again for a role, for `@asOf`, and for both together. Mutations again for a role.
- With limits in TiDB, the DSN and the setting together, the strictest one applies. That includes DSN values that are expressions, that have a scope or
  SQL comments, and an account with no special privileges. A stricter one in TiDB stops a query
  with `DATABASE_LIMIT_EXCEEDED`, and a short lock wait gives a mutation the busy message.
- The guide's commands, run as written on the full stack, stop a slow query with `DATABASE_LIMIT_EXCEEDED`. This is a recorded manual check.
- After timeouts, pooled connections still have the right limits, role, time zone and snapshot.
- Schema refreshes don't have the limits, and work while a request pool of one connection is busy.

Then `just fmt tidy vet lint test-race`, both integration recipes, and an independent code review. The recipes run with `-count=1`. Record the full-stack
run, with every `TestAsOf*` passed and nothing skipped.

## Release

PR title: `feat!: limit how long a request can run`. PLAN-013 must be merged first, and both go in the same release. Ben merges the release PR. It is done
when the image is published.

## Reviews

- 2026-12-29, Codex, plan review, `d1e5d204ac2e`: changes required, but it would keep the design, including the separate pool, the default and one
  limit for mutations. Fixed: the answer for each commit outcome, the driver's timeouts, the DSN rules, the startup check, the maximum, the number of
  connections, what the docs promise, and the wording. Rejected: a deadline for the replay that builds PLAN-013's answer after an undone mutation,
  because it runs no SQL and the answer would be lost, and reading the session limits back at startup, because setting them already fails if it can't be
  done.
- 2026-12-29, Codex, second plan review, `2438dda2a811`: changes required, for the details of 3 to 5. All fixed as it suggested. A DSN can only lower
  the limits, and isn't rewritten. PLAN-013's rules alone decide what a failed commit means. Ranges, rounding, metrics and slow commits are covered,
  and so are roles with `@asOf`. It accepted the rejected deadline. Reading the limits back isn't needed, because they are always set.
- 2026-12-29, Ben asked for clear errors for TiDB's own limits and the resource group guide: points 8 and 9.
- 2026-12-29, Codex, third plan review, `a9f7cf6bba3a`: changes required, but it agrees with the direction, both codes and the guide. All seven
  findings are fixed. Mutation errors are recognised before they become typed results. The strictest of three limits wins. `0` doesn't turn off the
  errors for TiDB's limits. The docs are exact about stalled connections, resource groups and 1105.
- 2026-12-29, Ben approved `fefb9e00785c` in the Claude Code session.
- 2026-12-29, Codex, code review, base `7eae350`, diff `d29834efba6a`: changes required. It found mutation answers, the second pool and both error codes
  sound. Fixed: tests that could pass for the wrong reason, missing tests for connections that fail at an exact point, imprecise docs, and a failed
  session reset being taken for the reason that a statement failed. Not fixed yet: some DSNs could raise the limits, because the driver sets everything in
  one statement. That needs the change to point 5 above, which needs approval.
- 2026-12-29, Codex, review of that change (`b41f8de68848`) and of the fixes, diff `a0806dce9d02`: ready, and it recommends the change. While building it:
  pass on the connection's context, close the connection on any failure, and never return `driver.ErrBadConn`, because database/sql would retry without
  saying so. Test a failed and a cancelled statement, a server whose request pool can't start while the schema pool can, and a pool with tracing.
- 2026-12-29, Ben approved the change to point 5, as in `b41f8de68848`, in the Claude Code session.
- 2026-12-29, Codex, review of the changed point 5 as built, diff `7d64460bb758`: ready, with one P2. The driver's own setup could still cause a silent
  retry. Fixed.
- 2026-12-29, Codex, review of that fix, diff `166251765b6d`: ready, with no findings.

- 2026-12-29, Ben found `write_timeout` confusing, and asked for each GraphQL request to have its own write deadline and for the name to change to
  `response_timeout`, with the old one still working: points 11 and 12, and the parts of the plan that depend on them.
- 2026-12-29, Codex, review of points 11 and 12, `acd0b96c7478`: changes required, but it prefers this deadline to a fixed one. All fixed as it suggested:
  what HTTP/2 can't do, the limit on how long a request can take, every place that sends an answer, the order when names are mixed, and the tests.
- 2026-12-29, Ben approved points 11 and 12, as in `47f6705bec4d`, in the Claude Code session.
- 2026-12-29, Codex, review of points 11 and 12 as built, diff `8d70729e862d`: ready, with two P2s and a P3. All fixed: an old value that is overridden
  can't stop the server, more tests over HTTP/2 and with sign-in, and exact docs.
- 2026-12-29, Codex, review of those fixes, diff `850aac45a482`: ready, with one P3, a test that could hang if it failed. Fixed.
- 2026-12-29, Ben accepted the change in the Claude Code session.

## Outcome

The whole design is implemented, with the change to point 5 and with points 11 and 12. Checks on the final code, 2026-12-29:

- `just fmt tidy vet lint` and `just test-race` passed.
- `just test-integration-local-full`, on TiDB, TiKV and PD v8.5.5: 141 passed and none skipped, with every `TestAsOf*`.
- `just test-integration-local`: 131 passed. Only the 10 `TestAsOf*` tests were skipped.
- After those, only one unit test changed, for the last P3. Lint and that package's race tests passed again.
- By hand, before the change to point 5: the guide's commands, as written, stopped a slow query after 30 seconds with `DATABASE_LIMIT_EXCEEDED`.

Left as planned: TiDB doesn't stop a write that is running, and can report a time limit as its general error 1105, which isn't recognised.
