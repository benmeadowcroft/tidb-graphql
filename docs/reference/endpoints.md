# HTTP endpoints

All endpoints are served on the configured `server.port` (default `8080`).

## /graphql

Runs GraphQL queries and mutations. Protected by OIDC when `server.auth.oidc_enabled` is true. Otherwise it is open to anyone who can reach it, which [has to be allowed](auth.md#client-authentication).

- Method: `POST`
  - The body is JSON with `query`, `operationName` and `variables`, or only the query text. The `Content-Type` header must say which: `application/json` or `application/graphql`.
  - A form body (`application/x-www-form-urlencoded`) or a query in the URL also works, but only for queries, not mutations.
  - A request with a query in both its URL and its body is refused, and so is one that gives `query`, `operationName` or `variables` more than once. `operationName` and `variables` are read only from the place that has the query, and ignored in the other.

- Method: `GET` or `HEAD`
  - Takes `query`, `operationName` and `variables` in the URL. Only for queries, not mutations.
  - When the `Accept` header has `text/html` and no JSON type, serves a page for writing queries instead: GraphiQL if `server.graphiql_enabled` is true, otherwise GraphQL Playground. A query in the page's URL is filled in, but doesn't run until you press Run. Add `raw` to the URL to get JSON instead.

To check whether the server is up, use `/health`. A request to `/graphql` without a query is an error, unless a browser is opening the page.

### Responses

Responses follow the [GraphQL over HTTP specification](https://http-spec.graphql.org/September2026/). The status is the same for every client:

| Status | Meaning |
|---|---|
| 200 | The operation ran. Some or all of its fields can still have failed, so check `errors`. |
| 400 | The request can't be read: a malformed body or URL, or a syntax error in the query. |
| 405 | A mutation sent by `GET` or `HEAD`, or a method that isn't supported. The `Allow` header lists the ones to use. |
| 413 | The body is too large. |
| 415 | The body's `Content-Type` is missing or isn't supported. |
| 422 | The request can be read but is refused: there is no query, the query is invalid or over a limit, or a variable has the wrong value. |

- A response has `data` only if the operation ran. It is `null` if a required field failed. A request that is cancelled or [takes too long](#time-limit) can also have `"data": null`, whether or not it ran.
- For a response with both `data` and `errors` the specification recommends the status 294, which is new. This server uses 200.
- For 400, 405, 413, 415 and 422 the body has GraphQL `errors` that say what is wrong. Some have a code in `errors[0].extensions.code`.
- Signing in, roles, rate limits and a schema that isn't ready have their own statuses, such as 401, 403, 429 and 503. Those don't always have a GraphQL body.

The `Accept` header decides the content type:

| `Accept` | 200 | 400 to 422 |
|---|---|---|
| Names `application/graphql-response+json` | `application/graphql-response+json` | `application/graphql-response+json` |
| Names both, but prefers `application/json` | `application/json` | `application/json` |
| Only `application/json`, `*/*` or nothing | `application/json` | `application/graphql-response+json` |

If the header refuses one type with `q=0`, the other is used, as long as the header accepts it, by name or with a wildcard. If it accepts neither, the server still answers with one of them, and not with an error.

### Responses to mutations

A request's mutations share one transaction, which is finished before the response is sent. Either all of their changes are saved or none are:

| Response | Saved |
|---|---|
| Every mutation returned a success type or `NotFoundError` | Everything |
| Any mutation returned another error type | Nothing |
| `errors`, with `"data": null` | Nothing, unless the code is `COMMIT_OUTCOME_UNKNOWN` |
| `errors`, with the code `COMMIT_OUTCOME_UNKNOWN` | Everything or nothing. The connection to the database failed while saving, so the server can't tell. |
| HTTP 500 from this server | Nothing |
| No response, part of one, or an error from something in between, such as a proxy | Everything or nothing |

- Select `__typename` on every mutation. Without it, an error type that the query doesn't mention looks like an empty object.
- A mutation that worked, but was undone, returns `InternalError`. Its message says whether another mutation failed or the changes couldn't be committed.
- An error in a field that a mutation returns, such as a related row that the role may not read, undoes the changes too.
- If nothing was saved, sending the request again can't repeat a change.
- If you can't tell, sending it again could. Check whether it was saved first. If the change isn't there, that doesn't prove it won't be, because a commit can still be finishing.
- To make sending a create again safe, let the client choose a unique value, such as an order number in a column with a unique index. While the first row exists, a second one is refused.

### Request limits

These are checked before a query is validated or run:

| Limit | Default | Setting | Error |
|---|---|---|---|
| Request body | 4 MiB | `server.graphql_max_body_bytes` | HTTP 413, `REQUEST_TOO_LARGE` |
| Query text | 256 KiB | `server.graphql_max_query_bytes` | HTTP 422, `QUERY_TOO_LARGE` |
| Selections | 5,000 | `server.graphql_max_selections` | HTTP 422, `QUERY_TOO_LARGE` |
| Nested brackets | 100 | none | HTTP 422, `QUERY_TOO_LARGE` |
| Length of an alias | 256 bytes | none | HTTP 422, `QUERY_TOO_LARGE` |

The error code is in `errors[0].extensions.code`. If a query is too long because it has values written into it, send them as variables instead.

The alias limit covers every operation and fragment in the request. Field names from your schema can be longer.

### Operation limits

A valid query is also checked for how much it could return, before a transaction starts or anything reaches the database. The whole operation is counted, and if it is over a limit none of it runs.

| Limit | Default | Setting | What counts |
|---|---|---|---|
| Depth | 5 | `server.graphql_max_depth` | Each list or single row inside another, plus one for a column |
| Rows | 100,000 | `server.graphql_max_rows` | The full page size of every list, for every row it is inside, and single rows |
| Complexity | 250,000 | `server.graphql_max_complexity` | Every field, once for each row it would be returned on |

The error is HTTP 422 with the code `QUERY_LIMIT_EXCEEDED`, and gives the operation's cost and the limit that it is over. A limit of `0` turns it off.

For example, this has a depth of 3 (`orders`, `orderItems`, `quantity`). It could return 10 + 10 × 20 = 210 rows, and 2 + 10 × (3 + 20) = 232 fields:

```graphql
{
  orders(first: 10) {
    nodes {
      id
      orderItems(first: 20) {
        nodes { quantity }
      }
    }
  }
}
```

- `nodes`, `edges`, the `node` in an edge and `pageInfo` don't add depth. The rows under `nodes` and `edges` count separately.
- A list asked for only its `totalCount`, `aggregate` or `pageInfo` still counts its page of rows.
- A row returned by a mutation counts if the mutation selects it.
- Fields with `@skip` or `@include` count even if they are left out.
- Fragments for different types all count, although only one can apply to a row. A field selected both on an interface and in a fragment for one type counts twice.
- Lists use the server's page size when `first` and `last` are left out, so ask for smaller pages to bring a query under a limit.

Queries about the schema itself (`__schema` and `__type`) don't count towards these limits. They have their own, which can't be changed or turned off: twice what the standard introspection query returns for that schema. Its error gives only the limit.

### Statement limit

A request can run `server.graphql_max_sql_statements` SQL statements, which is 1,000 by default. `0` turns the limit off. If a request needs more, the next one doesn't run, and the response is HTTP 200 with no data:

```json
{
  "data": null,
  "errors": [
    {
      "message": "the request needs more SQL statements than the limit of 1000 (server.graphql_max_sql_statements)",
      "locations": [],
      "extensions": { "code": "QUERY_LIMIT_EXCEEDED" }
    }
  ]
}
```

- The code is the same as for the [operation limits](#operation-limits), but the status isn't. Those refuse a request with HTTP 422 before anything runs. This one is reached while the request runs, so earlier statements have already run.
- For a mutation, nothing is saved.
- Statements that start or end a transaction, set a role or set the time for `@asOf` don't count.

Most queries need a few statements, because a nested list, its `totalCount` and its aggregates are each read [for many parents at once](../explanation/resolver-batching.md). These need more:

| Request | Statements |
|---|---|
| A nested list with `after` or `before` | At least one for each parent row |
| Many root fields that read a table, also the same one with other aliases | At least one for each |
| A mutation | At least one for each row that it writes, and more to read rows back |

For example, creating one row with 2,000 nested rows is over the default limit. Send such changes in several mutations, or raise the limit.

### Time limit

A request can run for `server.graphql_timeout`, which is 10 seconds by default, once its body has been read. If it is still running then, the server stops waiting for it, and the response is HTTP 200 with no data:

```json
{
  "data": null,
  "errors": [
    {
      "message": "the request took longer than the limit of 10s",
      "locations": [],
      "extensions": { "code": "REQUEST_TIMEOUT" }
    }
  ]
}
```

- It covers waiting for a database connection and every statement that the request sends. There is never part of the data. A query that had already finished without errors is answered normally.
- It stops work in the database, not in the server's memory. That is bounded by the [request](#request-limits) and [operation](#operation-limits) limits.
- For a mutation, `REQUEST_TIMEOUT` means that nothing was saved. If the time runs out during the commit, the response depends on how the commit ends: the normal one if it works, `REQUEST_TIMEOUT` if it is refused, or `COMMIT_OUTCOME_UNKNOWN` if the server can't find out.
- A statement can go on in the database after the response. TiDB has a limit for each `SELECT` and each wait for a lock, 1 second longer than the request's and counted from when that statement started. So one that started just before the time ran out can go on for that long again. TiDB doesn't stop a write that is already running.
- If one read or write on a database connection stalls for 5 seconds more than the limit, the connection fails. That can also happen when connecting, when resetting a session, and when committing.
- Sending the response has its own limit, `server.response_timeout`, which starts when the response is ready. A client that reads too slowly loses the connection, or over HTTP/2 only that response.
- There is no exact limit on how long a client can wait for a response, because the server waits for a commit, rollback or session reset to end. With the default settings it is normally up to 10 seconds, and 15 more if one of those stalls. Allow for that in `server.shutdown_timeout`, and in the time limits of clients and proxies.
- A response can still be lost, for example if the network fails. No response never means that nothing was saved.

### Limits in the database

TiDB has limits of its own. When one of them stops a query, the error has one of these codes, whatever `server.graphql_timeout` is:

| Code | Message | What it means |
|---|---|---|
| `DATABASE_LIMIT_EXCEEDED` | `the database stopped this because it reached a limit` | It took too long or used too much memory. The same request will probably fail again, so ask for less |
| `DATABASE_BUSY` | `the database is too busy, so try again later` | It waited too long for a lock, or the database had no capacity to spare |

- As with any error in a field, other fields can still have data. If the field can't be null, as lists can't, its parent is null instead.
- A mutation that fails this way returns an `InternalError` with the same message. That type has no code. That includes reading back the row that it changed. If a field of that row fails instead, such as a related row or list, the response has the error above and `"data": null`. In every case nothing was saved.
- The server's log has TiDB's error number. TiDB can sometimes report a limit as its general error 1105, which isn't recognised.

See [Limit database use](../how-to/limit-database-use.md) to set these limits for the server's account.

### Errors in a query

A response lists at most 100 validation errors, then one more saying that there were too many. Each message is cut to 2,000 characters.

## /

Redirects to `/graphql`.

## /health

- Method: `GET`
  - Returns JSON and checks database connectivity.
  - Not authenticated.

Example response:

```json
{"status":"healthy","database":"ok"}
```

## /admin/reload-schema

- Method: `POST`
  - Triggers a schema rebuild and atomic swap.
  - Disabled by default (`server.admin.schema_reload_enabled: false`).
  - When enabled and OIDC is on, protected by OIDC.
  - When enabled and OIDC is off, requires `X-Admin-Token`.

## /metrics

- Method: `GET`
  - Prometheus format.
  - Only exposed when `observability.metrics_enabled` is true.
