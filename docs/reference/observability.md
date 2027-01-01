# Observability reference

TiDB GraphQL supports metrics, tracing, logging, and SQL commenter through OpenTelemetry.

## Metrics endpoint

- `/metrics` is exposed when `observability.metrics_enabled` is true.
- Format: Prometheus.

## Custom GraphQL metrics

- `graphql.request.duration` (histogram, ms)
  - labels: `operation_type`, `has_errors`
- `graphql.requests.total` (counter)
  - labels: `operation_type`, `has_errors`
- `graphql.errors.total` (counter)
  - labels: `operation_type`
- `graphql.requests.active` (updown counter)

## Schema refresh metrics

- `schema.refresh.total` (counter)
  - labels: `trigger`, `success`
- `schema.refresh.errors.total` (counter)
  - labels: `trigger`
- `schema.refresh.duration` (histogram, ms)
  - labels: `trigger`, `success`
- `schema.refresh.last_success_unix` (gauge, unix seconds)

## Security metrics

- `security.auth.attempts.total` (counter)
  - labels: `endpoint`
- `security.auth.failures.total` (counter)
  - labels: `endpoint`, `reason`
- `security.auth.successes.total` (counter)
  - labels: `endpoint`, `issuer`
- `security.admin.access.total` (counter)
  - labels: `operation`, `authenticated`, `success`
- `security.unauthorized.attempts.total` (counter)
  - labels: `endpoint`, `reason`
- `security.token.validation_errors.total` (counter)
  - labels: `error_type`

## Tracing

Tracing is enabled with `observability.tracing_enabled`. When enabled, HTTP, GraphQL, and SQL spans are emitted via OTLP.
Sampling is controlled with `observability.trace_sample_ratio`:
- `1.0`: sample all traces
- `0.0`: sample no traces
- `(0.0, 1.0)`: parent-aware ratio sampling

Span naming conventions:
- HTTP root spans use `METHOD route` (for example `POST /graphql`, `GET /health`).
- Startup root span: `startup.init` with child spans such as `startup.db_connect`.
- Schema refresh root spans: `schema.refresh.startup`, `schema.refresh.poll`, `schema.refresh.manual`.

Common GraphQL span attributes:
- `graphql.operation.requested_name`: operation name requested by the client payload (if present).
- `graphql.operation.name`: resolved operation name selected from the parsed document.
- `graphql.operation.type`: `query`, `mutation`, or `subscription` when operation selection succeeds.
- `graphql.operation.hash`: SHA-256 hash of the selected operation and the fragments it uses. Formatting and comments that leave the parsed operation unchanged don't change it, and neither do unused fragments or other operations in the document. An operation that uses an undefined fragment has no hash. Values can change between server versions, so update any saved search that filters on a specific hash after upgrading.
- `graphql.document.size_bytes`: size of the GraphQL document text in bytes.
- `graphql.query.field_count`: fields in the operation and the fragments it uses. Each fragment counts once, however often it is used.
- `graphql.query.depth`: the most fields inside each other, counting a fragment everywhere it is used. Every field counts, so it can be higher than the depth that [`graphql_max_depth`](endpoints.md#operation-limits) limits.
- `graphql.query.variable_count`: variables that the operation declares.
- `auth.role`: active request role when role schemas are enabled.
- `schema.fingerprint`: active schema snapshot fingerprint.

`schema.fingerprint` and `graphql.operation.hash` are orthogonal: one identifies the serving schema version, the other identifies request operation text.

### Failed requests

The `graphql.execute` span has the status `Error` when the response has errors, or when the server couldn't answer. That is the same rule as `has_errors` in the metrics. It then also has:

- `error.type`: why it failed, from the table below.
- `graphql.request.refused`: `true` if the request was refused with a 4xx status, so none of it ran. Use it to leave clients' mistakes out of an alert.

| `error.type` | Meaning |
|---|---|
| A code from the response, such as `BAD_REQUEST`, `QUERY_TOO_LARGE`, `QUERY_LIMIT_EXCEEDED` or `REQUEST_TIMEOUT` | See [request limits](endpoints.md#request-limits), [operation limits](endpoints.md#operation-limits), [statement limit](endpoints.md#statement-limit) and [time limit](endpoints.md#time-limit). If several errors have a code, it is the first |
| `SYNTAX_ERROR` | The query can't be parsed |
| `VALIDATION_FAILED` | The query doesn't fit the schema that the role can see |
| `OPERATION_INVALID` | The operation can't be started, for example because its name is unknown or a variable has the wrong value |
| `COMMIT_FAILED` | The database refused to save a mutation, so nothing was saved |
| `REQUEST_CANCELLED` | The client went away before the answer |
| `INTERNAL_ERROR` | The server failed, usually with HTTP 500 |
| `_OTHER` | A field failed, and its error has no code |

The span never has the error's message, because it can repeat values that the client sent. The client gets the message, and an `X-Request-ID` header that is also `http.request_id` on the HTTP span.

A mutation that returns only a typed error, such as `ConflictError`, isn't marked. The span of its resolver has the result.

## SQL commenter

`observability.sqlcommenter_enabled` injects trace context into SQL comments so you can correlate database queries with traces. It requires tracing to be enabled.

## Logging

- Console logs are always emitted.
- OTLP log export is enabled with `observability.logging.exports_enabled`.
