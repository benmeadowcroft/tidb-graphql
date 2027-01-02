# Operations with guardrails

Goal: turn on a few operational safeguards without turning your config into a novel.

## 1) Add health checks

Health endpoint is enabled by default:

```
GET /health
```

Use this for load balancers and orchestration readiness probes.

## 2) Limit what a query can ask for

These are on by default. Lower them to suit your data, or raise them if a query you need is rejected:

```yaml
server:
  graphql_max_depth: 5
  graphql_max_rows: 100000
  graphql_max_complexity: 250000
```

They count everything in an operation before any of it runs. See [operation limits](../reference/endpoints.md#operation-limits) for what counts.

A request can also run only so many SQL statements. It is stopped if it needs more, and a mutation then saves nothing:

```yaml
server:
  graphql_max_sql_statements: 1000
```

Raise this if you need mutations with many nested rows. See [statement limit](../reference/endpoints.md#statement-limit).

## 3) Limit how long a request can run

This is on by default too:

```yaml
server:
  graphql_timeout: 10s
```

A client whose request takes longer gets an error, and the query is stopped. See [time limit](../reference/endpoints.md#time-limit). TiDB can also limit the server's account. See [Limit database use](../how-to/limit-database-use.md).

## 4) Rate limit the API

```yaml
server:
  rate_limit_enabled: true
  rate_limit_rps: 10
  rate_limit_burst: 20
```

This applies globally to all endpoints.

## 5) Enable CORS (only if needed)

```yaml
server:
  cors_enabled: true
  cors_allowed_origins:
    - "http://localhost:3000"
  cors_allowed_methods: ["GET", "POST", "OPTIONS"]
  cors_allowed_headers: ["Content-Type", "Authorization"]
  cors_allow_credentials: true
```

If you can solve CORS at the edge, that is usually cleaner.

## 6) Graceful shutdown

The server already handles SIGTERM/SIGINT. The point here is not to configure it, but to remember it exists when you wire it into orchestration.

---
# Related Docs

## Next steps
- [Observability](../how-to/observability.md)
- [Use config precedence correctly](../how-to/config-precedence.md)

## Reference
- [Configuration reference](../reference/configuration.md)
- [Flags and environment variables](../reference/cli-env.md)

## Further reading
- [Performance constraints](../explanation/performance-constraints.md)
- [Observability architecture](../explanation/observability-architecture.md)

## Back
- [Tutorials home](README.md)
- [Docs home](../README.md)
