# Configuration reference

Configuration can be set via YAML, environment variables, or flags. This reference lists YAML keys, types, and defaults.

A Configuration file can be set via the `--config` parameter. For example:

```bash
./bin/tidb-graphql --config=./tidb-graphql.local.yaml
```

If no configuration file is passed in as a parameter the file search path (first match wins) is:
- `/etc/tidb-graphql/tidb-graphql.yaml`
- `$HOME/.tidb-graphql/tidb-graphql.yaml`
- `./tidb-graphql.yaml`

## Environment variables

All configuration keys can be set via environment variables using this format:
- Prefix: `TIGQL_`
- Replace `.` with `_`
- Use UPPERCASE

Examples:
- `database.host` → `TIGQL_DATABASE_HOST`
- `database.pool.max_open` → `TIGQL_DATABASE_POOL_MAX_OPEN`
- `server.graphql_max_depth` → `TIGQL_SERVER_GRAPHQL_MAX_DEPTH`
- `server.auth.oidc_enabled` → `TIGQL_SERVER_AUTH_OIDC_ENABLED`
- `server.admin.schema_reload_enabled` → `TIGQL_SERVER_ADMIN_SCHEMA_RELOAD_ENABLED`
- `observability.otlp.endpoint` → `TIGQL_OBSERVABILITY_OTLP_ENDPOINT`
- `observability.trace_sample_ratio` → `TIGQL_OBSERVABILITY_TRACE_SAMPLE_RATIO`

See `docs/how-to/config-precedence.md` for precedence rules.

## database

You can configure the database connection using either:
1. **DSN (Data Source Name)**: A single connection string
2. **Discrete fields**: Individual settings for host, port, user, etc.

### Connection string (DSN)

- `database.dsn` (string, default: empty) — Complete MySQL DSN in go-sql-driver format: `user:password@tcp(host:port)/database?params`
- `database.dsn_file` (string, default: empty) — Path to file containing DSN (use `@-` for stdin)
- `database.mycnf_file` (string, default: empty) — Path to MySQL defaults file (`.my.cnf` style)

When `dsn` is set, it overrides the discrete connection fields below for connection details.
`database.mycnf_file` is an alternative to DSN and is mutually exclusive with `dsn`/`dsn_file`.

### Multiple databases

`database.databases` (list of objects, default: empty) — Multi-database mode. When set, the server introspects every listed SQL schema and merges them into a single GraphQL API. Each entry is a `DatabaseEntryConfig` object:

- `databases[].name` (string, **required**) — The SQL `TABLE_SCHEMA` name. The connecting SQL user must have `SELECT` on this database.
- `databases[].namespace` (string, default: same as `name`) — The GraphQL namespace alias. Every table in this database gets type names prefixed with the PascalCase namespace (e.g. namespace `shop` → type `Shop_Order`), and a `shop` field appears on the root `Query` and `Mutation` types.
- `databases[].schema_filters` (object, default: inherit top-level `schema_filters`) — Per-database schema filter overrides. Same structure as the top-level [`schema_filters`](#schema_filters) section.
- `databases[].naming` (object, default: inherit top-level `naming`) — Per-database naming overrides. Same structure as the top-level [`naming`](#naming) section.

When `databases` is set:
- `database.database` (or the database in the DSN) must still be provided; it is used as the primary connection database and the first target for startup health checks.
- The database connection (host, port, user, DSN) is shared across all listed databases.
- All table references in generated SQL use fully-qualified names (`schema`.`table`), so no `USE` statement is issued per query.
- Schema refresh fingerprinting covers all configured databases.
- Foreign keys to another configured database get relationship fields, but no nested creates or many-to-many relationships. See [cross-database relationships](graphql-schema.md#cross-database-relationships).

Validation rules for `databases`:
- Every entry must have a non-empty `name`.
- Names must not contain dots (`.`).
- Names must be unique across entries (case-insensitive).
- Effective namespace values must be unique across entries (case-insensitive).

Example:

```yaml
database:
  host: tidb.example.com
  port: 4000
  user: graphql_app
  password_file: /run/secrets/db_password
  database: shop  # primary connection database; also introspected as the first entry

  databases:
    - name: shop
      namespace: shop
      schema_filters:
        deny_tables: ["*_staging"]
        deny_mutation_tables: ["audit_*"]
      naming:
        type_overrides:
          order_items: OrderLine

    - name: auth
      namespace: auth
      schema_filters:
        allow_tables: ["users", "sessions", "roles"]
```

This produces a GraphQL schema where each namespace is a field on the root:

```graphql
type Query {
  shop: Shop_Query!
  auth: Auth_Query!
  node(id: ID!): Node
}

type Shop_Query {
  orders(first: Int, ...): Shop_OrderConnection!
  order(id: ID!): Shop_Order
}

type Auth_Query {
  users(first: Int, ...): Auth_UserConnection!
}
```

### Effective database resolution

`tidb-graphql` computes one canonical target database used for:
- the primary connection `USE <database>` at startup
- role-aware database access verification

Resolution rules:
1. If `database.database` is set, it is the canonical target.
2. Otherwise, if DSN contains `/database`, that DSN database is canonical.
3. Otherwise, if `mycnf_file` contains `database=...` (usually in `[client]`), that database is canonical.
4. If both are set and differ, startup fails with a validation error.
5. If neither provides a database name, startup fails with a validation error.

When `database.databases` is set, `database.database` (or the DSN database) still identifies the primary connection database. In multi-db mode, `USE` is not issued before each query; instead all SQL references are fully qualified.

This prevents connecting to one database via DSN while introspecting a different one.

In `mycnf_file` mode, supported keys are:
- `[client]` `host`, `port`, `user`, `password`, `database`, `ssl-mode`
- `[mysql]` `database` (fallback if `[client]` does not provide one)

### Discrete connection fields

- `database.host` (string, default: `localhost`)
- `database.port` (int, default: `4000`)
- `database.user` (string, default: `tidb_graphql`)
- `database.password` (string, default: empty)
- `database.password_file` (string, default: empty; use `@-` to read from stdin)
- `database.password_prompt` (bool, default: `false`)
- `database.database` (string, default: `test`)

### TLS/SSL configuration

By default, the connection to the database uses TLS, and the server checks that the database's certificate is from a CA that it trusts and is for the
right host name. You can also give the server its own certificate (mTLS).

- `database.tls.mode` (string, default: `verify-full`, unless the DSN or `my.cnf` sets it) — TLS verification mode:
  - `verify-full` — TLS with full verification including hostname
  - `verify-ca` — The same as `verify-full`
  - `skip-verify` — TLS without server certificate verification (insecure, with a warning at startup)
  - `off` — No TLS (plaintext connection, with a warning at startup). A local TiDB often needs this
- `database.tls.ca_file` (string, default: empty) — Path to CA certificate for server verification. Without it, the system's CAs are used. That works for TiDB Cloud Starter. TiDB Cloud Dedicated, and a TiDB with its own CA, need the file
- `database.tls.ca_file_env` (string, default: empty) — Environment variable containing CA file path. If it isn't set, `ca_file` is used, and without that the server doesn't start
- `database.tls.cert_file` (string, default: empty) — Path to client certificate for mTLS
- `database.tls.cert_file_env` (string, default: empty) — Environment variable containing client cert path
- `database.tls.key_file` (string, default: empty) — Path to client private key for mTLS
- `database.tls.key_file_env` (string, default: empty) — Environment variable containing client key path
- `database.tls.server_name` (string, default: empty) — Override TLS server name for verification

`ca_file`, the client certificate and `server_name` only have an effect when the certificate is verified.

The DSN or `my.cnf` can also set the mode. If `database.tls.mode` is set too, they have to agree, or the server doesn't start. An environment variable or
a flag for `database.tls.mode` replaces the one in the configuration file, but not the one in the DSN or `my.cnf`.

| DSN | `my.cnf` | Same as `database.tls.mode` |
|---|---|---|
| `tls=true` | `ssl-mode=VERIFY_IDENTITY` or `VERIFY_CA` | `verify-full` |
| `tls=skip-verify` | `ssl-mode=REQUIRED` or `PREFERRED` | `skip-verify` |
| `tls=false` | `ssl-mode=DISABLED` | `off` |
| `tls=preferred` | | None. It doesn't verify the certificate, and has no TLS if the database doesn't offer it. There is a warning at startup |

`allowFallbackToPlaintext=true` in a DSN is only accepted with `tls=preferred`.

If the database has no TLS, or its certificate can't be verified, startup fails at once instead of waiting for `database.connection_timeout`.

### Connection pool

- `database.pool.max_open` (int, default: `25`) — Maximum open database connections for requests. Schema refreshes use up to 2 more
- `database.pool.max_idle` (int, default: `5`) — Maximum idle connections in pool
- `database.pool.max_lifetime` (duration, default: `5m`) — Connection max lifetime

### Connection behavior

- `database.connection_timeout` (duration, default: `60s`) — Maximum time to wait for database on startup. Set to `0` to fail immediately.
- `database.connection_retry_interval` (duration, default: `2s`) — Initial interval between connection retry attempts. Uses exponential backoff capped at 30s.

### Examples

**Simple DSN:**
```yaml
database:
  dsn: "user:password@tcp(tidb.example.com:4000)/mydb?parseTime=true"
```

**DSN-only canonical database (recommended):**
```yaml
database:
  dsn_file: /run/secrets/database_dsn
  # database.database omitted; canonical database is read from DSN path.
```

**DSN + matching database.database (allowed):**
```yaml
database:
  dsn: "user:password@tcp(tidb.example.com:4000)/mydb?parseTime=true"
  database: mydb
```

**DSN + conflicting database.database (invalid):**
```yaml
database:
  dsn: "user:password@tcp(tidb.example.com:4000)/mydb?parseTime=true"
  database: otherdb # startup validation error: mismatch with DSN database
```

**MySQL defaults file mode (`my.cnf`):**
```yaml
database:
  mycnf_file: /run/secrets/mysql-client.my.cnf
```

Example `my.cnf`:
```ini
[client]
host = gateway.tidbcloud.com
port = 4000
user = graphql_app
password = super-secret
database = tidb_graphql_tutorial
ssl-mode = VERIFY_IDENTITY
```

**DSN with mTLS (TiDB Cloud):**
```yaml
database:
  dsn: "user:password@tcp(gateway.tidbcloud.com:4000)/mydb"
  tls:
    mode: verify-full
    ca_file: /etc/ssl/tidb/ca-cert.pem
    cert_file: /etc/ssl/tidb/client-cert.pem
    key_file: /etc/ssl/tidb/client-key.pem
```

**Discrete fields with TLS:**
```yaml
database:
  host: gateway.tidbcloud.com
  port: 4000
  user: graphql_app
  password_file: /run/secrets/db_password
  database: production
  tls:
    mode: verify-full
    ca_file: /etc/ssl/tidb/ca-cert.pem
    cert_file: /etc/ssl/tidb/client-cert.pem
    key_file: /etc/ssl/tidb/client-key.pem
```

**Container-friendly with env var indirection:**
```yaml
database:
  dsn_file: /run/secrets/database_dsn
  tls:
    mode: verify-full
    ca_file_env: TIDB_CA_CERT_PATH
    cert_file_env: TIDB_CLIENT_CERT_PATH
    key_file_env: TIDB_CLIENT_KEY_PATH
```

**Scenario example (TiDB Zero local prep):**
```yaml
database:
  dsn_file: /run/secrets/tidb-zero.dsn
```

## server

- `server.port` (int, default: `8080`)
- `server.graphql_timeout` (duration, default: `10s`, maximum: `1h`; `0` = unlimited) - longest time to wait for a GraphQL request to run, after its body has been read. See [time limit](endpoints.md#time-limit)
- `server.graphql_max_body_bytes` (int, default: `4194304`) - largest `/graphql` request body, including variables
- `server.graphql_max_query_bytes` (int, default and maximum: `262144`) - longest query text. Variables don't count, so send large values in them
- `server.graphql_max_selections` (int, default: `5000`) - most fields, inline fragments and fragment spreads in a request. A fragment counts again everywhere it is used, and every operation in the request counts
- `server.graphql_max_depth` (int, default: `5`; `0` = unlimited) - most levels of nested rows in an operation, plus one for their columns
- `server.graphql_max_rows` (int, default: `100000`; `0` = unlimited) - most rows an operation could return
- `server.graphql_max_complexity` (int, default: `250000`; `0` = unlimited) - most fields an operation could return, over all its rows
- `server.graphql_max_sql_statements` (int, default: `1000`; `0` = unlimited) - most SQL statements a request can run. See [statement limit](endpoints.md#statement-limit)
- `server.graphql_default_limit` (int, default: `100`) - default forward page size (`first` when omitted) for root and relationship connection collection fields
- `server.search.vector_require_index` (bool, default: `true`) - require a vector-search-capable index before exposing vector search root fields
- `server.search.vector_max_top_k` (int, default: `100`) - maximum allowed `first` value for vector search connection fields
- `server.schema_refresh_min_interval` (duration, default: `30s`)
- `server.schema_refresh_max_interval` (duration, default: `5m`)
- `server.read_timeout` (duration, default: `15s`)
- `server.response_timeout` (duration, default: `15s`; `0` = unlimited) - longest time to send a response. See below
- `server.idle_timeout` (duration, default: `60s`)
- `server.shutdown_timeout` (duration, default: `30s`)
- `server.health_check_timeout` (duration, default: `2s`)
- `server.graphiql_enabled` (bool, default: `false`)

`graphql_max_body_bytes`, `graphql_max_query_bytes` and `graphql_max_selections` are checked before a query is validated, must be greater than zero and can't be turned off. See [request limits](endpoints.md#request-limits). The next three limit what an operation asks for. See [operation limits](endpoints.md#operation-limits).

`graphql_timeout` also sets limits on the database connections that serve requests:

| Limit | Value | For |
|---|---|---|
| `max_execution_time` | 1 second longer, rounded up to a millisecond | A `SELECT` |
| `innodb_lock_wait_timeout` | 1 second longer, rounded up to a second, and at most 3,600 seconds | Waiting for a row lock |
| `readTimeout` and `writeTimeout` | 5 seconds longer | One read or write on a connection that has stopped answering |

- The strictest limit wins. A lower one in TiDB or in your DSN is kept, and a higher one is not. To allow more, raise `graphql_timeout`.
- The server sets the first two itself on each new connection, after everything in the DSN, so nothing in a DSN can raise them. That costs one round trip for each connection, not for each request. If they can't be set, the connection isn't used, and the server doesn't start.
- In a DSN, `max_execution_time` is in milliseconds and `innodb_lock_wait_timeout` is in seconds.
- With `0`, the server adds none of these.
- A proxy between the server and TiDB must keep session settings, as it must for roles and `@asOf`.

`response_timeout` is for clients that read too slowly. It closes the connection without an error, or over HTTP/2 only that request's stream:

- For a GraphQL request, it starts when the response is ready, so it doesn't count the time that the request ran. It doesn't have to be longer than `graphql_timeout`.
- For other endpoints, the GraphiQL page, and GraphQL requests when `graphql_timeout` is `0`, it starts when the request's headers have been read, so it includes the work. It doesn't stop the work.
- Over HTTP/2, a GraphQL request also fails if signing in and reading its body take longer than this in total.
- Its old name is `write_timeout`, which still works, with a warning at startup. The server doesn't start if both names are in the same place, such as the configuration file. If you raised it to allow slow queries, set `graphql_timeout` instead.

See [time limit](endpoints.md#time-limit) for what clients get, and [Limit database use](../how-to/limit-database-use.md) for limits that TiDB enforces itself.

Authentication (under `server.auth`):
- `server.auth.allow_anonymous` (bool, default: `false`) - start without OIDC, so that clients don't have to authenticate. Without this or OIDC, the server doesn't start. See [client authentication](auth.md#client-authentication)
- `server.auth.oidc_enabled` (bool, default: `false`)
- `server.auth.oidc_issuer_url` (string, default: empty; must be HTTPS)
- `server.auth.oidc_audience` (string, default: empty)
- `server.auth.oidc_ca_file` (string, default: empty; optional CA bundle for OIDC provider TLS)
- `server.auth.oidc_clock_skew` (duration, default: `2m`)
- `server.auth.db_role_enabled` (bool, default: `false`)
- `server.auth.db_role_claim_name` (string, default: `db_role`)
- `server.auth.db_role_introspection_role` (string, default: empty; role used only during schema refresh)
- `server.auth.role_schema_include` (list of string, default: `["*"]`; role glob patterns to include for role-specific schemas)
- `server.auth.role_schema_exclude` (list of string, default: empty; role glob patterns to exclude from role-specific schemas)
- `server.auth.role_schema_max_roles` (int, default: `64`; maximum number of role-specific schemas to build)

When `server.auth.db_role_enabled` is true, the server builds role-specific GraphQL schemas
from discovered database roles. Discovery is filtered by `role_schema_include`/`role_schema_exclude`
(case-insensitive glob matching), and startup/refresh fails if selected roles exceed `role_schema_max_roles`.
An explicitly empty include list is treated as `["*"]`.

Admin endpoints (under `server.admin`):
- `server.admin.schema_reload_enabled` (bool, default: `false`) - expose `/admin/reload-schema`
- `server.admin.auth_token` (string, default: empty) - shared secret checked against `X-Admin-Token` when schema reload is enabled and OIDC is disabled
- `server.admin.auth_token_file` (string, default: empty) - path to file containing admin auth token

Admin auth behavior:
- If `schema_reload_enabled` is `false`, `/admin/reload-schema` is not registered (`404`).
- If `schema_reload_enabled` is `true` and `server.auth.oidc_enabled` is `true`, OIDC protects the endpoint.
- If `schema_reload_enabled` is `true` and OIDC is disabled, `X-Admin-Token` is required.

Rate limiting:
- `server.rate_limit_enabled` (bool, default: `false`)
- `server.rate_limit_rps` (float, default: `0`)
- `server.rate_limit_burst` (int, default: `0`)

CORS:
- `server.cors_enabled` (bool, default: `false`)
- `server.cors_allowed_origins` (list of string, default: empty)
- `server.cors_allowed_methods` (list of string, default: `GET, POST, OPTIONS`)
- `server.cors_allowed_headers` (list of string, default: `Content-Type, Authorization`)
- `server.cors_expose_headers` (list of string, default: empty)
- `server.cors_allow_credentials` (bool, default: `false`)
- `server.cors_max_age` (int seconds, default: `86400`)

TLS/HTTPS:
- `server.tls_mode` (string, default: `off`; values: `off`, `auto`, `file`)
  - `off` — HTTP only (no TLS)
  - `auto` — Auto-generate self-signed certificates (similar to TiDB's `auto-tls`)
  - `file` — Use provided certificate and key files
- `server.tls_cert_file` (string, default: empty) — Required when `tls_mode: file`
- `server.tls_key_file` (string, default: empty) — Required when `tls_mode: file`
- `server.tls_auto_cert_dir` (string, default: `.tls`) — Directory for auto-generated certs when `tls_mode: auto`

## observability

- `observability.service_name` (string, default: `tidb-graphql`)
- `observability.service_version` (string, default: empty; falls back to build version)
- `observability.environment` (string, default: `development`)
- `observability.metrics_enabled` (bool, default: `true`)
- `observability.tracing_enabled` (bool, default: `false`)
- `observability.trace_sample_ratio` (float, default: `1.0`; valid range: `0.0` to `1.0`)
- `observability.sqlcommenter_enabled` (bool, default: `true`; requires tracing)

Logging:
- `observability.logging.level` (string, default: `info`; values: `debug`, `info`, `warn`, `error`)
- `observability.logging.format` (string, default: `json`; values: `json`, `text`)
- `observability.logging.exports_enabled` (bool, default: `false`)

OTLP (applies to all signals unless overridden):
- `observability.otlp.protocol` (string, default: `grpc`)
- `observability.otlp.endpoint` (string, default: `localhost:4317`)
- `observability.otlp.insecure` (bool, default: `false`)
- `observability.otlp.tls_cert_file` (string, default: empty)
- `observability.otlp.tls_client_cert_file` (string, default: empty)
- `observability.otlp.tls_client_key_file` (string, default: empty)
- `observability.otlp.headers` (map, default: `{}`)
- `observability.otlp.timeout` (duration, default: `10s`)
- `observability.otlp.compression` (string, default: `gzip`)
- `observability.otlp.retry_enabled` (bool, default: `true`)
- `observability.otlp.retry_max_attempts` (int, default: `3`)

## schema_filters

- `schema_filters.allow_tables` (list of string, default: `["*"]`)
- `schema_filters.deny_tables` (list of string, default: empty)
- `schema_filters.deny_mutation_tables` (list of string, default: empty)
- `schema_filters.scan_views_enabled` (bool, default: `false`)
- `schema_filters.allow_columns` (map of table => list of glob patterns, default: `{"*": ["*"]}`)
- `schema_filters.deny_columns` (map of table => list of glob patterns, default: empty)
- `schema_filters.deny_mutation_columns` (map of table => list of glob patterns, default: empty)

See `docs/reference/schema-filters.md` for behavior details.

## type_mappings

- `type_mappings.uuid_columns` (map of table => list of column glob patterns, default: empty)
- `type_mappings.tinyint1_boolean_columns` (map of table => list of column glob patterns, default: empty)
- `type_mappings.tinyint1_int_columns` (map of table => list of column glob patterns, default: empty)

`uuid_columns` uses case-insensitive SQL-name pattern matching (table + column), with wildcard merge semantics:
- patterns from `"*"` apply to all tables
- table-specific patterns are merged with wildcard patterns

Example:

```yaml
type_mappings:
  uuid_columns:
    "*": ["*_uuid"]
    "orders": ["id", "customer_uuid"]
  tinyint1_boolean_columns:
    "*": ["is_*", "has_*"]
  tinyint1_int_columns:
    "event_flags": ["is_deleted"] # explicit escape hatch when tinyint(1) is not semantic boolean
```

Mapped columns are exposed as `UUID` in GraphQL (for supported SQL storage types) and use canonical lowercase hyphenated output.
Supported mapped SQL storage types are:
- `BINARY(16)` / `VARBINARY(16)` (canonical RFC byte order, equivalent to `UUID_TO_BIN(x,0)`)
- `CHAR(36)` / `VARCHAR(36)` (canonical text UUID)

`tinyint1_*_columns` is also case-insensitive SQL-name pattern matching (table + column), with wildcard merge semantics. Precedence rules:
- `tinyint1_int_columns` wins over `tinyint1_boolean_columns` when both match.
- both mappings only apply to SQL `TINYINT(1)` columns; other targets are rejected during schema build.
- changing a column from `Boolean` to `Int` makes existing node IDs and cursors invalid where they hold `true` or `false` for it. Changing it from `Int` to `Boolean` doesn't.

## naming

Controls how SQL table names are converted to GraphQL type names (singularization/pluralization).

- `naming.plural_overrides` (map of string => string, default: `{}`)
  Maps singular form to custom plural. Example: `{"person": "people", "status": "statuses"}`
- `naming.singular_overrides` (map of string => string, default: `{}`)
  Maps plural form to custom singular. Example: `{"people": "person", "data": "datum"}`
- `naming.type_overrides` (map of string => string, default: `{}`)
  Maps SQL table name to an explicit GraphQL type name. Table-name matching is case-insensitive.
  Example: `{"users": "Account", "audit_log": "AuditEvent"}`.

`naming.type_overrides` validation rules:
- override values must be non-empty PascalCase GraphQL type names
- override values cannot use reserved mutation type names: `MutationError`, `InputValidationError`, `ConflictError`, `ConstraintError`, `PermissionError`, `NotFoundError`, `InternalError`
