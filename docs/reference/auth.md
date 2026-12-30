# Auth reference

This server supports OIDC/JWKS authentication, optional database role activation, and token-protected admin endpoints.

## Client authentication

This is about clients of the GraphQL server. The server itself always logs in to TiDB with its [own account](../how-to/database-auth.md).

Clients have to authenticate with OIDC, unless you say that they don't:

| `server.auth.oidc_enabled` | `server.auth.allow_anonymous` | Result |
|---|---|---|
| `true` | either | Clients need a token. `allow_anonymous` has no effect, and gets a warning |
| `false` | `true` | Clients don't need a token. There is a warning each time the server starts |
| `false` | `false` (the default) | The server doesn't start |

With `allow_anonymous`, anyone who can reach the server can do whatever its database user can. Use it for local work, or if something else, such as a
gateway, controls who can reach the server. Either way, give the server a database user with only the privileges that it needs.

`/health` and `/metrics` never need a token.

## OIDC/JWKS

Key settings:

- `server.auth.oidc_enabled` (bool)
- `server.auth.oidc_issuer_url` (HTTPS only)
- `server.auth.oidc_audience` (expected audience)
- `server.auth.oidc_ca_file` (optional CA bundle for private/self-managed OIDC TLS)
- `server.auth.oidc_clock_skew` (JWT clock skew allowance)

When enabled:
- `/graphql` requires a Bearer token.

There is no `oidc_allow_insecure_http` option; issuer URLs must be HTTPS.
`server.auth.oidc_issuer_url` and `server.auth.oidc_audience` are required when OIDC is enabled.

For `/admin/reload-schema`, OIDC is used only when `server.admin.schema_reload_enabled` is true.

## Database role authorization

When enabled, the server maps a JWT claim to a TiDB role and runs `SET ROLE` per request.
This requires OIDC to be enabled so the claim is validated.

Key settings:

- `server.auth.db_role_enabled` (bool)
- `server.auth.db_role_claim_name` (string; default `db_role`)
- `server.auth.db_role_introspection_role` (string; role used during schema introspection)
- `server.auth.role_schema_include` (list; default `["*"]`)
- `server.auth.role_schema_exclude` (list; default empty)
- `server.auth.role_schema_max_roles` (int; default `64`)

Role discovery attempts `mysql.role_edges` and falls back to `information_schema.applicable_roles` if needed.
When DB role auth is enabled, role-specific GraphQL schemas are built for selected roles
based on include/exclude filters. Unknown role schemas are rejected (fail-closed).

From version 0.14, the server doesn't start if its database user has privileges of its own on the configured databases. See [Create a database user for roles](../how-to/db-user-for-roles.md).

Claim rules:
- The claim value must be a string.
- Missing or invalid roles are rejected (fail-closed).

## Admin endpoint auth

Key settings:

- `server.admin.schema_reload_enabled` (bool; default `false`)
- `server.admin.auth_token` (string; shared secret for `X-Admin-Token` when OIDC is disabled)
- `server.admin.auth_token_file` (string; file path containing admin token)

Behavior:
- When disabled, `/admin/reload-schema` is not exposed.
- When enabled and OIDC is enabled, `/admin/reload-schema` requires a Bearer token.
- When enabled and OIDC is disabled, `/admin/reload-schema` requires `X-Admin-Token`.
