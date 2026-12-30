# Upgrade to a new version

Goal: know what to change before you upgrade. The [changelog](../../CHANGELOG.md) lists every change.

## To 0.14

The server no longer starts with some settings that weren't secure. It logs what to change and stops.

| Your settings | What to do |
|---|---|
| `oidc_enabled` is `false` or not set | Turn on [OIDC](oidc-jwks-auth.md), or set `server.auth.allow_anonymous: true`. See [client authentication](../reference/auth.md#client-authentication) |
| No TLS mode, and a TiDB with its own CA | Set `database.tls.ca_file` |
| No TLS mode, and a TiDB without TLS | Set `database.tls.mode: off` |
| No TLS mode in your own settings, but the container's `skip-verify` was enough | The default is now `verify-full`. Set `database.tls.ca_file`, or set `skip-verify` yourself |
| `database.tls.mode` and the DSN or `my.cnf` disagree | Remove one, or make them agree |
| `tls=true` in the DSN, and `database.tls.ca_file`, `cert_file` or `key_file` | They were ignored, and are now used. Check that they are right, or remove them |
| `verify-ca`, and `database.tls.server_name` | The name was ignored, and is now the one that the certificate must have. Check it, or remove it |
| `database.tls.ca_file_env` names a variable that isn't set, and `ca_file` isn't set | Set the variable, or remove `ca_file_env` to use the system's CAs |
| `allowFallbackToPlaintext=true` in the DSN, without `tls=preferred` | Remove it, or use `tls=preferred` |
| `db_role_enabled` is `true`, and the database user has grants of its own on a configured database, or `SHOW DATABASES` | Grant them to the [roles](db-user-for-roles.md) that need them, and revoke them from the user. A grant on one table counts too |

See [TLS/SSL configuration](../reference/configuration.md#tlsssl-configuration) for the modes.

With OIDC on, a TLS mode that is set in one place, and a database user that only has roles if you use them, nothing else changes here.

Two other changes can affect clients:

- A GraphQL request can run for 10 seconds by default. See [time limit](../reference/endpoints.md#time-limit).
- A mutation is undone if a field that it returns has an error. See [responses to mutations](../reference/endpoints.md#responses-to-mutations).

---
# Related Docs

## Reference
- [Configuration reference](../reference/configuration.md)
- [Auth reference](../reference/auth.md)

## Back
- [How-to home](README.md)
- [Docs home](../README.md)
