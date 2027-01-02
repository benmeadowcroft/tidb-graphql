# Upgrade to a new version

Goal: know what to change before you upgrade. The [changelog](../../CHANGELOG.md) lists every change.

## To 0.15

Primary keys, unique indexes and foreign keys with a `FLOAT` or `DOUBLE` column are no longer used. Tables with such a primary key lose their `id`, list and mutations, and relationships through such a foreign key are left out.

| Your tables | What to do |
|---|---|
| A primary key with a `FLOAT` or `DOUBLE` column | Give the table another primary key, such as an integer, and keep the number as an ordinary column |
| A foreign key with such a column | Refer to the new key instead |
| A unique index with such a column | Look the row up by another unique column, or with a filter on a list |

The same is true for a `SET` column with an empty label, such as `SET('', 'a')`, and for foreign keys that refer to one. Use another key, or a column without the empty label.

The server logs a warning for each key that it no longer uses. See [keys with a `FLOAT` or `DOUBLE`](../reference/graphql-schema.md#keys-with-a-float-or-double).

Relationships now always use the table and columns that their foreign key names. Most schemas stay the same. Compare the schema before and after the upgrade if you have foreign keys to another database, or a database name with another case in the configuration than in TiDB. Fields can be left out, or get the type of the table that the foreign key names. Columns in create inputs can become required or optional. See [relationships](../reference/graphql-schema.md#relationships).

A request can now run at most 1,000 SQL statements. Most queries need far fewer, but a mutation with about 1,000 nested rows, or a query with hundreds of aliases, can need more. It then gets an error with the code `QUERY_LIMIT_EXCEEDED`, and a mutation saves nothing. Send such requests in parts, or raise `server.graphql_max_sql_statements`. `0` turns the limit off. See [statement limit](../reference/endpoints.md#statement-limit).

Clients can notice other changes:

- Aggregates of a nested list without rows are now the same as for any other list without rows: `countDistinct` is 0 for each column, `min` and `max` are objects with null for each column, and `sum` and `avg` are null. The first three could be null before.
- Lists in descending order of a column that can be null now have the rows with null too, at the end.
- Restart paging from the first page if you order by a column that can be null, or by a `FLOAT`. An old cursor can be refused, or continue from the wrong row.
- Keys with a `SET` column now work, and so does paging by one. Old IDs and cursors with a `SET` value are refused. Fetch the rows again, and restart paging from the first page.
- If the row that a to-one relationship refers to isn't found, the field is now always null. In a list, that could be an error before.
- An `ENUM` or `SET` label with a backslash now has the right name and value. Names in the GraphQL enum can change: `q\b` was `QB` and is now `Q_B`. Another label of the same column can get a different name too. Compare the schema before and after the upgrade if you have such labels.
- If every clause in `orderBy` is `DESC` and some primary key columns aren't named, those are now `DESC` too. Rows with equal values come in the reverse order, and TiDB can read such a page from an index. Old cursors of these lists are refused, so restart paging from the first page. Servers of the old and the new version refuse each other's cursors, so stop the old ones first, or keep each client on one version.

To keep the old order of such a list, keep the clauses that you have and add the missing key columns as `ASC`, in the order of the table's columns: `orderBy: [{ createdAt: DESC }, { databaseId: ASC }]`. Add `orderByPolicy: ALLOW_NON_PREFIX` if no index starts with these columns. Old cursors then work too, also with both versions running, unless you order by a column that can be null or by a `FLOAT`. For those, still restart paging from the first page, and keep each client on one version. The page is as slow as before.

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
