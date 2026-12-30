# PLAN-017: Check that the database user has no access of its own

Status: Complete
Owner: Claude
Risk: High (access control, secure defaults)
Last updated: 2026-12-30 (UTC)

## Objective

With `server.auth.db_role_enabled`, the server only starts if its database user has no privileges of its own on the configured databases. What a request
can do then depends only on its role, as [the guide](../../docs/how-to/db-user-for-roles.md) already asks for.

## Scope

- Included: the check at startup, its error, its tests and the guides.
- Excluded:
  - What each role may do. That is the administrator's choice.
  - Databases that aren't configured. The server doesn't query them for clients.
  - Checking again after startup. The guide already says to restart after changing grants.
  - Servers without database roles. Nothing changes for them.

It builds on [PLAN-016](PLAN-016-safer-defaults.md), so that people have one upgrade with stricter startup checks.

## Design

1. **Ask TiDB.** On one connection, the check runs `SET ROLE NONE` and then `SHOW DATABASES`. TiDB lists a database only if the user has a privilege that
   applies to it. If a configured database is in the list, the server doesn't start. The names are compared ignoring case, as TiDB does.
2. **TiDB decides what applies,** including grants on tables and columns, wildcards, letter case, and accounts with the same name. The server needs no
   rules of its own for that, and doesn't read grants as text any more.
3. **Only the user's own privileges count.** With `SET ROLE NONE`, a default role doesn't matter. A request always sets the role from its token, which
   replaces the default role.
4. **The connection is closed afterwards** instead of going back to the pool, whatever happens. No request can get it with changed roles.
   If the driver panics, the server stops instead. The pool doesn't get the connection back then either. Closing it first could wait forever.
5. **The error** names the databases. The log also has the user's own grants from `SHOW GRANTS`, to help find the reason. It says what to do: revoke
   them, and grant the same to the roles that need it. If none of them explains it, look for another account with the same name. It stays an error, and
   there is no setting to skip it.
6. **Code.** `ValidateRoleBasedAuthPrivileges` in `internal/introspection/roles.go` becomes a function that returns the configured databases that the user
   can see without a role. The struct for its result and the matching of grants go away.

What TiDB v8.5.5 and v8.5.8 do, tried on 2026-12-29 and 2026-12-30. Both gave the same answers:

| The user's own grant | `shop` listed | The server |
|---|---|---|
| None, or only a default role | No | Starts |
| `SELECT ON mysql.role_edges`, as in the guide, or a grant on another database | No | Starts |
| `PROCESS`, `SUPER`, `CREATE USER`, `RELOAD`, `FILE`, `CONFIG` or `LOCK TABLES` on `*.*` | No | Starts |
| `ROLE_ADMIN` or `RESOURCE_GROUP_ADMIN` on `*.*` | No | Starts |
| Any privilege on `shop`, one of its tables or some columns, also if written as `SHOP` or with a wildcard | Yes | Refused |
| `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`, `ALTER`, `INDEX`, `EXECUTE` or `ALL PRIVILEGES` on `*.*` | Yes | Refused |
| `SHOW DATABASES` on `*.*` | Yes | Refused, although it gives no access to data. TiDB doesn't say why a database is listed |
| A grant on a table that has been dropped since | Yes | Refused, because it would apply again to a new table with that name |

TiDB's own rule is `DBIsVisible` in `pkg/privilege/privileges/cache.go`.

## What administrators need to do

With database roles on, the server's user needs roles and nothing else on the configured databases:

- Data that every role may read is granted to each role, and not to the user.
- `SHOW DATABASES` on the whole server goes to a different user, such as one for monitoring.

The upgrade guide says this too. The user in the guide and in the `oidc-roles` and `otel` examples already meets it.

## Rejected options

- **Read and match the grants as text.** This was the first draft. It needs TiDB's rules for wildcards, case and accounts, in a second place.
- **`information_schema.schemata` and `information_schema.tables`.** This was the second draft. It takes three questions instead of one, and also refuses
  harmless privileges such as `PROCESS`.
- **Accept only a fixed list: roles, `USAGE` and `mysql.role_edges`.** It refuses users that have grants on databases that this server doesn't use.
- **Warn and start anyway.** Easier to upgrade, but roles have to be what decides access.
- **A setting that allows some grants.** Roles can express the same, and TiDB then has the only list of who can do what.

## Steps

1. Write the integration test for the table above first.
2. Replace the check, with unit tests.
3. Update `db-user-for-roles.md`, `auth.md` and `upgrade.md`, and `troubleshooting-first-run.md` if it needs it.

## Validation

- Integration test on a real TiDB: users for each row of the table, with two accounts of the same name, several configured databases, a name with letters
  outside ASCII, and a configured name in another case.
- Integration test: a user with a broad default role passes, and a request with a narrower role can only do what that role allows.
- Unit tests: each statement failing, a context that ends after `SET ROLE NONE`, and that the connection is closed in every case. They replace the unit tests
  for matching grants.
- `just fmt tidy vet lint`, `just test-race`, `just test-integration-local` and `just test-integration-local-full` pass, with only the 10 `TestAsOf*` tests
  skipped on a single node.
- By hand, the `oidc-roles` example starts and answers as before. After a direct grant to its user and a restart, it refuses to start and logs the grant.
- By hand, the new integration tests pass on TiDB v8.5.8 too.
- Codex reviews the code.

## Release

PR title: `fix!: refuse a database user with privileges of its own when roles are on`. It goes in 0.14, after PLAN-016. The branch stays local until its
code review is done and 0.14 is ready.

Ben approved releasing it with the rest of 0.14, with no extra label.

## Reviews

- 2026-12-29, Codex, plan review, plan hash `a22bebb79006`: changes required, and all accepted. Matching grants as text needs TiDB's exact rules, so the check
  asks TiDB instead. The connection is always closed. The objective covers every privilege.
- 2026-12-30, Codex, review of the second draft, plan hash `a37afab1a8a2`: changes required, and all accepted. It proposed `SHOW DATABASES`, which was then
  tried on both versions and replaces the three questions. Server-wide privileges are now explained by name.
- 2026-12-30, Codex, review of the third draft, plan hash `571dfe744b44`: no gap found in the check. Changes required for the wording of one section, which
  now says only what is needed. The design didn't change.
- 2026-12-30, Ben approved plan hash `8a5c5b2c03b4` in the Claude Code session, including how it is released. Column privileges for roles
  get a plan of their own after 0.14. Until then, the guide says what works.

- 2026-12-30, Codex, code review, base `40764c3`, diff `b759cf12b613`: changes required (one P1, three P2, one P3), and all fixed. Names are compared as TiDB
  does, a panic in the driver can't make startup wait forever, a second configured database is tested, and the guides say that the check starts in 0.14.
- 2026-12-30, Codex, review of the fixes, diff `05fd7f6c3c18`: ready. One P3, a test that didn't close its pool, is fixed. That line isn't reviewed.
- 2026-12-30, Ben accepted the change in the Claude Code session.

## Outcome

Built as planned. Final diff without `.ai/`: `bbbe32420599`, on base `40764c3`.

- The function is `introspection.OwnPrivileges`. After a panic in the driver the connection isn't closed first (design point 4).
- `just fmt tidy vet lint` and `just test-race` pass.
- TiDB v8.5.5 and v8.5.8 give the same results: the full stack passes all 143 tests, and a single node passes 133 and skips only the 10 `TestAsOf*` tests.
- The `oidc-roles` example, on both versions: it starts and answers as before. After a direct grant on a table, or on one column, it refuses to start and
  logs the grant. After a revoke it starts again. This was tried before the fixes from the code review, which don't change this path otherwise.
- The guide has a paragraph on column grants to roles, from what the server did on v8.5.8.
- `troubleshooting-first-run.md` didn't need a change.
