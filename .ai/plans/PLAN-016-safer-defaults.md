# PLAN-016: Safer defaults for client authentication and database TLS

Status: Complete
Owner: Claude
Risk: High (access control, secure defaults)
Last updated: 2026-12-29 (UTC)

## Objective

A server that nobody has configured for security doesn't quietly run without it. Serving clients that haven't authenticated, or connecting to
TiDB without checking its certificate, is still possible, but someone has to choose it.

There are two connections, and this plan changes one thing about each:

| Connection | Who proves what | Today | This plan |
|---|---|---|---|
| Client to this server | The client proves who it is, with an OIDC token | Off by default | Must be on, or turned off on purpose |
| This server to TiDB | The server logs in with a database user and password | Always | No change |
| This server to TiDB | TiDB proves that it is the right server, with its TLS certificate | Not checked by default | Checked by default |

"Client authentication" below always means the first row.

## Scope

- Included: what happens when client authentication is off, the default TLS mode for the database, how the TLS settings combine, and every example and
  guide that relies on the old defaults.
- Excluded: new ways for clients to authenticate, optional authentication (some requests with a token and some without), HTTPS for clients
  (`server.tls_mode`), the default database user and table filters, `/metrics`, and the check of the account's privileges at startup.

The two parts don't depend on each other. They share a plan because both change defaults, in the same files, for the same people, who then have
one upgrade to do. They are separate commits, so either can be dropped.

It builds on [PLAN-015](PLAN-015-request-time-limit.md), which changed how connections are made.

## Design

### Client authentication

1. **Setting.** `server.auth.allow_anonymous`, default `false`. With OIDC off and this not set, the server doesn't start. Ben chose this on 2026-12-29.
2. **Error.** It names both ways forward: turn on `server.auth.oidc_enabled`, or set `allow_anonymous: true` if something else controls access, or for
   local use. It says that anonymous clients can do whatever the server's database user can.
3. **When it is set,** there is a warning at each start, which says the same. It never makes authentication optional: with OIDC on, a token is still needed, and
   a warning says that `allow_anonymous` has no effect.
4. `/health` and `/metrics` stay as they are. The admin endpoint still needs OIDC or its own token.

### Database TLS

5. **Default.** An unset mode means `verify-full`. The container's `skip-verify` is removed from `config/defaults.yaml`, so it has the same default as the
   binary.
6. **No CA file needed.** Without `ca_file`, `verify-ca` and `verify-full` use the system's certificates. The container image has them. That is enough for
   TiDB Cloud Starter. TiDB Cloud Dedicated and most self-managed clusters still need `ca_file`.
7. **`verify-ca` stays as strict as it is.** It already checks the host name, although a comment in the code says that it doesn't. It keeps doing so, and the
   docs will say that it does the same as `verify-full`. `server_name` works with both.
8. **One mode.** The mode can come from `database.tls.mode`, `tls=` in the DSN, or `ssl-mode` in `my.cnf`. `database.tls.mode` keeps its usual order: flag,
   then environment, then file. The result is then compared with the DSN or `my.cnf`. If they disagree, the server doesn't start, and the error names both.
   If only one is set, it is used. Only then does the default apply.

   | DSN | `my.cnf` `ssl-mode` | Mode |
   |---|---|---|
   | `tls=false` | `DISABLED` | `off` |
   | `tls=skip-verify` | `REQUIRED`, `PREFERRED` | `skip-verify` |
   | | `VERIFY_CA` | `verify-ca`, which agrees with `verify-full` |
   | `tls=true` | `VERIFY_IDENTITY` | `verify-full` |
   | `tls=preferred` | | Only in a DSN, and it disagrees with every mode. As now: no check, and no TLS if TiDB has none. It gets a warning |
   | `allowFallbackToPlaintext=true` | | An error, unless the DSN also has `tls=preferred` |
   | No `tls=` | No `ssl-mode` | Not set |

   If a DSN has `tls=` more than once, the last one counts, as in the driver, and it is checked like any other. `my.cnf` is read once, when the configuration
   is loaded, and its mode is kept apart from `database.tls.mode` until they have been compared.
9. **How it is applied.** One function makes the driver's configuration, for both connection pools, with one database or several, and with roles or without.
   It starts from the parsed DSN or from the separate fields, not by adding text to a DSN, so no other setting can change the mode, and any password works.
   `ca_file` and the client certificate also work with `tls=true` in a DSN. With roles, no database is selected when connecting, also when the DSN names
   one. Times are always read as with `parseTime=true`, which the server needs.
10. **Warnings.** `off` gets one, as `skip-verify` already does, wherever TiDB is.
11. **Errors.** If TiDB has no TLS, or its certificate can't be verified, startup fails at once with a hint, instead of retrying for
    `connection_timeout`. The hint for no TLS gives `database.tls.mode: off`. The one for a certificate suggests `ca_file` first, not `skip-verify`.

### What people have to change

| Today | After the upgrade |
|---|---|
| OIDC on | Nothing for client authentication |
| OIDC off | Doesn't start until `allow_anonymous: true` is set or OIDC is on |
| TiDB Cloud Starter, TLS not set | Works, and is now verified |
| TiDB with its own CA, TLS not set | Set `ca_file` |
| TiDB without TLS, such as a local playground | Set `mode: off` |
| A mode that is set in one place | Nothing, except for the next row |
| `allowFallbackToPlaintext=true` in a DSN without `tls=preferred` | Remove it, or use `tls=preferred` |
| Settings that were ignored: `ca_file` or a client certificate with `tls=true` in a DSN, `server_name` with `verify-ca` | They are used now, so they must be right |
| `ca_file_env` names a variable that isn't set, without `ca_file` | Still an error, so that the system's CAs don't replace the intended one |
| Modes that disagree, such as `tls=skip-verify` in the DSN and `verify-full` in the file | Remove one, or make them agree |

The quickstarts set `allow_anonymous: true` and, where TiDB has no usable certificate, `mode: off`, each with a comment that says it is for local use.
The `oidc-roles` and `otel` examples already use OIDC and `verify-full`. Two need more:

- `remote-db` suggests `tls=preferred`. It takes its mode from an environment variable instead, and the suggested DSN has no `tls=`.
- `quickstart-db-zero` gives the server a `my.cnf` with `REQUIRED`, which isn't verified. The server gets the DSN file that `scripts/tidb-zero-prepare` already
  writes, with `tls=true`. The `mysql` client that loads the data keeps its `my.cnf`, because it can't verify without a CA file.

## Rejected options

For client authentication:

- **Only warn.** Nobody's upgrade breaks. But a warning in a log is easy to miss, and a server that works gives no reason to look for one. The default would
  still be open.
- **Warn now, refuse in the next release.** Kinder to existing users, but it needs two releases with changes to read about, and only helps those who read
  the warning. 0.14 already has breaking changes.
- **No new setting: `oidc_enabled` must be set, to `true` or `false`.** The strongest alternative, because it is simpler. But the example configuration
  already has `oidc_enabled: false`, so everyone who copied it would pass without choosing, and `false` doesn't say what it allows.
- **Allow anonymous requests only from this computer.** The server listens on every interface and has no setting for that. In a container, every request comes
  from outside, so the quickstarts would need the setting anyway.

For TLS:

- **`skip-verify` as the default for both.** It encrypts without checking which server it is talking to. It also fails with a TiDB that has no
  TLS, so it breaks many of the same set-ups for less.
- **Use TLS if TiDB has it.** Nothing breaks, but a connection may have no TLS, and nobody is told.
- **No TLS needed for `localhost`.** Easier for local use, but it is another rule to explain, and one clear line in the error solves it.
- **`database.tls.mode` wins when two disagree, with a warning.** Easier to override in one deployment. But a conflict about security would be easy to miss.
- **The strictest mode wins when two disagree.** The server would ignore a setting without saying so, which is what this plan is meant to stop.

## Steps

1. Tests for points 8 and 9 that fail on today's code.
2. TLS: the mode, the driver's configuration, startup errors and warnings.
3. Client authentication: the setting, the error and the warnings.
4. Examples, `config/defaults.yaml`, `tidb-graphql.yaml.example`, tests and scripts that start a server.
5. Docs: configuration, auth, endpoints, CLI and environment, the first-run, build and database guides, and a short upgrade section.

## Validation

- Client authentication: every combination of `oidc_enabled` and `allow_anonymous`, from the file, the environment and flags. With OIDC on, a request
  without a token is refused whatever `allow_anonymous` is.
- TLS modes: every pair of sources, agreeing and disagreeing. An environment variable over the file, and a flag over both, each compared with a DSN and with
  `my.cnf`. `tls=` twice, and `allowFallbackToPlaintext` with each `tls=`. `my.cnf` from standard input.
- Each mode against a real TLS server with a good certificate, an unknown CA, the wrong name and no
  TLS. System certificates are used without `ca_file`.
- The mode is the same whatever characters are in the user, password and database name, with fields and with a DSN, for both
  pools, and with roles and several databases, separately and together.
- Startup errors come at once and give the right hint. A TiDB that isn't up yet is still waited for.
- Existing configurations in the table above, before and after.
- The container image, with no configuration, refuses to start with the client authentication error. It has system certificates.
- The integration tests' own set-up opts in to anonymous clients, and `TIDB_TLS_MODE=true` means `verify-full` there, not `skip-verify`.
- By hand: the `quickstart`, `multi-db`, `remote-db` and `oidc-roles` compose examples start and answer a query. `just compose-validate`. The Kubernetes
  example and `quickstart-db-zero`, if a cluster and an instance are available, or say that they weren't run.
- `just fmt tidy vet lint test-race`, both integration recipes, and an independent code review.

## Release

PR title: `feat!: require client authentication and verified database TLS by default`. It goes in 0.14 with PLAN-013 and PLAN-015, after both. The
release notes start with what people have to change.

Ben approved the `feat!` title, no extra label, and releasing it with the rest of 0.14, when he merges the release PR. The branch stays local until its
code review is done and 0.14 is ready.

## Reviews

- 2026-12-29, Ben chose that the server refuses to start with OIDC off unless `allow_anonymous` is set, in the Claude Code session.
- 2026-12-29, Codex, plan review, `197f0d7ab102`: changes required, but it would choose the same design. All fixed: the DSN's fallback setting, how
  sources are compared, what `verify-ca` checks, one configuration for both pools with roles and several databases, no exception for local addresses,
  `quickstart-db-zero`, the integration tests' set-up, the wording and the release.
- 2026-12-29, Codex, second plan review, `8d80fc94b641`: changes required, for two things. Fixed: the upgrade table leaves out a DSN with a fallback.
  For Ben: how it is released, now stated under Release.
- 2026-12-29, Ben approved the plan, `2fee147ad192`, with what is under Release, in the Claude Code session.
- 2026-12-29, Codex, code review, diff `c5b54a700bde` on `0e91314`: changes required. All fixed: an unset `ca_file_env` is an error again, the
  `remote-db` example's database, hints that fit where the mode was set and what is wrong, settings that used to be ignored in the upgrade guide, and
  stronger tests.
- 2026-12-29, Codex, review of those fixes, diff `b311f4293e03`: changes required, for one P2, a hint that named only one of two places. Fixed.
- 2026-12-29, Codex, review of that fix, diff `82c39ac5b8e2`: ready, with no findings.
- 2026-12-29, Ben accepted the change in the Claude Code session.

## Outcome

The whole design is implemented. Checks on the final code, 2026-12-29:

- The TLS tests were written first and failed on the old code. They use a stand-in for TiDB with real TLS.
- `just fmt tidy vet lint` and `just test-race` passed.
- `just test-integration-local-full`: 141 passed and none skipped. `just test-integration-local`: 131 passed, and only the 10 `TestAsOf*` tests were skipped.
- The image refuses to start with no configuration, and has the system's CAs.
- By hand, with the built image: `quickstart` and `multi-db` start and answer. `remote-db` answers with `off`, and with the default it refuses at once a
  certificate that can't be verified. `just compose-validate` passed.
- By hand, `oidc-roles`: needs a token, connects with `verify-full` and a client certificate, and answers as `app_admin`. This needed a newer Go image for
  the example's token server, and `app_viewer` has no tables, because its grants run before the tables exist. Both are older than this change, and are left
  for a separate one.
- Not run: the Kubernetes example, `quickstart-db-zero` and `otel`, which need a cluster, a TiDB Zero instance and a Honeycomb account. A test loads each
  one's configuration. The system's CAs weren't tried against a real TiDB Cloud.
