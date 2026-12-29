# Run integration tests locally

## Disposable local TiDB

On macOS or Linux, start a local container engine and run the following from the project root.

```bash
just test-integration-local
```

The recipe detects Podman, Docker or nerdctl. To select one, run
`CONTAINER_TOOL=nerdctl just test-integration-local`. Use a local context with home-directory
sharing enabled for desktop VMs. Remote engines are unsupported. The first run may pull
`docker.io/pingcap/tidb:v8.5.5`. Each run uses a temporary password and a free port on 127.0.0.1.
Run one suite at a time because HTTP tests share fixed ports.

The suite ignores database settings from the shell and `.env.test`, uses a temporary home and
disables snapshot updates and Go test filters. Export any required Go proxy settings in your
shell because saved Go settings are disabled. If the helper reports a conflicting server config,
check `/etc/tidb-graphql` and `tests/integration` for `tidb-graphql` or `tidb-graphql.*` files.

Standalone TiDB lacks TiKV/PD, so `TestAsOf*` skips as in CI. Any other top-level skip, a test
failure or zero passes fails the run. For historical reads use the full stack below.

### With TiKV and PD

This runs every test, including `TestAsOf*`, on the storage that real deployments use.

```bash
just test-integration-local-full
```

It works in the same way, but starts TiKV and PD as well. Any skipped test fails the run, and so does
a run in which no `TestAsOf*` passes. It is optional because it needs more from the computer. On one
Mac with a 6 GB virtual machine for its containers, it used about 4 GB of that memory. The two extra
images take about 1.9 GB of disk.

If a container stops, the run ends and says which one. If that container's log shows no error, the
engine probably ran out of memory. Give its virtual machine more, or use `just test-integration-local`.

With `nerdctl`, you can ignore the warning "failed to remove hosts file" at the end.

### Interrupted runs

Ctrl-C, terminal hangup and a closed output pipe normally stop the tests and remove the containers. After a forced kill or engine failure,
use your chosen CLI to identify leftovers. Match the IDs printed by the recipe and confirm the run
has stopped before removing those specific containers. Remove the `pd` container last, because the
others use its network.

```bash
nerdctl ps -a --filter label=tidb-graphql.integration=true
nerdctl rm -fv <container-id>
```

Check `ps -eo pid,pgid,command` for leftover `go test`, `integration.test` or `tidb-graphql-test`
processes from that run. Stop only those PIDs with `kill -TERM <pid>`. Once they exit, check
`bin/tidb-graphql-test` and `$HOME/.tidb-graphql-test-*` for files belonging to that run.

## Self-managed test database

Use a dedicated test instance. The suite creates and drops databases, users and roles.
For a fresh local TiDB with a passwordless root, connect with
`mysql -h 127.0.0.1 -P 4000 -u root` and set a nonempty password before running the tests.

```sql
ALTER USER 'root'@'%' IDENTIFIED BY 'replace-with-test-password';
```

Copy `.env.test.example` to `.env.test`. Set the host, port, username, password and database.
Use `TIDB_TLS_MODE=false` for a local instance without TLS. Run `just test-integration`.

## TiDB Cloud

Copy the template if you have no local settings yet.

```bash
cp .env.test.example .env.test
```

Enter the dedicated test cluster's connection details, including the full username and TLS
settings. Leave `TIDB_USER_PREFIX` empty when the username already includes it. Run
`just test-integration`. If the connection fails, check the endpoint, credentials and network
access. Shell values can override `.env.test`.

## Role-based authorization tests

Role-based authorization integration tests create a temporary runtime user to ensure access is enforced through database roles. These tests still use the admin credentials from `.env.test` but require additional privileges:

- `CREATE USER`, `DROP USER`
- `CREATE ROLE`, `DROP ROLE`
- `GRANT OPTION`
- `CREATE/DROP DATABASE`

Other integration tests use the same admin credentials from `.env.test`. Some tests also create multiple temporary databases to exercise multi-database schema assembly and cross-database relationships.

The role-based tests also create a dedicated introspection role and set it only while building the schema, so runtime queries remain constrained to request roles. The runtime connection is opened against `information_schema` and the executor switches databases with `USE <db>` during query execution.

---
# Related Docs

## Next steps
- [Use config precedence correctly](config-precedence.md)
- [Add observability](observability.md)

## Reference
- [Flags and environment variables](../reference/cli-env.md)
- [Configuration reference](../reference/configuration.md)

## Further reading
- [Deployment overview](../explanation/deployment-overview.md)

## Back
- [How-to home](README.md)
- [Docs home](../README.md)
