# Limit database use with a resource group

The server stops requests that take too long (see [time limit](../reference/endpoints.md#time-limit)). A TiDB [resource group](https://docs.pingcap.com/tidb/stable/tidb-resource-control/) adds a limit that the database enforces for the server's account, whatever the server's own settings are. It can also share the database's capacity between applications.

TiDB Cloud Starter and Essential don't have resource groups. There, use only the server's own limit.

## 1) Create a group

Run these as an administrator. `EXEC_ELAPSED` is how long a statement can run before TiDB acts, and `RU_PER_SEC` is the group's share of the database. Choose a number for your cluster, or use `UNLIMITED` to limit only the time:

```sql
CREATE RESOURCE GROUP graphql RU_PER_SEC = UNLIMITED
  QUERY_LIMIT = (EXEC_ELAPSED = '30s', ACTION = KILL);
```

Allow enough time for schema refreshes. They use the same account, so the group applies to them too, although the server's own time limit doesn't. If a refresh is stopped, the server keeps the schema it has. If that happens at startup, the server doesn't start.

## 2) Give it to the server's user

```sql
ALTER USER 'tidb_graphql'@'%' RESOURCE GROUP graphql;
```

A resource group belongs to a user, not a role, so it applies to every request, whichever role it uses.

## 3) Restart the server

A connection keeps the group that it started with. Restart the server to use the new one straight away. Otherwise it is used as connections are replaced, which depends on `database.pool.max_lifetime`. If that is `0`, they may never be.

To check, connect as the server's user and run:

```sql
SELECT CURRENT_RESOURCE_GROUP();
```

## What clients see

A query that the group stops has the code `DATABASE_LIMIT_EXCEEDED`, and one that is refused because the group has used its share has `DATABASE_BUSY`. See [limits in the database](../reference/endpoints.md#limits-in-the-database). The server logs a warning with TiDB's error number.

## Things to know

- **Writes.** The time limit stops reads, and writes that wait for a lock. In our tests on TiDB v8.5.5, it didn't stop an `UPDATE` that was already running.
- **Similar queries.** `QUERY_LIMIT` can also have a `WATCH`, which acts on later queries that match one that was stopped, for as long as you choose. `EXACT` matches the same text, `SIMILAR` the same query with other values, and `PLAN` the same plan. With `KILL`, the last two can refuse queries from other clients that only look alike, so try `ACTION = DRYRUN` first. See [runaway queries](https://docs.pingcap.com/tidb/stable/tidb-resource-control-runaway-queries/) for how to list and remove watches.

---
# Related Docs

## Next steps
- [Operations with guardrails](../tutorials/ops-guardrails.md)
- [DB user for roles](db-user-for-roles.md)

## Reference
- [Configuration reference](../reference/configuration.md)
- [HTTP endpoints](../reference/endpoints.md)

## Further reading
- [Database-first auth](../explanation/database-first-auth.md)

## Back
- [How-to home](README.md)
- [Docs home](../README.md)
