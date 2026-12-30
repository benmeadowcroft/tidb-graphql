# Build from source

Build and run tidb-graphql as a standalone binary, without Docker.

## Prerequisites

- Go 1.26 or later
- [`just`](https://just.systems) (e.g. `brew install just`)
- A running TiDB instance (local or [TiDB Cloud](https://docs.pingcap.com/tidbcloud/dev-guide-build-cluster-in-cloud/?plan=starter))
- `mysql` client (optional, for loading sample data)

## 1) Build the binary

```bash
just build
```

This creates the server binary at `./bin/tidb-graphql`.

## 2) Load sample data (optional)

Load the tutorial dataset into your TiDB instance. Replace the host and user with your TiDB connection details:

```bash
mysql --comments -u 'prefix.root' -h gateway01.us-east-1.prod.aws.tidbcloud.com -P 4000 -p < docs/tutorials/sample-data.sql
```

This creates a `tidb_graphql_tutorial` database with sample tables and data.

## 3) Create a config file

Create `tidb-graphql.yaml` in the project root. Set the database connection values for your TiDB instance:

```yaml
database:
  host: gateway01.us-west-2.prod.aws.tidbcloud.com
  port: 4000
  user: prefix.root
  database: tidb_graphql_tutorial
  # tls:
  #   mode: off # only for a local TiDB without TLS

server:
  port: 8080
  graphiql_enabled: true
  auth:
    allow_anonymous: true # for local use only: anyone who can reach the server can use it
```

The server checks the certificate of the database. That works with TiDB Cloud Starter as it is. TiDB Cloud Dedicated also needs `database.tls.ca_file`.

If you are using TiDB Cloud, find the connection details in the **Connect** section of your cluster dashboard.

See the [Configuration reference](../reference/configuration.md) for all available settings.

## 4) Start the server

Use `--database.password_prompt` for secure password entry:

```bash
./bin/tidb-graphql --database.password_prompt
```

Alternatively, set the password via environment variable:

```bash
TIGQL_DATABASE_PASSWORD=your-password ./bin/tidb-graphql
```

## 5) Open GraphiQL

Visit [http://localhost:8080/graphql](http://localhost:8080/graphql) in your browser. You should see the GraphiQL interactive explorer with your database schema available for querying.

## Building a container image

To build the container image locally without Docker Compose:

```bash
just container-build
```

This creates a `tidb-graphql:local` image. The build auto-detects the first reachable engine out of `podman`, `docker`, and `nerdctl` (e.g. Rancher Desktop with containerd). To specify one explicitly:

```bash
CONTAINER_TOOL=docker just container-build
```

---
# Related Docs

## Next steps
- [Your first schema in five minutes](../tutorials/first-schema.md) (Docker Compose quickstart)
- [Compose scenarios](../../examples/compose/README.md)
- [Query basics](../tutorials/query-basics.md)

## Reference
- [Configuration reference](../reference/configuration.md)
- [Flags and environment variables](../reference/cli-env.md)

## Back
- [How-To guides](README.md)
- [Docs home](../README.md)
