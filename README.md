# TiDB GraphQL

TiDB GraphQL is a SQL-first GraphQL server for teams who want a fast API over TiDB by introspecting a live schema into GraphQL.

This project is experimental.

## Quick start

Run:

```bash
git clone https://github.com/benmeadowcroft/tidb-graphql.git && cd tidb-graphql
docker compose up -d
```

This starts TiDB, tutorial sample data, `tidb-graphql`, and GraphiQL.

> [!NOTE]
> if you are using `podman compose`, due to an issue handling the `include:` it is recommended to explicitly provide the path to the scenarios compose file using the `-f` parameter, e.g.:
> `docker compose up -f examples/compose/quickstart/docker-compose.yml -d`

## Run local code image (development)

If you are testing local code changes, build and run a local image explicitly:

```bash
docker build -t tidb-graphql:dev -f Containerfile .
TIGQL_IMAGE=tidb-graphql:dev docker compose up -d
```

## Verify it works

Open [http://localhost:8080/graphql](http://localhost:8080/graphql) and run:

```graphql
query getUsers {
  users(first: 3) {
    nodes {
      id
      fullName
      email
    }
  }
}
```

You should see user records from the tutorial dataset, for example:

```json
{
  "data": {
    "users": {
      "nodes": [
        {
          "id": "...",
          "fullName": "...",
          "email": "..."
        }
      ]
    }
  }
}
```

Headless check (optional):

```bash
curl -s -X POST http://localhost:8080/graphql \
  -H "content-type: application/json" \
  -d '{"query":"query getUsers { users(first: 3) { nodes { id fullName email } } }"}'
```

## Prerequisites

- Docker Compose v2 or Podman Compose
- Port `8080` (for TiDB-GraphQL) & `4000` (for TiDB) available
- Internet access for first-run image pulls (GHCR/Docker Hub)

## Choose a scenario

Use one of these compose scenarios:

| Scenario | Use when | Guide |
|---|---|---|
| `quickstart` | You want a complete local demo (TiDB + sample data + GraphQL). | [quickstart README](examples/compose/quickstart/README.md) |
| `k8s-quickstart` | You want the same local demo running on Kubernetes, and using the TiDB Operator and local port-forwarding. | [quickstart Kubernetes README](examples/k8s/quickstart/README.md) |
| `quickstart-db-zero` | You want the same quickstart flow but with a remote TiDB Zero database. | [quickstart-db-zero README](examples/compose/quickstart-db-zero/README.md) |
| `remote-db` | You already have a running TiDB and only need GraphQL. | [remote-db README](examples/compose/remote-db/README.md) |
| `oidc-roles` | You want local OIDC/JWKS + role-based database auth testing. | [oidc-roles README](examples/compose/oidc-roles/README.md) |
| `otel` | You want to test OpenTelemetry integration. | [otel README](examples/compose/otel/README.md) |

See [Compose scenarios](examples/compose/README.md) for details.

## Stop / reset

Stop default quickstart:

```bash
docker compose down
```

Reset default quickstart (remove volumes):

```bash
docker compose down -v
```

Scenario-specific example:

```bash
docker compose -f examples/compose/quickstart-db-zero/docker-compose.yml down
docker compose -f examples/compose/quickstart-db-zero/docker-compose.yml down -v
```

Podman users can replace `docker compose` with `podman compose`.

## Common first-run issues

- See [First-run troubleshooting](docs/how-to/troubleshooting-first-run.md) for quick diagnosis commands and fixes.

For deeper setup details, use:
- [Compose scenarios](examples/compose/README.md)
- [Configuration precedence](docs/how-to/config-precedence.md)
- [Your first schema tutorial](docs/tutorials/first-schema.md)

## Next steps

- [Tutorials](docs/tutorials/README.md)
- [How-To guides](docs/how-to/README.md)
- [Technical reference](docs/reference/README.md)
- [Architecture and explanation docs](docs/explanation/README.md)
- [![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/benmeadowcroft/tidb-graphql)

## Contributing and local development

Development tasks use [just](https://just.systems) — run `just` to list all recipes.

Notes:
- `just build` outputs `bin/tidb-graphql`.
- `just test-unit` runs fast unit tests in `./internal/...`.
- `just test-integration-local` starts a disposable TiDB, runs the suite and removes the container.
- `just test-integration-local-full` does the same with TiKV and PD, so that it can test `@asOf`. It needs about 4 GB of memory.
  Start a local container engine first (macOS or Linux).
- `just test-integration` uses a self-managed test database or TiDB Cloud. See
  [integration test setup](docs/how-to/integration-tests.md) for credentials.

## License

Apache-2.0. See [LICENSE](LICENSE).
