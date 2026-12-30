# First-run troubleshooting

Quick checks for common startup issues.

## 1) Service not reachable on `http://localhost:8080/graphql`

Check container status:

```bash
docker compose ps
```

If port `8080` is already in use, stop the conflicting process or change published ports in compose.

If the container has stopped, its log says why. Three common reasons:

- `has invalid keys`: the image is older than your copy of the examples. Get the current one with `docker compose pull`, or [build it](#2-local-code-changes-are-not-reflected).
- `client authentication is off`: turn on OIDC, or set `server.auth.allow_anonymous: true` for local use. See
  [client authentication](../reference/auth.md#client-authentication).
- `TLS requested but server does not support TLS`: set `database.tls.mode: off` for a local TiDB without TLS. For a certificate that can't be verified, set
  `database.tls.ca_file`. See [TLS/SSL configuration](../reference/configuration.md#tlsssl-configuration).

## 2) Local code changes are not reflected

You are likely running the remote image tag.

Build and run with a local image:

```bash
docker build -t tidb-graphql:dev -f Containerfile .
TIGQL_IMAGE=tidb-graphql:dev docker compose up
```

## 3) Podman / nerdctl vs Docker Compose behavior differences

The `just` container recipes auto-detect the first reachable engine out of `podman`, `docker`, and `nerdctl`; set `CONTAINER_TOOL` to pick one explicitly. Validate compose files with the detected engine:

```bash
just compose-validate
```

If behavior differs, prefer scenario-specific compose files under `examples/compose/*`.

`nerdctl compose` ignores `depends_on` health conditions, so `tidb-graphql` may start before TiDB is ready; it retries the database connection, and the schema self-heals on the next refresh.

## 4) `quickstart-db-zero` starts with partial schema

Initial introspection can run while seed import is still completing.
This self-heals on periodic schema refresh.

Inspect recent logs:

```bash
docker compose -f examples/compose/quickstart-db-zero/docker-compose.yml logs --tail=200
```

## 5) Verify API is healthy before querying

```bash
curl -sf http://localhost:8080/health
```

If this fails, check compose status/logs first.
