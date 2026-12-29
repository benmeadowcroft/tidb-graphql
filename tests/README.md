# Test Suite

This directory contains integration tests for the TiDB GraphQL project.

## Directory Structure

```
tests/
├── fixtures/           # SQL schemas and seed data used by integration tests
├── integration/        # Integration test files
└── README.md           # This file
```

## Quick Start

### Run Unit Tests (Fast)

```bash
just test-unit
```

Unit tests are located in `internal/*/` directories alongside the source code.

### Run Integration Tests

On macOS or Linux, start your local container engine and run:

```bash
just test-integration-local       # TiDB alone, as in CI
just test-integration-local-full  # with TiKV and PD, so @asOf is tested too
```

Each run uses a fresh TiDB and removes it afterwards. No `.env.test` is needed. With TiDB alone, only
`TestAsOf*` should skip. The full stack skips nothing, but needs about 4 GB of memory. Run one suite at
a time because the HTTP tests use fixed ports.

For a self-managed test cluster or TiDB Cloud, follow the
[integration setup guide](../docs/how-to/integration-tests.md) to configure `.env.test` and run
`just test-integration`.

### In CI

The `integration` job in [`container-and-platforms.yml`](../.github/workflows/container-and-platforms.yml)
runs the suite on every PR, push to `main` and release tag, against a `pingcap/tidb`
service container. The container image is only published if it passes. The `@asOf` tests skip
there (see below).

### Run All Tests

This uses the externally configured `just test-integration` recipe.

```bash
just test
```

## Integration Test Helper

The `internal/testutil/tidbcloud` package provides utilities for integration testing:

- **`NewTestDB(t)`** - Creates an isolated test database
- **`LoadSchema(t, path)`** - Loads SQL schema from file
- **`LoadFixtures(t, path)`** - Loads seed data from file
- **Automatic cleanup** - Test databases are dropped after each test

Some integration tests create multiple temporary databases in the same test run to exercise multi-database configuration, namespace wrappers, cross-database relationships, and schema refresh behavior.

## GraphQL Schema Snapshots

[`schema_snapshot_test.go`](./integration/schema_snapshot_test.go) builds the GraphQL schema for two small
databases and compares all of it with the files in `tests/integration/testdata/`:

- `schema_single_database.graphql`: one database, from `tests/fixtures/schema_snapshot_schema.sql`
- `schema_namespaced.graphql`: two databases with namespaces and a foreign key between them

If one fails, the generated API has changed. The failure lists the lines that differ.

- **You didn't mean to change the API:** fix the code, not the snapshot.
- **You did:** run `just update-schema-snapshot`, read the diff, and commit it with your change. A public
  API change is High risk (see [`.ai/README.md`](../.ai/README.md)). If it could break existing clients, the
  PR title needs a `!`.

Everything is sorted by name, so the order in the file isn't the order clients see. The snapshots are made
with TiDB v8.5.5, the version CI uses. Other versions may describe the same tables differently.

The snapshots cover the shape of the API only. How values are encoded, what queries return and what each
role can see need their own tests.

## Snapshot Read Integration Tests

The `@asOf` integration tests in [`tests/integration/asof_test.go`](./integration/asof_test.go) require a TiDB environment backed by TiKV/PD so historical snapshot reads are available.

Lightweight or single-process TiDB environments can lack the `tikv_gc_safe_point` metadata required for `@@tidb_snapshot`. In those environments, the `@asOf` tests intentionally skip with a clear message instead of failing the full integration suite.

TiDB Cloud Starter and TiDB Cloud Zero support snapshot reads but deny `SELECT` on `mysql.tidb`. The probe treats that denial as "unknown" and goes on to try `@@tidb_snapshot` directly, so the `@asOf` tests can run there.

For full `@asOf` coverage, use `just test-integration-local-full`, TiDB Cloud or a complete TiDB topology such as the Kubernetes example or another deployment that includes TiDB, PD, and TiKV.

To run only the snapshot integration coverage:

```bash
go test -tags=integration ./tests/integration -run AsOf
```

## Role-Based Authorization Integration Tests

Role-based authorization tests create and grant database roles, then validates GraphQL access through OIDC + DB role middleware. These tests create a temporary runtime user and require database credentials with:

- `CREATE USER`
- `DROP USER`
- `CREATE ROLE`
- `GRANT`
- `SET ROLE`
- `DROP ROLE`
- `GRANT OPTION`
- `CREATE/DROP DATABASE`

Fixtures:

- `tests/fixtures/role_test_schema.sql`
- `tests/fixtures/role_test_seed.sql`

## Test Fixtures

### scripture_schema.sql

Hierarchical schema for testing foreign key relationships:

```
volumes (1)
  └─ books (n)
      └─ chapters (n)
          └─ verses (n)
```

Use this for testing:
- Multi-level foreign keys
- Relationship traversal
- Complex queries

### simple_schema.sql

Basic blog-like schema:

```
users (1) ─┬─> posts (n)
           │       └─> comments (n)
           └─────────> comments (n)
```

Use this for testing:
- Basic foreign keys
- Multiple FKs to same table
- Simple CRUD operations

## Writing New Integration Tests

```go
package integration

import (
    "testing"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/require"
    "tidb-graphql/internal/testutil/tidbcloud"
)

func TestMyFeature(t *testing.T) {
    if testing.Short() {
        t.Skip("Skipping integration test in short mode")
    }

    // Create isolated test database
    testDB := tidbcloud.NewTestDB(t)

    // Load schema
    testDB.LoadSchema(t, "../fixtures/simple_schema.sql")

    // Optionally load seed data
    testDB.LoadFixtures(t, "../fixtures/simple_seed.sql")

    // Run your tests
    // testDB.DB is a *sql.DB connection

    // Cleanup happens automatically
}
```

## OIDC/JWKS Auth Testing

For auth tests, generate a local keypair, run a JWKS server, and mint a token:

```bash
go run ./scripts/jwt-generate-keys
go run ./scripts/jwks-server --addr :9000 --issuer https://localhost:9000
go run ./scripts/jwt-mint --issuer https://localhost:9000 --audience tidb-graphql --kid local-key
```

Configure the server with:

```yaml
server:
  oidc_enabled: true
  oidc_issuer_url: "https://localhost:9000"
  oidc_audience: "tidb-graphql"
  oidc_skip_tls_verify: true
```
