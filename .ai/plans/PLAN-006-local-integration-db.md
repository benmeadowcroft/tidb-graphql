# PLAN-006: Disposable TiDB for local integration tests

Status: Complete
Owner: Claude (trimmed from Codex's revision of Claude's first draft)
Risk: Normal (local tooling, no changes to product defaults or CI)
Last updated: 2026-12-28 (UTC)

## Objective

With the project prerequisites and a local container engine running, `just test-integration-local`
runs the suite against a fresh TiDB and removes it afterwards. No database setup or credentials required.

## Scope

- Included: one recipe, a small Go helper under `scripts/`, a placeholder-only `.env.test.example` with its
  `.gitignore` exception, and corrections to `README.md`, `tests/README.md` and
  `docs/how-to/integration-tests.md` (local route first, then a self-managed database, then TiDB Cloud).
- Excluded: CI, server code, the integration tests, `just test-integration`, starting the engine, remote
  engines, a test filter and a snapshot-update mode. `TestAsOf*` still needs a full cluster with TiKV/PD.

## Design

The recipe builds the helper into `bin/` and runs it directly with the detected `CONTAINER_TOOL`. It doesn't
use `go run`, which dies on SIGTERM without passing it on. The helper then works in this order.

1. **Prepare a password.** The tests skip without one. Generate random hex per run, and write the SQL that
   sets it to a temporary directory under the user's home, which desktop VMs share. It expires with the
   container, so it isn't a secret. It is random so that logging in proves this is the right database.
2. **Start a container.** Pull `docker.io/pingcap/tidb:v8.5.5` (as in CI) if missing. Create an unnamed, labelled
   container with that file mounted read-only and passed to TiDB's `--initialize-sql-file`, publishing only
   `127.0.0.1::4000`, so the engine picks a free port. Keep its full ID, then start it.
3. **Wait until ready.** Look up the port by ID and require a `127.0.0.1` address. Retry a logged-in
   `SELECT 1` with the existing Go MySQL driver for up to 60 seconds. Stop early if the container exits.
4. **Isolate the tests** from `.env.test`, the shell and personal config:
   - Remove inherited `TIDB_*`, `TIGQL_*`, `UPDATE_SCHEMA_SNAPSHOT` and `GOFLAGS`, then set `TIDB_*` for this
     container. The process smoke test inherits everything, and `TIGQL_DATABASE_DSN` would redirect it.
   - Set `GOENV=off`, since a saved Go settings file can also hold a `GOFLAGS` test filter. Any proxy
     settings saved there are ignored too, so those must come from the shell.
   - Use a temporary `HOME`, keeping the Go cache paths. Refuse to run if `/etc/tidb-graphql` or
     `tests/integration` holds a `tidb-graphql` or `tidb-graphql.*` file, which the server would load.
5. **Run the suite** with `go test -v -count=1 -tags=integration ./tests/integration/...`, streaming the
   output. As in CI, fail if the command fails, nothing passed, or anything but `TestAsOf*` skipped.
6. **Clean up** on every exit, including Ctrl-C, SIGTERM, SIGHUP and SIGPIPE. Remove that ID with its anonymous volumes, then
   the temporary files, under a separate timeout. If that fails, print the ID and fail the run, without
   hiding a test failure. Never remove anything by name or label.

**Stopping early.** This covers Ctrl-C in a terminal, and SIGTERM sent to `just` or to the helper. Each child
command runs in its own process group (macOS and Linux), so the helper decides what stops and when. It
cancels a pull, but lets a create finish so its ID is known.
It stops the whole test group, including the server the smoke test starts, and sends SIGKILL to anything
left after a grace period, even if `go test` itself has exited. Then it cleans up.

**Errors** name the step that failed. If TiDB doesn't become ready, print its last log lines before removing
it. Creation times out after 60 seconds. If it returns no ID, print the command that lists containers with
the label, since one may be left over.

**Accepted limits.** Killing the helper itself with SIGKILL can leave the container and test processes behind,
so the docs say how to find and remove them. Stopping early can also leave `bin/tidb-graphql-test`, which the
smoke test builds and normally removes. The helper reports it but doesn't delete it, since another run may own it.

## Rejected options

- **A named container with up and down recipes.** Reuse saves about 3 seconds on a 13-second suite (measured
  with nerdctl), but brings stale state, port clashes and ownership questions.
- **Password redaction and engine endpoint checks.** Too much code for a throwaway local database.
- **Changing `just test-integration`, or reusing the quickstart.** The first makes the target unclear. The
  second loads sample data and has no root password.
- **Testcontainers.** Adds a large dependency, and nerdctl support would need checking.

## Steps

1. With nerdctl, prove by hand: password file, create with it mounted, assigned port, login, removal. If any part
   doesn't work, revise the design before going on.
2. Write the helper and recipe, with unit tests for the environment, port parsing, pass/skip rules and
   stopping a process group whose leader has already exited.
3. Add the example file, the ignore exception and the docs.

## Validation

- Two runs in a row, with port 4000 in use, use different containers and match CI's pass and skip counts for
  the same commit. Nothing is left over, and other containers are untouched.
- With `.env.test` and the shell setting another database, `TIGQL_DATABASE_DSN`, `UPDATE_SCHEMA_SNAPSHOT=1`
  and a `GOFLAGS` filter, the full suite uses the new container and the snapshot files don't change. The
  full suite also runs when `GOENV` points to a file with a `GOFLAGS` filter. A config file in
  `tests/integration` stops the run.
- No engine, TiDB failing to start (logs shown), a failing test, no passes and an unexpected skip each fail
  clearly and leave no container.
- Through the real recipe, Ctrl-C and SIGTERM to `just`, each during pull, create, startup and the process
  smoke test, leave no container, test or server process, held port or file the helper created, and the run
  exits with a failure. SIGTERM to the helper alone does the same during the smoke test. A leftover
  `bin/tidb-graphql-test` is reported.
- The port isn't reachable from another address on the network.
- `just fmt tidy vet lint test-race` passes. CI doesn't run the helper's unit tests, only `./internal/...`.
- `.env.test.example` is tracked, `.env.test` is still ignored, and `just test-integration` is unchanged.
- Tested with nerdctl. Docker and Podman are tested if available, or recorded as not tested.

## Reviews

- 2026-12-28, Codex reviewed Claude's original draft `65a7025e…`. Ben requested Option A.
  Accepted all findings. Per-run ownership and discovery replace name and port reuse. The revision
  also addresses snapshot writes, password isolation, SQL readiness, CI scope and test counts.
- 2026-12-28, Claude, read-only review of `b8815103…` on `81e7d53`. Accepted P1 on process groups
  and all four P2s on environment isolation, redaction, VM mount paths and engine endpoints. Clarified
  tier and example references (P3).
- 2026-12-28, Claude, read-only second pass on the changes in `accc36de…` on `81e7d53`.
  Recommended approval. All earlier findings resolved. Accepted both new P3s by clarifying
  Viper format coverage and bounding create with recovery instructions.
- 2026-12-28, Ben asked in a Claude session to cut the excess machinery from `d4b955bd…`, restore container
  logs, and leave out a test filter and snapshot mode. Ben then asked to restore
  process-group control, so the P1 fix stays, as do the environment and mount-path fixes. The redaction and
  endpoint P2 fixes are dropped, and those for both later P3s are simplified.
- 2026-12-28, Codex, read-only review of the full trimmed plan `f395d92b…` on `81e7d53`. Agreed with Ben's
  cuts. Accepted both P1s (saved Go test filters, password file made after the container started) and both
  P2s (leftover smoke-test binary, SIGTERM lost through `go run`). All four are fixed.
- 2026-12-28, Codex, read-only second pass on the changes in `1e625599…` on `81e7d53`. All four findings
  resolved, nothing new. Recommended approval.
- 2026-12-28, Ben approved `fe3f7f65…` in a Claude session.
- 2026-12-28, Claude, read-only code review of staged diff `3ed5c66a…` against `81e7d53`.
  Accepted both P2s (hangup and Linux mount permissions) and all four P3s (parent cancellation,
  image registry, portable process listing and approval wording). Codex also reproduced SIGPIPE
  bypassing cleanup. Register cleanup before printing the ID and handle both signals during cleanup.
- 2026-12-28, Claude, read-only second pass on `ec1c2091…` against `81e7d53`. All six original
  findings and stdout SIGPIPE resolved. Accepted the new P3 on closed stderr. Drain engine
  diagnostics through the helper and keep signal handling active through the final error message.
- 2026-12-28, Claude, read-only third pass on `315bdf06…` against `81e7d53`. Stderr SIGPIPE
  resolved. No new findings. These code review hashes identify full diffs before review notes.

## Outcome

Implemented locally on 2026-12-28 on `test/local-integration-db`. Added the Go helper, its tests,
the recipe, the example and the three documentation updates. The external recipe, integration tests
and CI are unchanged.

- macOS with Rancher Desktop and nerdctl (containerd v2.3.7). The manual create, mount, login and
  removal check passed. Docker had no reachable daemon and Podman was unavailable, so neither was tested.
- Two consecutive runs with 4000 occupied used distinct IDs. Both passed 111 top-level tests and
  skipped eight `TestAsOf*`, matching [CI on 81e7d53](https://github.com/benmeadowcroft/tidb-graphql/actions/runs/52397052776/job/162075766018).
  Conflicting temporary dotenv, shell and saved Go settings did not redirect or filter the tests.
  The decoy received no connections, snapshot hashes stayed unchanged, and the host's non-loopback
  address refused connections. Container, volume and temporary directory inventories matched afterwards.
- Verified missing engine, conflicting config, failed TiDB startup with logs, and simulated failing,
  empty and unexpectedly skipped test output. All returned failure and cleaned up.
- Verified Ctrl-C and SIGTERM to just during pull, create, startup and the process smoke test, plus
  SIGTERM directly to the helper during that test. Used a simulated pull delay with the cached image
  and a CLI wrapper to hold create/start at reproducible points. Cleanup passed and leftover smoke
  binaries were reported. The process-group test also passed with an exited leader.
- `just fmt tidy vet lint test-race` passed, including helper tests. Verified recipe discovery and
  the ignore exception for the example. The real `.env.test` remains ignored.

- Follow-up on macOS with nerdctl: terminal hangup and broken pipes both before startup and during
  the suite returned failure and left no resources. A subsequent full run passed 111 and skipped eight.
  Linux, Docker and Podman runtime behaviour remains untested. Docker and Podman use a private SELinux
  label on the individual file. Remapped UIDs can read it via the mount while its host directory is private.
- The merged stdout/stderr regression test failed before the fix. All three signal scenarios passed
  five consecutive runs under the race detector. With real nerdctl and injected CLI warnings, closing
  the shared pipe before startup and during tests left no resources. The outer just process exited 101
  with both output streams closed. A normal run passed 111 and skipped eight. Final formatting, tidy,
  vet, lint and race checks passed. The Linux amd64 test binary cross-compiled successfully.
