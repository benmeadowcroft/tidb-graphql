# PLAN-014: Run the integration tests on TiDB with TiKV and PD

Status: Complete
Owner: Claude
Risk: Normal (local tooling, no changes to the server, the tests or CI)
Last updated: 2026-12-29 (UTC)

## Objective

`just test-integration-local-full` runs the whole integration suite on a disposable TiDB, TiKV and PD, with nothing skipped, and removes them
afterwards. It is optional. `just test-integration-local` still runs a single TiDB, which needs much less memory.

## Scope

- Included: a `--full` option in `scripts/test-integration-local`, its unit tests, a recipe and docs.
- Excluded: CI, the integration tests, choosing a mode automatically, clusters with more than one TiKV, and running part of the suite.

## Why

`TestAsOf*` need TiKV and PD, so CI and the existing recipe skip them. Until now they needed TiDB Cloud or a cluster set up by hand. The other
tests also gain from running on the storage that real deployments use.

## Design

[PLAN-006](PLAN-006-local-integration-db.md) describes the helper. Everything it does for passwords, isolation and signals stays. Step 1 changes
cleanup in both modes. The rest is only for `--full`.

1. **Cleanup.** Containers are removed by ID, as now: TiDB, then TiKV, then PD, because Podman won't remove a container whose network another one is
   using. A failure doesn't stop the rest. Each container also gets a random label that is unique to the run. It is used only if creating a
   container doesn't return a valid ID. Then, before removing the others, the helper looks for one with that label for up to 10 seconds, stopped
   ones included, and removes it. Anything left is reported with the command that finds it.
2. **Three containers**, from `docker.io/pingcap/pd`, `tikv` and `tidb`, all `v8.5.5`. They are unnamed. Creating one isn't interrupted, as now.
3. **One network namespace.** PD is created and started first, and publishes `127.0.0.1::4000`. TiKV and TiDB join it with
   `--network container:<PD's ID>` and publish nothing, so the three find each other on `127.0.0.1`. The port is looked up on PD. No network has to
   be created, named or removed.
4. **Only SQL can be reached from outside.** Everything else is told to listen on `127.0.0.1`: PD's client and peer addresses, TiKV's service and
   status addresses, and TiDB's status address, which would otherwise listen on every address. On Linux the host can reach a container's own address
   without a published port.
5. **A small TiKV config**, mounted like the password file: `capacity = "256MB"` under `[storage.block-cache]` and `reserve-space = "0MB"` under
   `[storage]`. By default the cache can grow to 45% of the machine's memory, and TiKV sets aside 5 GB of disk or 5% of it, whichever is more. The
   cache limit doesn't limit TiKV's total memory.
6. **Ready** means that the login works, as now, and that `mysql.tidb` has a `tikv_gc_safe_point` that isn't empty. TiDB sets that when it
   starts and then tries once a minute, so both have 90 seconds in total. If any container has stopped, the wait ends early. This is only a first check. The next one decides.
7. **`@asOf` must be tested.** Any skipped test fails the run, and so does a run in which no `TestAsOf*` passed. Otherwise a cluster that isn't
   quite right, or a renamed test, would go unnoticed.
8. **Errors** say which container failed and show the end of its log. If the suite fails, the helper also names any container that has stopped,
   because running out of memory would otherwise look like a list of failed tests.

The recipe is separate, so `just --list` shows the choice. Both recipes share one hidden recipe that builds and runs the helper.

**What it needs**, measured on 2026-12-29 with nerdctl in a 6 GB Rancher Desktop VM: about 4 GB of free memory in the engine's VM at the peak,
half of it TiKV's even when idle, and about 1.9 GB of disk for the two extra images. It was ready 4 seconds after the first create, and the
suite took 31 seconds, against about 15 for a single TiDB. All 126 tests on `main` passed and none skipped. These are from one
computer, and the docs say so. The helper doesn't check memory, because engines report it differently.

## Rejected options

- **Make the full stack the default**, or choose it when there is enough memory. The same command would test different things on different
  computers, and the default would no longer match CI.
- **A compose file or shell recipe.** It would need its own password, isolation, signal handling and cleanup, which the helper already has.
- **A named network and containers.** This is the usual way, but adds a fourth thing to clean up and names that can clash.
- **`tiup playground`.** One command, but another tool to install, and it runs on the computer itself instead of in containers.
- **Smaller TiKV settings.** Smaller write buffers and fewer scheduler slots saved less than 100 MB of about 2 GB.

## Steps

1. Refactor the helper to create and watch a list of containers, remove them in reverse order and find a lost one by the
   run's label. The single-TiDB run is otherwise unchanged.
2. Add `--full`, with unit tests for the option, the containers' arguments and the skip rule. Test cleanup with a fake engine: no ID
   returned, a malformed one, a container that appears late, a listing that fails, the order of removal, and a removal that fails.
3. Add the recipe, and update `docs/how-to/integration-tests.md`, `tests/README.md` and `README.md`. In `.ai/README.md`, name the recipe where the
   checklist asks for a recorded run of `TestAsOf*`.

## Validation

- `just test-integration-local-full` passes twice in a row with no skips, while port 4000 is in use. Record how many `TestAsOf*` passed.
- Afterwards no container, volume, temporary file or test process is left, and other containers are untouched, including one with the shared label.
- `just test-integration-local` gives the same counts as before, and creates one container.
- Each of these fails clearly and leaves nothing behind: an unknown option, TiKV that can't start, TiKV stopped while waiting and during the
  suite, a missing safe point, and a skipped test.
- Ctrl-C, and SIGTERM to `just`, during each create, the wait and the suite leave nothing behind.
- Inside the shared namespace only SQL listens on an address other than `127.0.0.1`. SQL can't be reached from another address on the network.
- `just fmt tidy vet lint test-race` passes.
- Docker and Podman are tested if available. Record each engine's version and whether it is rootless, and say which weren't tested.

## Release

PR title: `test: run integration tests on TiKV and PD`. It doesn't cause a release.

## Reviews

- 2026-12-29, Codex, plan review, `33d6ea157aaa`: changes required, with no change to the overall design. All six findings are fixed. Each run
  has its own label, for finding containers. Every service except SQL listens only on `127.0.0.1`. The safe point is only a first check, with more
  time. TiKV's default for disk space is corrected. A run without a passing `TestAsOf*` fails. Results name the engine and its setup.
- 2026-12-29, Codex, second plan review, `be9cfb4868ec`: changes required, only for cleanup. All three findings are fixed as it suggested.
  Containers are removed by ID in a fixed order, and the label is only for one whose ID was lost. An empty safe point doesn't count.
- 2026-12-29, Ben approved `29d63a3a163a` in the Claude Code session.

## Outcome

Built as planned, with one addition. If TiKV stopped during the suite, TiDB kept retrying and the run hung for minutes. With `--full` the
helper now checks the containers every 5 seconds, and ends the run if one has stopped.

Checked on 2026-12-29 on macOS, with nerdctl v2.2.2 and containerd v2.3.7 in Rancher Desktop:

- **Full stack:** 126 passed and none skipped, including 9 `TestAsOf*`, in about 41 seconds. It also passed twice in a row with port 4000 in use.
- **Single TiDB:** 117 passed and 9 skipped, in about 19 seconds, with one container.
- **Failures:** an unknown option, TiKV that can't start, TiKV stopped while waiting and during the suite, a lost ID, a missing safe point and a
  skipped test. Each ended with a clear error.
- **Interruptions:** Ctrl-C, and SIGTERM to `just`, during each create, the wait and the suite.
- **Leftovers:** none after any failure, interruption or the last run of each recipe. A container with the shared label was untouched.
- **Network:** only SQL listened on an address other than `127.0.0.1`, and it couldn't be reached from the computer's address on the network.
- `just fmt tidy vet lint test-race` passed.

Not tested: Docker, Podman, rootless engines and Linux.
