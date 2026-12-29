# Contributing

## Development tasks

Development tasks are defined in the [`justfile`](justfile) and run with
[just](https://just.systems) (e.g. `brew install just`). Run `just` to list all
recipes; common ones are `just build`, `just test-unit`, `just lint`, and
`just compose-up [scenario]`. `just check` reports which optional tools are installed.

CI runs these checks on every PR:

- formatting (`gofmt`)
- `go.mod` and `go.sum` are tidy
- everything builds and passes `go vet`
- `golangci-lint`
- unit tests, with the race detector
- integration tests, against a TiDB container

To run them locally before you push, use `just fmt tidy vet lint test-race`.
For the integration tests, see [tests/README.md](tests/README.md).

## Planning

Coding agents working in this repository write a plan and have it reviewed before making non-trivial
changes; see [.ai/README.md](.ai/README.md). If you're contributing from outside, you don't need to
write one.

## Commit messages and PR titles

This project uses [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/).
PRs are squash-merged, so the **PR title** is what lands in `main`'s history — it
must follow the format:

```
<type>[optional scope]: <description>
```

Common types: `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`.
Use `!` after the type (e.g. `feat!:`) or a `BREAKING CHANGE:` footer for breaking
changes. A CI check ([pr-title.yml](.github/workflows/pr-title.yml)) enforces this
on every PR. See [AGENTS.md](AGENTS.md) for the full type list and rationale.

Individual commits within a PR don't need to follow the format, since they get
squashed — but it doesn't hurt.

## Releases

Releases are automated with [release-please](https://github.com/googleapis/release-please)
and are driven entirely by Conventional Commit PR titles merged to `main` — there
is no manual version bumping.

1. As `feat:`/`fix:`/etc. PRs merge to `main`, the
   [release-please workflow](.github/workflows/release-please.yml) keeps an
   up-to-date "release PR" open. That PR bumps the `VERSION` file and updates
   `CHANGELOG.md` to reflect everything merged since the last release.
2. [auto-release.yml](.github/workflows/auto-release.yml) merges the release PR
   when it is a **patch** release:
   - weekly, on Tuesday, the day after Dependabot's Monday run, so each week's
     dependency updates ship together;
   - straight away, once release-please has refreshed the PR, if a PR labelled
     `security` has merged since the last release. Dependabot security updates are
     labelled automatically; add the label yourself to other security fixes
     (e.g. a Go toolchain bump for a stdlib vulnerability) before merging them;
   - on demand, by running the workflow from the Actions tab.

   A release PR that bumps the minor or major version (a `feat:` or breaking
   change is pending) is never merged automatically: review and merge it yourself
   when you're ready.
3. Merging it makes release-please create a matching `vX.Y.Z` git tag and GitHub
   Release.
4. That tag push triggers
   [container-and-platforms.yml](.github/workflows/container-and-platforms.yml),
   which builds and publishes the multi-arch container image tagged with the new
   version.

Do not hand-edit `VERSION` or create `vX.Y.Z` tags yourself — it will conflict
with what release-please tracks in `.release-please-manifest.json`.

## Dependency updates

[Dependabot](.github/dependabot.yml) opens weekly grouped PRs for Go modules
(`fix(deps)`, so they ship in the next patch release) and GitHub Actions
(`ci(deps)`), plus monthly PRs for container base images (`build(deps)`).
OpenTelemetry modules are grouped into a single PR because they must be upgraded
together. Minor and patch updates are queued for auto-merge by
[dependabot-automerge.yml](.github/workflows/dependabot-automerge.yml) once
required checks pass; major updates need a manual review. Security updates are
grouped into their own PR so they aren't held up by routine updates.

That workflow runs on `pull_request_target`, which GitHub blocks in public repositories by default.
An Actions policy named `Dependabot auto-merge` (**Settings → Actions → Policies**) allows the event
for that workflow file only. If the policy is removed or the file is renamed, the workflow fails to
start and updates have to be merged by hand. The workflow has access to secrets, so it must never
check out or run a PR's code.

[go-toolchain.yml](.github/workflows/go-toolchain.yml) checks weekly for a new Go
patch release and opens a `fix(deps)` PR bumping the `toolchain` line in `go.mod`.

Auto-merge, toolchain PRs and release-please use GitHub App installation tokens because merges
and PRs made with the default `GITHUB_TOKEN` don't trigger other workflows (CI,
release-please, the image build). The app's client ID and private key are stored
as `DEPS_BOT_CLIENT_ID` and `DEPS_BOT_PRIVATE_KEY` in both the Actions secrets and
the Dependabot secrets. The workflows that use them now all read the Actions secrets. The Dependabot
copies are only for workflows that Dependabot starts with other events, such as `pull_request`, so
change both together.
Release-please requests write access to contents, issues and pull requests for this repository
to maintain release PRs and labels, create tags and publish releases.

Vulnerability checks are split by purpose:

- **Blocking:** [dependency review](.github/workflows/dependency-review.yml) is a
  required check on PRs. It fails only if the PR itself introduces a dependency
  with a known vulnerability of moderate severity or higher.
- **Reporting:** [govulncheck](.github/workflows/vulncheck.yml) runs on PRs, on
  pushes to `main` and twice a week, and uploads its results to
  **Security → Code scanning**. Newly published advisories show up there as
  alerts rather than failing unrelated PRs, and alerts close once fixed.

Go standard-library vulnerabilities are fixed by bumping the `toolchain` line in
`go.mod`:

```sh
go get toolchain@patch   # latest Go patch release
just vulncheck
```

[image-scan.yml](.github/workflows/image-scan.yml) scans the published
`ghcr.io/benmeadowcroft/tidb-graphql:main` image with Trivy after each build on
`main` and twice a week, reporting to code scanning. It catches vulnerabilities in
what actually ships, including the Go version compiled into the binary and the
distroless base image.

To update everything locally and verify the result, run `just deps-update`.
