# PLAN-003: Authenticate release-please with the existing GitHub App

Status: Complete
Owner: Codex
Risk: High (CI and release trust)
Last updated: 2026-12-28 (UTC)

## Objective

Replace the static token rejected in [run 42](https://github.com/benmeadowcroft/tidb-graphql/actions/runs/52336780691) while preserving release PR checks and tag builds.

## Scope

Change release-please.yml and the authentication note in CONTRIBUTING.md. Leave other workflows, secrets, App settings and release policy unchanged.

## Design

Follow auto-release.yml's pinned create-github-app-token step with DEPS_BOT_CLIENT_ID and DEPS_BOT_PRIVATE_KEY. Scope the installation token to the current repository and request write access to contents, issues and pull requests. Pass only its token output to the pinned release-please action. Set built-in permissions to {}. Preserve push to main only, concurrency, config and manifest. No checkout or execution of PR code.

## Rejected options

Renewing the static token retains manual rotation. Using GITHUB_TOKEN risks suppressing downstream workflows.

## Steps

1. Confirm the baseline token reference and downstream triggers before editing.
2. Update authentication and documentation after approval.
3. Validate and obtain independent code review before merge.

## Validation

- Parse YAML, compare workflow name, triggers, concurrency, pins and release inputs with main, verify token wiring and removal of the old workflow reference. Run actionlint if installed and git diff --check.
- Require all applicable final PR checks including integration. After merge verify the new main run authenticates. Check PR CI and v-tag builds when the next eligible release occurs. A docs-only push may produce no release.

Repeated the YAML comparison against current origin/main (52cc331). Token wiring, action pins, unchanged triggers and inputs, and the workflow name used by auto-release all passed. Confirmed the PR and v-tag build triggers. `git diff --check` passed. Skipped actionlint because it was unavailable.

## Reviews

2026-12-28, independent Codex plan review of 65265d71f729982aa2e739331650d4cf3a3bb92d (sandbox prevents external Claude review). Accepted P3 to verify workflow name for auto-release. No blockers.

2026-12-28, Ben approved plan blob 52c82c995e78f103f478d368428135e0f7984b38 in the Codex conversation.

2026-12-28, independent Codex code review of 52cc331853fcd985cff886f32c0cb95da58d7bc2...e7e1d3c48becb0e8066b05a86118ad146b8732fd (sandbox prevents external Claude review). No findings.

## Outcome

Release-please now uses the existing GitHub App and CONTRIBUTING.md describes the permissions. No secrets or App settings changed. All applicable PR checks, including integration, must pass before Ben merges. After merge, verify authentication on main and check downstream CI and tag builds at the next eligible release.
