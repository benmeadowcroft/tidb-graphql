# PLAN-012: Restore Dependabot auto-merge

Status: Complete
Owner: Claude
Risk: High (CI and release trust: which event may start a workflow that uses credentials)
Last updated: 2026-12-29 (UTC)

## Objective

`dependabot-automerge.yml` runs again, with the same rules as before it stopped:

- Minor and patch updates merge themselves once the required checks pass.
- Major updates wait for Ben, including major security updates.
- PRs in Dependabot's `security` group get the `security` label. `auto-release.yml` then releases them straight away, but only
  if the next release is a patch. Otherwise the release waits for Ben.

## Problem

The workflow runs on `pull_request_target`. GitHub now
[blocks that event in public repositories by default][prt], and says so on each failed run. The workflow last worked on
2026-11-30 and has failed to start every time since 2026-12-07. Nothing in the file is wrong, and no other workflow here uses
the event. Until this is fixed, Ben merges these updates by hand and adds the `security` label himself.

## Scope

- Included: one Actions policy in the repository's settings, a comment in `dependabot-automerge.yml`, and "Dependency updates" in
  `CONTRIBUTING.md`.
- Excluded: the workflow's trigger and steps, which updates merge themselves, the GitHub App and its permissions, the required
  checks, and other workflows.

## Design

Keep the trigger, and allow it for this workflow only. A [repository policy][policy] can name one workflow file. Ben creates it in
**Settings → Actions → Policies**:

| Setting | Value |
|---|---|
| Name | `Dependabot auto-merge` |
| Enforcement | Disabled at first, then Active once checked |
| Workflows | `.github/workflows/dependabot-automerge.yml` only |
| Allowed events | `pull_request_target` only |
| Actors | No restriction |

- **Why this event is safe here.** GitHub runs the workflow from `main`, so a PR can't change what runs with the App's key. The job
  runs only for PRs that Dependabot opened, and never checks out or runs the PR's code. An update to an action it uses gets the
  key only after it is merged.
- **Why there is no actor rule.** The workflow also starts for other people's PRs, where the job is skipped. An actor rule would turn
  those skips into failed runs. The job's own condition already limits it to Dependabot's PRs.
- **Other workflows.** The policy doesn't cover them. The repository has no other Actions policies.
- **Keeping it visible.** The setting isn't in the repository, so the workflow file gets a comment and `CONTRIBUTING.md` gets a short
  description. Both say what the policy allows, and that the workflow must never check out or run a PR's code.

**Undoing it.** Ben disables or deletes the policy, which stops new runs. That doesn't stop what has already started, so also:

- cancel any auto-merge run still in progress;
- turn off auto-merge on any Dependabot PR where it shouldn't be on;
- check whether anything has already merged or been labelled.

Updates are then merged by hand, as they are now.

## Rejected options

- **Change the trigger to `pull_request`.** The first draft chose this. The fix would be in the repository, but GitHub would run the
  workflow as the PR leaves it. A new version of either action would get the App's key before anyone had reviewed it.
- **A policy for every workflow.** It would have to list every event they use, and could block one if the list were wrong.
- **Use `workflow_run`.** `fetch-metadata` needs the PR's own event, so we would have to work out the kind of update ourselves.
- **Use only the default token.** Merges made with it don't start other workflows, so release-please and the image build
  wouldn't run.
- **Merge by hand.** It works, but security updates would wait for someone to notice them.

## Steps

1. After approving this plan, Ben creates the policy with enforcement **Disabled**. There are no other policies to clash with
   (checked 2026-12-29).
2. Check it, as below. If it is wrong, Ben corrects it while it is still off.
3. Ben sets it to **Active**. Check it again.
4. Run the major-update test below.
5. Add the comment and update `CONTRIBUTING.md`.
6. Code review of the file changes and the active policy. Then the PR, titled `ci: restore Dependabot auto-merge`.

If step 3 or 4 goes wrong, undo it as described above and revise the plan.

## Validation

Before merging this plan's PR:

- **The policy is exactly right.** List the policies to get its ID, then read that one in full, because the list may leave out the
  workflow and event settings. A policy with no `workflow_path` covers every workflow.

  ```sh
  gh api repos/benmeadowcroft/tidb-graphql/actions/policies
  gh api repos/benmeadowcroft/tidb-graphql/actions/policies/POLICY_ID
  ```

  It is the only policy, and its `source_type` is `Repository`. `workflow_path.include` holds only
  `.github/workflows/dependabot-automerge.yml`, and `exclude` is empty. The only rule is `restrict_action_events`, and it allows
  only `pull_request_target`. `enforcement` is `disabled` in step 2 and `active` in step 3.

  **Passed 2026-12-29.** Policy 43550 matched on every field, first disabled and then active (set at 17:53 UTC).
- The workflow file's diff is comments only. **Passed 2026-12-29.**
- **A major update doesn't merge itself.** This uses [PR 74](https://github.com/benmeadowcroft/tidb-graphql/pull/74). First check that
  it is still open, is a major update and has only Dependabot's commit, because recreating it overwrites any other changes. Ben then
  comments `@dependabot recreate`. In the new run, the steps that read the update and get the App's token pass, the log shows
  `version-update:semver-major`, the merge step is skipped, and auto-merge is off on the PR.

  If there is no suitable PR, or recreating it doesn't start a new run, this test is recorded as outstanding until the next major
  update. A minor or patch update doesn't replace it. A run that fails is a failure, not an outstanding test.

  **Passed 2026-12-29**, on [PR 78](https://github.com/benmeadowcroft/tidb-graphql/pull/78) instead. Dependabot didn't respond to
  `recreate`, so Ben used `@dependabot rebase`. Dependabot closed PR 74 and opened PR 78, which has the same major update and a
  patch update to another action. In [the run](https://github.com/benmeadowcroft/tidb-graphql/actions/runs/52590235386), both steps
  passed, the log shows `version-update:semver-major`, and the merge step was skipped. Auto-merge is off on PR 78.
- On this plan's own PR, the auto-merge job is skipped instead of failing to start.
- Every CI job that applies passes on the final commit, including `integration`, whether or not GitHub requires it. The skipped
  auto-merge job is expected.

After merging, recorded here or in a follow-up as each one happens:

- **A minor or patch update merges itself.** The next ones are due on Monday 2027-01-04. Auto-merge is queued, the PR merges
  only after the required checks pass, and release-please then runs on `main`.
- **A security update is labelled and released.** This needs a real one. Record that it got the label, and that after it merged
  `auto-release.yml` either released a patch or held a larger release for Ben. Until then, Ben checks for the label.

To test again, use a new event, such as `@dependabot recreate`. Rerunning an old Dependabot run keeps
[Dependabot's restrictions][dependabot], whoever reruns it.

## Reviews

- 2026-12-29, Codex, plan review, file hash `bd1c116de01c`, base `dd29cd4`: changes required. All findings accepted.
  - Design: it would keep the trigger and allow it with a policy for this workflow only. Ben chose that on 2026-12-29, in the Claude
    session.
  - P1: the plan rejected that option for a reason that doesn't hold, because a policy can name one workflow. Fixed by the new
    design.
  - P1: validation asked only for the required checks. Fixed: every CI job that applies must pass.
  - P2: the objective promised too much for major and security updates. Fixed.
  - P2: the major-update test could be replaced by a different one. Fixed: it stays outstanding.
  - P3: the plan didn't say what a rerun does. Fixed.
  - Its suggestion to try the policy in evaluation mode isn't possible here, because that needs GitHub Enterprise.
- 2026-12-29, Codex, repeat review, file hash `3646bc1cfc9f`, base `dd29cd4`: changes required. All findings accepted and fixed.
  - P1: listing the policies may not show what one covers. Now the policy is read in full and compared field by field.
  - P1: the policy went live before it was checked. Now it is created disabled, checked, then turned on.
  - P2: undoing it ignored runs and merges already started. Now covered.
  - P2: the test could overwrite changes or prove nothing. Now PR 74 is checked first, and the test says what counts.
  - P3: the security test stopped at the label. Now it follows the release too.
- 2026-12-29, Ben approved file hash `ef830d8babb9`, in the Claude session.
- 2026-12-29, Codex, code review of the file changes and the active policy, base `dd29cd4`, plan hash `42f0d299e17b`: ready to
  merge.
  - P2: two older comments said Dependabot's runs can only read Dependabot's secrets, but this workflow reads the Actions ones.
    Fixed in the workflow file and `CONTRIBUTING.md`. Codex hasn't reviewed that wording.

## Outcome

The workflow starts again. The policy went live on 2026-12-29, and the first run correctly left a major update for Ben. In the
repository, only comments and `CONTRIBUTING.md` changed.

Still to be seen: the job being skipped on this plan's PR, a minor or patch update merging itself, and a security update being
labelled and released.

[prt]: https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target#default-policy-for-pull_request_target
[policy]: https://docs.github.com/en/actions/how-tos/administer/control-workflow-execution
[dependabot]: https://docs.github.com/en/code-security/reference/supply-chain-security/dependabot-on-actions
