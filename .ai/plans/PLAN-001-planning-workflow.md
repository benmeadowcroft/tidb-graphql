# PLAN-001: Plan-first workflow with independent review

Status: Complete
Owner: Claude
Risk: Normal (docs would be Light, but this sets the rules, so it follows them)
Last updated: 2026-12-28

## Objective

Non-trivial changes by coding agents are planned and independently reviewed before they are
implemented, with a process light enough that small changes and automated updates are unaffected.

## Background

Agents currently have commit and release rules (`AGENTS.md`) but no guidance on when to plan, who
reviews, or where decisions are recorded.

The process is adapted from another project that uses several agents. There, independent review of
plans repeatedly caught design errors before any code existed. Three things worked less well: code
review was optional and usually skipped, plans grew very long, and file claims added delay without
preventing any observed conflict. This plan keeps the first and avoids the other three.

## Scope

Included:

- `.ai/README.md` (new): tiers, lifecycle, plan template, reviewer brief, review checklist.
- `AGENTS.md`: a short "Planning and review" section that states the rule and links to it.
- `CONTRIBUTING.md`: a short pointer, saying that outside contributors don't have to write a plan.
- `.gitignore`: ignore `.ai/private/`, for notes on vulnerabilities that aren't fixed yet.
- `.dockerignore`: exclude `.ai/` from the build context, as `docs/` and `tests/` already are.

Excluded, each to be its own change:

- Making the `integration` CI job a required check.
- A snapshot test of the generated GraphQL schema (used as the trial, see After adoption).
- Restoring the missing `.env.test.example`.
- CI enforcement of the workflow. Revisit if the rule is being missed in practice.

## Design

### Who it covers

Changes written by coding agents. Bot PRs (Dependabot, Go toolchain, release-please) keep the policy
in `CONTRIBUTING.md`. For an outside contribution, an agent reviewing it uses the High code review
brief when a protected property is involved, but doesn't ask for a plan.

### Tiers

Use the highest tier that applies, and the higher one when unsure. Reassess when the scope grows: Light
work that turns out to be Normal or High stops and starts at Draft.

| Tier | Applies to | Before coding | Before merge |
|---|---|---|---|
| Light | Docs, comments, added tests, routine dependency updates, small fixes with an obvious cause | Nothing | Validation |
| Normal | Other features, fixes, refactors and major dependency upgrades | Plan, independent review, Ben's approval | Validation |
| High | Any change that could affect a protected property, including refactors and small fixes | As Normal | Validation and independent code review |

Protected properties, with examples of where they live (not a complete list):

- **Access control:** authentication, roles, admin access, which tables and columns are visible.
  `internal/middleware`, `internal/dbexec`, `internal/serverapp`, `internal/schemafilter`
- **SQL safety:** parameters and identifier quoting. `internal/planner`, `internal/sqlutil`
- **Data integrity:** mutation transactions. `internal/resolver`, `internal/middleware`
- **Connection isolation:** session state on pooled connections, and historical reads.
  `internal/dbexec`, `internal/asof`
- **Resource limits:** depth, complexity, rows, index gating. `internal/gqlrequest`, `internal/planner`
- **Schema snapshots:** immutable once built, swapped atomically. `internal/schemarefresh`
- **Public GraphQL API:** names, types, nullability, arguments, cursors, node IDs and existing
  behaviour. `internal/resolver`, `internal/introspection`, `internal/naming`, `internal/schemanaming`
- **Secure defaults and secrets:** `internal/config`, `config/defaults.yaml`, `internal/tlscert`
- **CI and release trust:** workflow permissions, triggers, credentials and logic in
  `.github/workflows`. Version-only action updates are Light.

Removing or weakening a test that guards one of these is also High. Formatting and comment-only edits
are not. Judge by the property, not the folder: a one-line change to how `internal/planner` enforces
limits is High, and a typo in one of its error messages is Light.

### Lifecycle

In every tier, each CI job that applies to the PR must pass on its final commit before Ben merges,
including `integration`, whether or not GitHub requires it. That is all Light work needs. Normal and
High changes also follow these steps.

1. **Draft.** The owner creates a branch and writes `.ai/plans/PLAN-NNN-short-title.md` with the next
   free number. If two plans collide, the later one to merge renumbers.
2. **Plan review.** A different agent from the owner reviews it (Codex reviews Claude's, and the
   reverse), read-only, using the brief below. If that agent can't be used, a new session of the same
   agent may review. It gets the request, the plan and the brief, not the owner's reasoning, and the
   record says why.
3. **Triage.** The owner checks each finding against the code, then fixes it or rejects it with a
   reason. Ben settles disagreements. The same rule covers plan and code reviews: every valid P0 and P1
   is fixed before moving on. Only Ben can waive a P1, in writing, and a P0 can't be waived. If triage
   changes the design materially, the changed part is reviewed again.
4. **Approval.** Ben explicitly approves the plan as it stands after triage. A general request to
   build the feature doesn't count. Record the date, where it was given, and the commit or file hash.
   Status becomes `Approved`. No implementation before this.
5. **Implementation.** Same branch, same PR. If the approach or tier changes materially, update the
   plan, have the changed part reviewed, and get approval again.
6. **Validation.** Run the plan's checks locally and record the results, including skips. A failed
   check is fixed, or Ben waives it in writing.
7. **Code review** (High only). Record the base and head commits reviewed. Later substantive commits,
   including fixes and conflict resolutions, get a review of the difference, and the checks they affect
   are rerun.
8. **Close.** Fill in Outcome, set `Complete` and push, so CI runs on the final commit. If CI needs a
   fix, go back to step 6. Ben merges. Completed plans stay where they are, so links keep working. An
   abandoned plan stays in its closed PR.

### Plan rules

- Aim for about one page. Link to evidence instead of pasting it.
- Order first anything that is only valid beforehand: performance baselines, pass criteria, and tests
  that reproduce a bug.
- Record rejected options with the reason.
- Use separate issue files only when a plan has threads that can be picked up independently.
- Plans are public once pushed. Never include credentials or private hostnames.

### Vulnerabilities

These rules don't apply to dependency vulnerabilities that already have a public advisory.

- **Fixing one.** The fix is High. Keep the branch local through step 7, so the first push is a
  reviewed fix that is ready to release. The plan, tests, commits and PR say what changes, not how to
  exploit the old behaviour. Keep impact, reproduction steps and detailed findings in `.ai/private/`
  (gitignored) until the release is out.
- **Releasing it.** Use a `fix:` title and add the `security` label before merging, which releases a
  patch straight away. If a `feat:` or breaking change is already waiting, that is held, so Ben has to
  merge the release PR. The work is done when the versioned image is published.
- **Finding one during other work.** If the change under review didn't cause it, it doesn't block that
  change and isn't fixed there. Tell Ben, note it in `.ai/private/`, and leave it out of the public
  record. If the change makes it worse or easier to reach, fix the vulnerability first.

Pushing a fix shows where the problem was, so users are exposed from the first push until the image is
published. Approving the plan accepts that. Tell Ben straight away if a check or the release stalls.
If it is too serious for that, stop and agree another route.

### Template

Status (`Draft`, `Approved`, `Complete`, `Abandoned`), Owner, Risk, Last updated (UTC), then:
Objective; Scope (included, excluded); Design; Rejected options; Steps in order; Validation; Reviews;
Outcome.

Each Reviews entry is a few lines: date, reviewer, what was reviewed (commit or file hash), the
significant findings, and whether each was fixed or rejected and why. Ben's approval is recorded there too.

### Reviewer brief

- Review only. Don't edit files.
- State the commit or file hash reviewed.
- Check the factual claims against the code.
- For each finding give severity, file and line, and a concrete failure scenario. Most severe first.
  P0 is a serious defect or a wrong approach, P1 should be fixed before moving on, P2 is worth fixing,
  P3 is minor.
- Report a vulnerability that the change didn't cause separately, so it can be kept private.
- Say what you did not review.
- Apply the checklist, skipping items that don't apply:
  - Are values passed as SQL parameters, and identifiers quoted?
  - Can a role see or change anything it couldn't before, including through introspection, nested
    fields, aggregates or cached snapshots?
  - Do failed, cancelled or panicking mutations roll back completely?
  - Are role, snapshot and time zone settings restored on every exit path, and the connection
    discarded if that fails?
  - Do indexes still gate `where` and `orderBy`, and do the query limits still apply?
  - Are schema snapshots still immutable once built, and swapped atomically?
  - Does the GraphQL schema or its behaviour change for an existing client? If it breaks one, the PR
    title needs `!`.
  - Can untrusted PR content run with credentials in a workflow?
  - Which tests prove the change? `TestAsOf*` integration tests skip without TiKV/PD, including in CI,
    so historical-read changes need a recorded run with `-count=1` in which they passed and did not skip.
  - Are the reference docs and example config updated?

## Rejected options

- **Per-issue tracking files by default.** Useful for long multi-session work, but most changes here
  fit in one PR.
- **File claims and an integration owner.** Branches already isolate concurrent work.
- **Separate folders for active and completed plans.** Moving files breaks links; status is a field.
- **A separate PR for each plan.** Adds a merge per change. Reviewing on the branch is enough.
- **Plans under `docs/`.** That tree is user documentation.
- **Reviews only in PR comments.** Agent reviews run locally, often before a PR exists.
- **Separate private storage for security plans** (another repository, or GitHub security advisories).
  Pushing the fix shows where the problem was anyway. An unpushed branch covers the time before that,
  and `.ai/private/` covers the detail that would make an attack easier.
- **Date-based plan names.** They avoid collisions, but `PLAN-NNN` is easier to refer to, and
  collisions should be rare with one maintainer.

## Steps

1. Get this plan reviewed and approved.
2. Add the `.gitignore` and `.dockerignore` entries and check them. Nothing goes in `.ai/private/`
   before this.
3. Write `.ai/README.md` from the Design section.
4. Add the `AGENTS.md` and `CONTRIBUTING.md` sections.

## Validation

- Links in the changed Markdown files resolve.
- `git check-ignore .ai/private/x.md` matches, and `git check-ignore .ai/plans/x.md` doesn't.
- A new agent session given only `AGENTS.md` and a sample feature request drafts a plan first.
- The PR title is `docs: ...`, which doesn't call for a version bump on its own.

Results, 2026-12-28:

- Links: all relative links and anchors in the four Markdown files resolve.
- Ignore rules: `.ai/private/` is ignored and `.ai/plans/` isn't. The `.dockerignore` entry has the same
  form as its neighbours but wasn't tested with an image build, as no container engine was running.
- New sessions (Codex, in throwaway clones): asked for a new query limit, one wrote a High plan, had it
  reviewed by a second session, and stopped for approval with no code changed. Asked to add a missing
  example file, the other treated it as Light and did it.
- Review commands: in a throwaway clone, a change was planted that stopped discarding connections after a
  failed cleanup. Codex and Claude, run with the documented commands, each reported it as a P0. Claude
  got no answer from inside Codex's sandbox (`ENOTFOUND`) and did outside it.
- PR title: `docs: add plan-first workflow with independent review`.

## After adoption

These don't hold up closing this plan.

- Trial the workflow on the GraphQL schema snapshot test, in its own PR. It would normally be Light;
  treat it as Normal so the process is exercised.
- After ten agent-written PRs, including Light ones, check whether the tiers were right, validation was
  recorded, and the overhead is worth it to Ben. Check code review after the first High PR.

## Reviews

- 2026-12-28 — Codex, read-only — plan review, pass 1, file SHA-256 `eec94de5…`, base `967898a` —
  0 P0, 6 P1, 7 P2, 2 P3. Code claims behind the P1s were checked and hold. All accepted except part of
  finding 12: date-based names are rejected above. Main changes: High is now defined by protected
  property and covers refactors, material changes return to review, and validation is its own step.
- 2026-12-28 — Codex, read-only — plan review, pass 2 (changes only), file SHA-256 `f28aa9b8…` — of the
  15 earlier findings, 10 resolved and 5 partly resolved; 2 new P1, 2 new P2. All accepted and fixed: one
  rule for P0/P1 findings, checks rerun after late fixes, how Light work records validation, and
  follow-ups moved to After adoption. These last edits have not been reviewed.
- 2026-12-28 — Codex, read-only — full review, pass 3, file SHA-256 `708ed152…` — not ready. Fixed: the
  vulnerability rule exposed too much detail before a release (P0), "CI must pass" conflicted with
  keeping a security branch local, unrelated vulnerabilities could block a feature, the release steps
  were missing, and Close was wrong for Light and Normal work. Rejected: dropping `PLAN-NNN` numbers,
  and GitHub security advisories, as Ben prefers a gitignored folder.
- 2026-12-28 — Codex, read-only — pass 4 (changes only), file SHA-256 `cb5736b8…` — ready for approval.
  Two P2 wording points fixed since: CI applies to every tier, and exposure lasts until the image is
  published.
- 2026-12-28 — Ben approved the plan in the planning session, file SHA-256 `5b4ead58…`, including the exposure
  window for security fixes.

## Outcome

Shipped as designed. After approval, only wording changed in the design, and `.ai/README.md` gained a
"Running a review" section with the exact commands, because a trial session had to guess them. Follow-ups
are under After adoption and in Scope (excluded).
