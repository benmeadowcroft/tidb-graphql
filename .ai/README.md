# Planning and review

How coding agents plan and review changes in this repository. Plans live in [`plans/`](plans/). Ben is
the maintainer. The reasons behind this process are in
[PLAN-001](plans/PLAN-001-planning-workflow.md).

In short: pick a tier, write a plan, have a different agent review it, get Ben's approval, then
implement. Light changes skip all of that.

## Who it covers

Changes written by coding agents. Bot PRs (Dependabot, Go toolchain, release-please) keep the policy
in [CONTRIBUTING.md](../CONTRIBUTING.md). For an outside contribution, an agent reviewing it uses the
High code review brief when a protected property is involved, but doesn't ask for a plan.

## Tiers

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

## Lifecycle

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
   reason. Ben settles disagreements. If a plan reviewer would choose a different design, the owner asks Ben
   which to use before fixing any findings. The same rule covers plan and code reviews: every valid P0 and P1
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

## Plan rules

- Aim for about one page. Link to evidence instead of pasting it.
- Order first anything that is only valid beforehand: performance baselines, pass criteria, and tests
  that reproduce a bug.
- Record rejected options with the reason.
- Use separate issue files only when a plan has threads that can be picked up independently.
- Plans are public once pushed. Never include credentials or private hostnames.

## Vulnerabilities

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

## Template

```md
# PLAN-NNN: Short title

Status: Draft | Approved | Complete | Abandoned
Owner: agent or person
Risk: Normal | High (which protected property)
Last updated: YYYY-MM-DD (UTC)

## Objective

What is true when this is done, in a sentence or two.

## Scope

- Included:
- Excluded:

## Design

The approach, and the decisions behind it.

## Rejected options

- Option, and why not.

## Steps

In order, starting with anything that is only valid beforehand.

## Validation

- Check, and the result that counts as a pass. Add the actual results as you go.

## Reviews

- YYYY-MM-DD, reviewer, plan or code review, commit or file hash: significant findings, and whether
  each was fixed or rejected and why.
- YYYY-MM-DD, Ben approved commit or file hash, and where.

## Outcome

What shipped, what didn't, and any follow-up.
```

## Running a review

Write a brief containing the original request, the path to the plan, the commit or file hash, and an
instruction to follow the Reviewer brief in `.ai/README.md`. Quote the request in Ben's own words, because a
paraphrase can turn a suggestion into a requirement. Leave out your own reasoning. Keep briefs
and raw reviews outside the repository, or in `.ai/private/` for a vulnerability. In these commands,
`$R` is that folder. Run them from the repository root.

For a full plan review, put this between the request and the path to the plan, so that it is read first:

```md
Before opening the plan, read the original request and inspect the relevant existing code. Note the simplest
design you would independently propose.

Decisions Ben has already made: list them, or "none".
```

Claude asks Codex:

```sh
codex exec --sandbox read-only --ephemeral -C "$PWD" -o "$R/review.md" - < "$R/brief.md"
```

Codex asks Claude:

```sh
claude -p --tools "Read,Grep,Glob" --no-session-persistence < "$R/brief.md" > "$R/review.md"
```

- Codex's sandbox blocks network access by default, so Claude can't answer from inside it. Ask Ben to
  approve running the command outside the sandbox before falling back to a second Codex session.
- With those tools Claude can't run Git or compute a hash. For a code review, add the diff to the brief:
  `git diff <base>...<head> >> "$R/brief.md"`.
- For a repeat pass, include the earlier version and its findings, and ask only about the changes.

## Reviewer brief

For a full plan review, start with the design:

> Treat solutions suggested in the request as options, not requirements. Name the strongest alternative to the
> plan's most complex decision, what it improves and what it gives up, and say which you would choose. Skip
> decisions Ben has already made. Then continue with the checklist.

For every review:

- Review only. Don't edit files.
- State the commit or file hash reviewed.
- Check the factual claims against the code.
- For each finding give severity, file and line, and a concrete failure scenario. Most severe first.
  P0 is a serious defect or a wrong approach, P1 should be fixed before moving on, P2 is worth fixing,
  P3 is minor.
- For each fix you suggest, say what it costs and whether accepting the risk is reasonable.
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
    so historical-read changes need a recorded run of `just test-integration-local-full`, or another
    run with `-count=1` in which they passed and did not skip.
  - Are the reference docs and example config updated?
