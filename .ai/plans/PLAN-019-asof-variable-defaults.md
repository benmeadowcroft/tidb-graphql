# PLAN-019: Honour variable defaults in `@asOf`

Status: Complete
Owner: Codex
Risk: High (GraphQL behaviour and historical reads)
Last updated: 2026-12-31 (UTC)

## Objective

A client can omit `$s` in `query($s: Int = -5) { users @asOf(offsetSeconds: $s) { totalCount } }`.
It reads the same snapshot as an explicit −5 at the same request time. The same rule applies
to `time` with a valid DateTime default in schemas exposing that scalar.

## Scope

- Fix early validation of the selected operation. Keep explicit values, including null, authoritative.
  Keep root-only placement, exactly one argument, time bounds, error precedence and request limits.
- Leave schema construction (including missing DateTime types), execution, SQL, snapshot sessions,
  costs, logging, hashes and CI unchanged. No changes to unrelated variable defaults.
- Proposed PR title `fix: honour variable defaults in @asOf`.

## Evidence and design

On `b441959`, a temporary HTTP test with a fake database returned 422 and zero reads for omitted
Int and DateTime variables with valid defaults. Explicit overrides returned 200. Running the parsed
operation directly through the executor produced the expected snapshot for each omitted value.
The DateTime probe used a schema with a datetime column. Direct execution also accepted
`-2147483649` on this machine, so the early signed 32-bit range check matters.

1. Keep `AnalyzeEnvelope`'s exact JSON decoding. In `internal/asof.ValidateOperation`, prepare a
   validation-only variable map from the selected operation's definitions once before walking
   fields and fragments. Copy supplied entries only when adding the first missing scalar default.
   Never mutate the input map, envelope or AST. A present key, even null, blocks substitution.
2. For missing variables, accept only integer and string literal defaults for their corresponding
   nullable named Int and DateTime declarations. Do not unwrap lists or non-null types.
   Preserve integer token text as `json.Number` so existing checks
   enforce signed 32-bit bounds. Keep strings intact for the DateTime parser. Unsupported forms
   stay unresolved. Leave GraphQL type and variable validation in place. Never resolve a default
   from another variable or operation.
3. Reuse the existing directive checks and request validation time. The executor still receives
   the original variables and applies defaults itself. Verify the snapshot seen by the database,
   including a repeated field with equivalent defaulted and explicit times.

## Rejected options

- Injecting defaults into the execution variables would also affect unrelated arguments and coercion.
- Deferring the check to execution would change refusal timing and could allow earlier database work.

## Steps and validation

1. Before production edits, add failing request and handler tests for both arguments. Cover GET
   and POST. Require HTTP 200 and the expected snapshot for valid defaults when `variables` is
   absent, null, empty or contains only other keys. A supplied value overrides even a well-typed
   default that violates an `@asOf` bound. An explicit null such as `{"variables":{"s":null}}`
   must fail early even though graphql-go can apply a default to null during execution.
   - Resolve a named fragment from the selected operation. With two operations declaring the
     same variable name, a default on the unselected one must never satisfy the selected one.
   - Reject duplicate definitions, defaults on non-null declarations, list variables, invalid
     literals, future timestamps and fractional JSON syntax such as `-1.0`. Check 422 and zero
     reads for all rejected requests.
   - At validation, accept zero and `-2147483648`. For 5 and `2147483647` expect the non-positive
     offset error. For either adjacent out-of-range integer expect the Int type error.
2. Implement the validation change. In one request compare two aliases using a default and a
   literal of −5. Assert both database snapshots equal the request's validation time minus five
   seconds. Also check repeated field agreement. Keep existing response fixtures.
3. Add a full-stack regression using the historical fixture's timestamp as a DateTime default.
   Verify a deleted row is visible only in the historical result. Document omission and null in
   [the schema reference](../../docs/reference/graphql-schema.md#reading-data-at-an-earlier-time).
4. Run `just fmt tidy vet lint`, `just test-race`, `just test-integration-local` (only historical
   skips) and `just test-integration-local-full` (no skips). Require independent code review before merge.

## Reviews

2026-12-30 (Pacific), Claude Code, read-only plan review of SHA-256 `00ea4701f56c`
against `b441959`. No P0 or P1 findings. Claude accepted the design.

- P2 — Added negative tests for non-null and list declarations. Rejected unwrapping non-null
  types. graphql-go v0.8.1's `DefaultValuesOfCorrectTypeRule` rejects their defaults. HTTP probes
  confirmed 422 even with valid overrides for both `Int!` and `DateTime!`.
- P2 — Pinned explicit null rejection separately from a null variables object in tests and docs.
- P2 — Added operation isolation, named fragment and duplicate definition cases.
- P3 — Retained copy-on-first-default to avoid copying supplied variables on requests that
  need no defaults, while leaving the caller's map untouched.
- P3 — Added a same-request comparison against a literal at the same validation time.
- P3 — Distinguished positive offsets from integers outside the GraphQL range.

Ben approved in Codex chat on 2026-12-30 (Pacific), SHA-256
`d3c76c083ad820e4bdf112416889e66a3cff3e60109188f11b7168f80d825db1`.

2026-12-30 (Pacific), independent Codex code review of `b441959...527527a`. Used a fresh
session because Claude's authorization covered plan review and separate approval to share
the implementation was pending. No P0, P1 or P2 findings. Fixed the P3 by qualifying the
reference example for schemas that expose DateTime.

2026-12-30 (Pacific), Claude Code, read-only code review of `b441959...54e0e64` after
authorization. Approved with no P0, P1 or P2 findings. Retained the current tests after
checking both P3 observations. The handler subtests run sequentially and the integration
fixture formats its own UTC RFC3339Nano timestamp, which needs no special escaping.
The third P3 concerned completion status. Local work is complete and remote CI is pending.
One correction to the review: the last eligible duplicate default overwrites the first
during early validation. Duplicate declarations still return 422 with zero reads.

## Outcome

B4 implemented locally on `fix/asof-variable-defaults`. The new request and handler tests
reproduced the failure before the fix. Formatting, tidy, vet, lint and race checks passed.
TiDB v8.5.5 standalone passed 135 tests with the 10 expected historical skips. The full
TiKV/PD stack passed all 145 without skips, including the deleted-row comparison in
`TestAsOfHistoricalRootQuery`. Remote CI and release remain pending.
