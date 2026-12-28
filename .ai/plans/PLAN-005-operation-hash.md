# PLAN-005: Compute the operation hash from lexer tokens

Status: Complete
Owner: Claude
Risk: High (resource limits)
Last updated: 2026-12-28 (UTC)

## Objective

The time taken to compute `graphql.operation.hash` grows in proportion to the size of the query document.
What clients see doesn't change.

## Scope

- Included: `internal/gqlrequest/hash.go` and its caller in `analysis.go`, their tests, and the hash's entry in
  `docs/reference/observability.md`.
- Excluded: query limits (PLAN-004), body size, and the rest of request analysis, which already grows in
  proportion to the document.

This ships before PLAN-004 and doesn't depend on it.

## Design

The hash identifies an operation in logs and traces. Nothing else reads it. Today it is made by printing the
selected operation and its fragments back to text with graphql-go's printer, then hashing the text.

Instead, read the document once with graphql-go's lexer and hash its tokens:

1. In that single pass, record which tokens belong to each definition. Tokens and definitions are both in
   source order, and the parser already records where each definition starts and ends, so one step forward
   through both is enough. No token is read again for each fragment.
2. Hash the selected operation's tokens, then those of each fragment it uses, in the order the operation first
   reaches them. This replaces sorting by name, so there is no sort and the total work is proportional to the
   document.
3. Each token contributes its kind, length and value, and each definition ends with a marker, so different
   documents can't run together into the same input. Plain and block strings count as the same kind, using
   their decoded value.

These properties stay the same:

- Whitespace, commas, comments and the order fragments are defined in don't change the hash, as long as graphql-go
  parses the same operation.
- Unused fragments and other operations in the document don't change it.
- `{ ... }` and `query { ... }` give the same hash. Only the first token of an operation is skipped, and only
  when it is `query` directly followed by `{`. Fields and operations named `query` are unaffected.
- A string written plainly or as a block string gives the same hash when the value is the same.
- Changing a name, alias, argument, value, directive or used fragment changes it.
- It is still a SHA-256 hex string, and the attribute and log field keep their names.

One behaviour is corrected. An operation that uses an undefined fragment, directly or through another
fragment, never gets a hash. Today it gets one if the document defines no fragments at all. Such an operation
is invalid either way.

Every hash value changes once, on upgrade, so saved searches or dashboards that filter on a specific value need
updating. The docs entry and the PR description will say so.

`Analysis.CanonicalOperation`, the printed text, is removed. Only `analysis.go` uses it.

**Release.** Title: `fix: reduce request overhead for large queries`. It breaks no client, so it can go out as a
patch. Ben chose this title, and to start the release by hand after merging, on 2026-12-28.

## Rejected options

- **Skip the hash for large documents.** Large operations are the ones worth identifying, and it leaves a
  threshold to tune.
- **Walk the syntax tree and write our own canonical text.** Also proportional, and it would be about 100 lines
  covering every node type, where a missed one would silently weaken the hash.
- **Hash the raw request text.** Formatting, comments and unrelated operations would change the result.
- **Fix graphql-go's printer.** Worth reporting upstream, but it would leave this waiting on their release.

## Steps

1. Record a baseline for the current implementation, kept outside the repository until release.
2. Add tests for the properties above.
3. Replace the implementation and remove `CanonicalOperation`.
4. Add the benchmarks and the scaling test, and compare with the baseline.
5. Update the docs.

## Validation

- The property tests pass, including escaped, block and non-ASCII strings, a block string with escaped triple
  quotes (the lexer can modify its input there, so the hash gets its own copy of the document), variables with defaults, directives,
  fields and operations named `query`, fragments defined in any order, and undefined fragments used directly
  and through another fragment.
- A benchmark of the hash alone, on documents parsed beforehand, covers wide, nested, fragment-heavy and
  list-argument documents of about 10 KB and 100 KB. The larger takes at most 20 times as long, using the best
  of five runs. Every document must be analysed without error and give a hash, or the check fails.
- As supporting evidence, analysing each 100 KB document from start to finish takes under 50 ms locally.
- The scaling check also runs as an ordinary test in CI, on the hash alone.
- Existing `internal/gqlrequest`, `internal/middleware` and `internal/observability` tests pass.
- `just fmt tidy vet lint test-race` and the integration suite pass, with no dependency change.

## Reviews

- 2026-12-28, Codex, read-only, plan review pass 1, file SHA-256 `3428b6c0…`, base `f0cd45e`: changes
  requested. Six findings, all checked and accepted. P1: fragment ordering and token lookup weren't shown to be
  proportional, `query` could be skipped where it is a field name, and the timing checks didn't isolate the
  hash. P2: undefined fragments were described wrongly, plain and block strings would have hashed
  differently, and the baseline should stay out of the repository.
- 2026-12-28, Codex, read-only, pass 2 (changes only), file SHA-256 `6404f6a5…`, base `f0cd45e`: ready for
  approval. All six resolved. One note for implementation, on block strings, added to Validation since.
- 2026-12-28, Ben approved the plan in the Claude Code session, file SHA-256 `086fcdb9…`, base `f0cd45e`.
- 2026-12-28, Codex, read-only, code review of `f0cd45e..3e27178`: changes requested, with no defect found in the
  hash. All three findings fixed. P1: a code comment said more than it needed to. P2: the docs promised that no
  comment changes the hash, but graphql-go misreads a name directly after a non-ASCII comment, so the hash
  follows what it parsed. P3: a comment overstated the memory saving.
- 2026-12-28, Codex, read-only, code review of the changes since, `3e27178..db23a1e` (amended before any push):
  ready to merge. One P3, not taken: a test compares field counts to tell whether two queries parsed the same,
  which a future graphql-go could defeat. The test would then fail, not pass wrongly, and prompt a look.

## Outcome

Implemented and code reviewed on 2026-12-28. GitHub Releases shows which version includes it.

Passed locally, on an Apple silicon Mac with Go 1.26.12:

- Property, scaling and existing tests, and `just fmt tidy vet test-race` across all packages, with no dependency
  change. The scaling test passed 30 times in a row, and 10 more with the race detector.
- Benchmarks, in milliseconds:

| Document | Hash, 10 KB | Hash, 100 KB | Full analysis, 100 KB |
|---|---|---|---|
| Wide | 0.10 | 1.1 | 3.3 |
| Nested | 0.24 | 1.4 | 6.1 |
| Fragments | 0.17 | 1.4 | 4.3 |
| List argument | 0.17 | 1.8 | 5.5 |

- The integration suite against a temporary standalone TiDB v8.5.5, the version CI uses: 111 passed, and only the
  8 `@asOf` tests skipped, as in CI. This change doesn't affect historical reads.
- `golangci-lint` v2.15.0, the version CI uses: no issues.

Differences from the plan:

- Each definition is hashed as it is read, and those hashes are combined in the order of use. Keeping every token
  first, as planned, used enough memory on large documents to fail the scaling check. The properties are the same.
- `Analysis.CanonicalizeErr` is now `HashError`, since nothing is canonicalised to text any more.
