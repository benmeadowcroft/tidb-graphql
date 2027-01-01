# Resolver batching to avoid N+1

TiDB GraphQL resolves nested relationship fields with request-scoped batching to avoid N+1 query patterns. The goal is simple: keep GraphQL query shapes expressive while keeping database round trips bounded and predictable.

## Why batching exists

Generated GraphQL schemas expose many nested relationship paths (connections and aggregates). Without batching, a query that returns `N` parent rows and asks for a nested relationship can trigger `N` extra SQL statements for that nested field.

Batching keeps API semantics the same, but changes execution from:

- `1 + N` relationship queries (per-parent),

to:

- `1 + K` relationship queries, where `K` is usually small and bounded by chunking.

## Request-scoped batching model

Batching state is attached once per GraphQL request using `resolver.NewBatchingContext(...)` (in the server request path), then reused by relationship resolvers in that request.

Core flow:

1. A parent resolver loads rows.
2. `seedBatchRows(...)` stamps each row with an internal parent key and stores rows in the request batch state.
3. Child relationship resolver calls its `tryBatch*` helper.
4. Helper gathers all relevant parent keys, builds a batched SQL plan, executes it, and groups results by the input position returned by TiDB.
5. The batch's result is kept in request state, and sibling resolver calls read it from there.
6. For connections, every row the batch returned, for all parents, becomes one group, so the next level down is fetched for all of them together.

```mermaid
flowchart LR
  A["GraphQL request"] --> B["resolver.NewBatchingContext"]
  B --> C["Parent resolver fetches rows"]
  C --> D["seedBatchRows stores request parent key"]
  D --> E["Child resolver calls tryBatch* helper"]
  E --> F["Planner builds batch SQL"]
  F --> G["Map positions to input keys"]
  G --> H["For connections, make one group of every returned row"]
  H --> I["Keep the result in batch state"]
  I --> J["Return per-parent rows"]
  J --> E
```

## Batch identity and results

A batch is named by everything that decides what it returns: the group of parents it is for, the relationship's field name, the arguments, the selected columns and the `@asOf` time. Two fields share a batch only if all of these match, so two links to the same table (such as `author` and `editor`) never share one.

The rows a connection batch returns form a single group named after that batch, which keeps the number of statements down in deep queries. For example, users of companies of regions need three statements, however many regions and companies there are (up to the chunk size below). The extra row fetched to compute `hasNextPage` is not part of the group. The rows of many-to-one fields, vector search results and cursor pages form groups too. Two root fields always start separate groups.

A batch has one result for the whole request. If any of its statements fails, nothing it fetched is used, and every field that needed it reports the error with its own path. It is not run again until the next request.

## Resolver matrix

| Relationship shape | Resolver function | Batch helper | Batched when | Planner SQL strategy | Fallback |
| --- | --- | --- | --- | --- | --- |
| Many-to-one (object) | `makeManyToOneResolver` | `tryBatchManyToOne` | Parent rows available in batch state | `PlanManyToOneBatch`: join the target to the input keys and return their positions | Per-parent `PlanQuery(...IsManyToOne)` |
| One-to-many (connection) | `makeOneToManyConnectionResolver` | `tryBatchOneToManyConnection` | **First or last page** (`after` and `before` absent) and parent rows available | `PlanOneToManyConnectionBatch` fetches one row more than the page per parent; totals are read per chunk | Per-parent `PlanOneToManyConnection` (used for cursor pages) |
| Many-to-many (connection) | `makeManyToManyConnectionResolver` | `tryBatchManyToManyConnection` | **First or last page** (`after` and `before` absent) and parent rows available | `PlanManyToManyConnectionBatch` fetches one row more than the page per parent; totals are read per chunk | Per-parent `PlanManyToManyConnection` (used for cursor pages) |
| Edge-list (connection) | `makeEdgeListConnectionResolver` | `tryBatchEdgeListConnection` | **First or last page** (`after` and `before` absent) and parent rows available | `PlanEdgeListConnectionBatch` fetches one row more than the page per parent; totals are read per chunk | Per-parent `PlanEdgeListConnection` (used for cursor pages) |

## Batch strategies by resolver category

### Connection relationships

Each distinct non-null input tuple gets a position within its chunk. The query joins the lookup table to a derived table of positions and bound keys. TiDB compares the keys using its own comparison rules. An empty first branch supplies the lookup column's collation. Integer and decimal inputs use explicit casts to keep adjacent large values distinct.

For example, a child stored with `ANN` can match parent `ann` under a case-insensitive collation. If two spellings both match one target, each position gets its own result. The resolver removes the position before caching. An invalid position fails the entire batch.

- `tryBatchManyToOne` returns a single related row per matching input.
- First and last pages (`first` or `last` without a cursor) are batched by `tryBatchOneToManyConnection`, `tryBatchManyToManyConnection`, and `tryBatchEdgeListConnection`.
- Cursor pages (`after` or `before` present) intentionally fall back to per-parent seek queries for correctness and manageable SQL complexity.
- Batched connection data plans fetch one row more than the page per parent, to see whether there is another page, and then drop it. A last page is read in the reversed order and turned round.
- `totalCount` and `aggregate` are lazy. When the first parent asks, `PlanBatchTotals` or `PlanManyToManyBatchTotals` reads them for its whole chunk, grouped by position. `totalCount` and each `aggregate` with other columns take one statement. A parent without matching rows isn't in the result of the batch, so its counts are 0 and the rest is null without a statement.
- The page, order, filter and columns of a list are prepared once for a group of parents, not for each parent.

## Fallback and skip conditions

Batch helpers return `ok=false` when batching is not possible and let resolvers transparently fall back to per-parent execution.

Common skip reasons:

- no batching context in request (`no_batch_state`)
- missing parent scope key (`missing_parent_key`)
- missing seeded parent rows (`missing_parent_rows`)
- planner preconditions not met (for example, required primary key missing for a windowed batch plan)
- connection cursor requests (`after`/`before`) on connection resolvers

Fallback changes round-trip count, not response correctness. The [statement limit](../reference/endpoints.md#statement-limit) bounds it.

## Performance mechanics

- Parent key lists are chunked by `batchChunkSize` (currently `1000`) to bound the number of input rows in each join. Chunks are smaller if the keys and the filter together need more than the 65,535 parameters that TiDB accepts.
- Query-count intuition:
  - without batching: `users(first: 100)` + nested relationship can trigger ~100 child queries.
  - with batching: the same nested field triggers one query per chunk of distinct parent values (often 1). Fields with different arguments or columns need their own.
  - `totalCount` and `aggregate` add one query per chunk each.
- Batching reduces SQL round trips; it does not reduce returned data volume by itself.

## Observability

Batch behavior is instrumented with GraphQL metrics:

- `graphql.batch.cache_hits`
- `graphql.batch.cache_misses`
- `graphql.batch.parent_count`
- `graphql.batch.result_rows`
- `graphql.batch.queries_saved`
- `graphql.batch.skipped`

Metrics include `relation_type` labels (for example `one_to_many`, `many_to_one`, `many_to_many`, `edge_list`) and skip reasons for `graphql.batch.skipped`. Rising skip counts usually mean a query shape is bypassing batching (or batching context is missing).

## Known limits and future work

- Cursor pages still execute per-parent seek plans.
- There is still duplication across connection batch helpers. A future improvement is a shared connection batch engine with relationship-specific planner hooks.

---
# Related Docs

## Next steps
- [Performance constraints](performance-constraints.md)
- [Query planning](query-planning.md)

## Reference
- [Configuration reference](../reference/configuration.md)
- [GraphQL schema mapping](../reference/graphql-schema.md#aggregate-fields)

## Back
- [Explanation home](README.md)
- [Docs home](../README.md)
