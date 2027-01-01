# Performance constraints as safety rails

The API is intentionally constrained. These constraints are not about limiting features, they are about keeping query performance somewhat predictable.

Some examples:
- WHERE clauses must use indexed columns.
- A query can only ask for so much: its depth, the rows it could return and the fields on them are all limited.
- A request can only run so many SQL statements.

The limits on what a query asks for are worked out from the whole operation before it runs, using the page size of each list, so a query costs the same however much data there is. They assume every list is full, so the real result is often much smaller. They are on by default and [can be changed](../reference/endpoints.md#operation-limits).

They don't say how much work the database does. Most nested fields are read [for many parents at once](resolver-batching.md), but cursor pages in a nested list, aliases and mutations run statements of their own. The [statement limit](../reference/endpoints.md#statement-limit) covers those while the request runs.

These guardrails keep requests within a reasonable execution envelope, which matters when the GraphQL schema is auto-generated and you cannot audit every query shape ahead of time.

Indexes are also the lever you have to shape the generated schema. If you add or change indexes, you are effectively telling the system which filters and orderings are safe to expose. If you want `orderBy` on a field, make it an indexed field. If you do not want it, remove the index.

For a large table, end the index of a column that you sort by with the primary key columns, such as `KEY (created_at, id)`. Put several key columns in the order in which the table declares its columns, which can differ from the order in the key. The server adds the key columns to every `orderBy`, and TiDB can then read a page from the index, in ascending and descending order. Without them, TiDB can read and sort the whole table for each page. An index on `created_at` alone is enough if it isn't unique and the primary key is clustered and a single signed integer column. If the data needs a unique index on the column, keep it and add the other one. With both `ASC` and `DESC` in one `orderBy`, TiDB usually has to sort.

If you need to change the constraints, do it knowingly and measure the impact.

---
# Related Docs

## Next steps
- [Query basics](../tutorials/query-basics.md)
- [Ops guardrails](../tutorials/ops-guardrails.md)

## Reference
- [Configuration reference](../reference/configuration.md)

## Back
- [Explanation home](README.md)
- [Docs home](../README.md)
