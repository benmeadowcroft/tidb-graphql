# Query planning as a seam

The planner is a deliberate seam between GraphQL and SQL. It takes two inputs:

- the GraphQL AST from the incoming request
- the current introspection snapshot

It produces a SQL plan that resolvers execute. Resolvers do not assemble SQL directly.

This separation makes the system easier to reason about. Planning is where you can enforce rules (like indexed filters and order-by constraints) without spreading logic across resolvers. It also keeps query execution focused on correctness and batching rather than on query construction.

Limits on depth, rows and complexity are not part of planning. They apply to a whole operation, and a plan covers one field of it, so they are [checked before anything is planned](middleware-architecture.md#inside-the-graphql-handler).

Connection aggregates use the same planning boundary. The planner builds the scoped rowset for a connection, then aggregate execution summarizes that rowset separately from node pagination. This is why `where` changes aggregate values while cursor and page-size arguments only affect returned nodes. For the generated aggregate fields and type rules, see the [GraphQL schema mapping reference](../reference/graphql-schema.md#aggregate-fields).

If you want to change how SQL is generated, the planner is where you do it.

---
# Related Docs

## Next steps
- [Performance constraints](performance-constraints.md)
- [Resolver batching](resolver-batching.md)

## Reference
- [Configuration reference](../reference/configuration.md)

## Back
- [Explanation home](README.md)
- [Docs home](../README.md)
