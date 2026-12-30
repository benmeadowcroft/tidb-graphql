# Middleware architecture

Middleware is where we enforce cross-cutting behavior that should be consistent for every request. It sits between the HTTP server and the GraphQL handler so that auth, rate limiting, logging, and instrumentation are applied in a predictable order.

## What lives in middleware

- **OIDC/JWKS auth**: validate JWTs for `/graphql` and admin endpoints.
- **DB role activation**: map a JWT claim to `SET ROLE` on the database.
- **Rate limiting**: guardrail against overload or accidental abuse.
- **CORS**: explicit, opt-in browser access.
- **Logging**: consistent request logging with context.

## GraphQL chain order

For `/graphql`, the middleware stack is ordered as:

`logging -> OIDC auth -> DB role -> graphql handler`

## Inside the GraphQL handler

The handler takes each request through these steps, in a fixed order. A step that fails ends the request, so nothing later runs.

1. Choose the schema snapshot for the role. The whole request uses it, even if the schema refreshes meanwhile.
2. Check the method, then decode the request, up to the body size limit.
3. Check the length and nesting of the query text.
4. Parse the query, count its selections and check the length of its aliases.
5. Pick the operation to run and check its `@asOf`.
6. Validate the query against the schema.
7. Work out how much the operation could return, and check it against the limits.
8. For a mutation, check that it was sent by a `POST` in the right format, then start a transaction.
9. Check the values of the variables, then run the operation, batching related rows.
10. For a mutation, commit the transaction if at least one mutation ran and everything worked. Otherwise roll it back.
11. Send the response.

The request's [time limit](../reference/endpoints.md#time-limit) starts after step 2. Steps 8 to 10 check it, but once a commit has started, only the commit decides the answer.

A browser that asks for a page gets one after step 1. The URL is still read and the text of its query checked, but the query is only filled in, not run.

The step that fails decides the HTTP status. Only a request that gets as far as running its operation has the status 200 and `data`. The exception is a cancelled request, which can have `"data": null` whether or not it ran. One function writes every response, so the two always agree. See [HTTP endpoints](../reference/endpoints.md#responses).

A mutation's response is sent last so that it can't say something was saved when it wasn't. If a mutation that worked is undone, the operation runs again after step 10 to build the response, without using the database. See [Mutation result design](mutation-design.md#one-transaction-for-each-request).

Tracing covers steps 2 to 11, so it includes refused requests, but not pages or requests with no schema to use. The GraphQL metrics are the same, but count only `POST` requests. These steps are in one handler and not separate middleware so that the query that was checked is always the one that runs.

## Design choices

- Middleware keeps policy separate from business logic in resolvers.
- Authentication is centralized, but admin endpoint auth mode can differ from GraphQL when OIDC is disabled (shared admin token).
- Role mapping is explicit so database permissions remain the source of truth.
- DB role activation requires OIDC to be enabled so requests carry a validated JWT.

## Practical implication

By keeping these concerns in middleware, the resolver layer stays focused on data shape and query planning, and the system stays easier to reason about.

---
# Related Docs

## Next steps
- [Configure OIDC/JWKS auth](../how-to/oidc-jwks-auth.md)
- [DB user for roles](../how-to/db-user-for-roles.md)

## Reference
- [Auth reference](../reference/auth.md)

## Further reading
- [Auth architecture](auth-architecture.md)

## Back
- [Explanation home](README.md)
- [Docs home](../README.md)
