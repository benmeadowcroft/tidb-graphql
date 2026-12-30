# Mutate data with typed results

This tutorial walks through create, update, and delete mutations using the typed mutation result unions. The examples use the same schema as the [first schema tutorial](./first-schema.md)

Goal: perform a full object lifecycle — including a nested mutation that creates related rows in one request — and handle mutation outcomes with inline fragments.

## 1) Understand the mutation shape

Mutations return union types, not raw table objects.

For `users`, the root fields look like:

- `createUser(input: CreateUserInput!): CreateUserResult!`
- `updateUser(id: ID!, set: UpdateUserSetInput): UpdateUserResult!`
- `deleteUser(id: ID!): DeleteUserResult!`

Each result can be:
- a success object (`CreateUserSuccess`, `UpdateUserSuccess`, `DeleteUserSuccess`)
- a typed error (`InputValidationError`, `ConflictError`, `ConstraintError`, `PermissionError`, `NotFoundError`, `InternalError`)

Use `__typename` and inline fragments.

## 2) Create a user

```graphql
mutation CreateUser {
  createUser(
    input: {
      fullName: "Casey Doe"
      email: "casey.doe@example.com"
      status: ACTIVE
    }
  ) {
    __typename
    ... on CreateUserSuccess {
      user {
        id
        databaseId
        fullName
        email
        status
      }
    }
    ... on InputValidationError {
      message
      field
    }
    ... on ConflictError {
      message
      conflictingField
    }
    ... on MutationError {
      message
    }
  }
}
```

On success, copy the returned `id` (global Node ID). You will use it for update and delete.

## 3) Create an order with nested line items

The `createOrder` mutation accepts nested `orderItemsCreate` to insert line items in the same transaction. FK references (user, product) can be supplied as an opaque node `id` or via a unique-field lookup — no raw database IDs required.

```graphql
mutation CreateOrder {
  createOrder(
    input: {
      # Reference the owning user by their unique email address.
      userConnect: { byEmail: { email: "casey.doe@example.com" } }
      status: PROCESSING
      total: "59.97"
      # Create line items inline. They are inserted atomically with the order.
      orderItemsCreate: [
        {
          # Reference a product by its SKU instead of a raw foreign key.
          productConnect: { bySku: { sku: "SKU-1001" } }
          quantity: 3
          unitPrice: "19.99"
        }
      ]
    }
  ) {
    __typename
    ... on CreateOrderSuccess {
      order {
        id
        status
        total
        user {
          fullName
          email
        }
        orderItems {
          edges {
            node {
              quantity
              unitPrice
              product {
                sku
                name
              }
            }
          }
        }
      }
    }
    ... on InputValidationError {
      message
      field
    }
    ... on ConstraintError {
      message
    }
    ... on MutationError {
      message
    }
  }
}
```

Key behaviors:
- **`userConnect`** and **`productConnect`** accept either `{ id: "<nodeId>" }` or a unique-index sub-object (e.g., `{ byEmail: { email: "..." } }`, `{ bySku: { sku: "..." } }`). Exactly one strategy must be provided.
- Providing both a raw FK scalar (e.g., `userId`) and the corresponding connect field (e.g., `userConnect`) is an `InputValidationError`.
- All inserts — parent order and every line item — share the same transaction. A failure on any line item rolls back the entire request.
- If a connected record is not found (user, product), the mutation returns `InputValidationError` rather than a database constraint error.

## 4) Update the user

```graphql
mutation UpdateUser($id: ID!) {
  updateUser(id: $id, set: { status: INACTIVE }) {
    __typename
    ... on UpdateUserSuccess {
      user {
        id
        databaseId
        fullName
        email
        status
      }
    }
    ... on InputValidationError {
      message
      field
    }
    ... on ConflictError {
      message
      conflictingField
    }
    ... on MutationError {
      message
    }
  }
}
```

Important behavior:
- `UpdateUserSuccess` can return `user: null` when the row is not found.
- Not-found on update is modeled as a success result with a null entity.

## 5) Delete the user

```graphql
mutation DeleteUser($id: ID!) {
  deleteUser(id: $id) {
    __typename
    ... on DeleteUserSuccess {
      id
      databaseId
    }
    ... on NotFoundError {
      message
    }
    ... on MutationError {
      message
    }
  }
}
```

Important behavior:
- Delete not-found returns `NotFoundError`.
- Delete success returns the deleted row identity (`id` plus primary key fields).

## 6) Recommended client handling pattern

Use this sequence in clients:

1. Check that the response is complete and is GraphQL JSON. A proxy can send an error of its own.
2. Check `errors`. If it is there, `data` is `null` or missing.
3. Read `__typename`.
4. Handle the explicit success type for that mutation.
5. Handle specific error types you care about (`ConflictError`, `InputValidationError`, etc.).
6. Keep a fallback on `MutationError { message }` for future error types.

This gives exhaustive, type-safe handling while keeping expected mutation failures in the GraphQL `data` payload.

If you send several mutations in one request, they are saved together or not at all. When one fails, the others return `InternalError` with a message that says nothing was saved. `NotFoundError` doesn't count as a failure here.

Before sending a request again, check that this can't repeat a change:

- After a typed error other than `NotFoundError`, or `errors` from this server, nothing was saved.
- The exception is the code `COMMIT_OUTCOME_UNKNOWN` in `errors[0].extensions.code`. The change may have been saved.
- The same is true if there was no complete response, or it came from a proxy. See [Responses to mutations](../reference/endpoints.md#responses-to-mutations) for what to do then.

---
# Related Docs

## Next steps
- [Query with filters and unique keys](query-basics.md)
- [Vector search with embeddings](vector-search.md)

## Explanation
- [Mutation result design and rationale](../explanation/mutation-design.md)

## Reference
- [What each response to a mutation means](../reference/endpoints.md#responses-to-mutations)
- [GraphQL schema mapping](../reference/graphql-schema.md)
- [Configuration reference](../reference/configuration.md)

## Back
- [Tutorials home](README.md)
- [Docs home](../README.md)
