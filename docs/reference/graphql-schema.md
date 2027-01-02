# GraphQL schema mapping

This section describes how the GraphQL schema is derived from the TiDB schema.

## Naming conventions

- Tables become GraphQL types using PascalCase.
  - `order_items` -> `OrderItems`
- Columns become fields using camelCase.
  - `created_at` -> `createdAt`
- Pluralization and singularization use the [Inflection library](https://github.com/jinzhu/inflection), with optional overrides from [naming config](./configuration.md#naming).
- Relationship field name collisions get suffixes: many-to-one uses `Ref`, all others use `Rel`.

## Root query fields

For each table `users`:

- Collection query: `users(first, after, last, before, where, orderBy, orderByPolicy)` returns `UserConnection`.
- Primary key lookup: `user(id: ID!)` returns `User` (global Node ID).
- Primary key raw lookup: `user_by_databaseId(databaseId: BigInt!)` returns `User` (name depends on PK column).
- Unique index lookups: `user_by_email(email: String!)` returns `User`. Composite unique keys are `user_by_colA_colB(...)`.
- Vector search connections (when enabled and available): `searchUsersByEmbeddingVector(vector, metric, where, first, after)` returns `UserEmbeddingVectorConnection`.

Notes:
- `orderBy` uses clause-list syntax, for example:
  - `orderBy: [{ createdAt: DESC }, { databaseId: ASC }]`
- `orderByPolicy` controls prefix validation (`INDEX_PREFIX_ONLY` default, `ALLOW_NON_PREFIX` to relax prefix checks for exposed indexed fields).
- Primary key columns that you don't name are added to `orderBy` for stable pagination, as `DESC` if every clause is `DESC` and as `ASC` otherwise.
- `first` defaults to [`server.graphql_default_limit`](./configuration.md#server) (default `100`) when omitted.
- `first` and `last` are capped at `100`.

### Vector search results

A vector search returns the rows with the smallest distance first, and leaves out the rows that have no usable distance:

- Rows without a vector.
- With `COSINE`, rows whose vector is all zeros. `COSINE` compares directions, and such a vector has none. For the same reason, a `COSINE`
  search for an all-zero `vector` finds nothing. Use `L2` to find all-zero vectors.
- Rows with values so large that the distance can't be computed or is infinite.

Declare the column with a dimension, such as `VECTOR(768)`.

For exact results, ask for all the rows you need in one page with a larger `first`, up to
[`server.search.vector_max_top_k`](./configuration.md#server) (default `100`), rather than paging with `after`.

## Reading data at an earlier time

`@asOf` on a root query field reads the field, and everything inside it, as the data was at an earlier time. Give it
either `time` or `offsetSeconds`:

```graphql
{
  now: users { totalCount }
  lastHour: users @asOf(offsetSeconds: -3600) { totalCount }
}
```

- You can declare a default for an `offsetSeconds` variable, or for a `time` variable if the schema
  exposes `DateTime`. For example, with `query($s: Int = -5)` and
  `@asOf(offsetSeconds: $s)`, omitting `s` reads five seconds before the request's validation time.
  Supplying `s` overrides the default. An explicit `{"variables":{"s":null}}` is rejected.
- It's only allowed on root query fields, including `node` and [namespaces](#root-schema-structure). The time can't be
  in the future, and has to be within TiDB's garbage collection period.
- Fields in one query can use different times if each has its own alias.
- A field that is selected more than once under one name, directly or through fragments, must use the same time in
  each copy. Otherwise that field returns an error. For a namespace, which can't be null, the whole response then has
  no data.

## Root mutation fields

For each table `users`:

- Create: `createUser(input: CreateUserInput!): CreateUserResult!`
- Update: `updateUser(id: ID!, set: UpdateUserSetInput): UpdateUserResult!`
- Delete: `deleteUser(id: ID!): DeleteUserResult!`

Notes:
- Mutations are not generated for views.
- Update/delete require the global Node `id: ID!`.
- Mutations return per-operation union types with success and typed error members.
- Success payloads are wrapped (`CreateXxxSuccess`, `UpdateXxxSuccess`, `DeleteXxxSuccess`).
- Errors are returned in `data` as union members (for example `InputValidationError`, `ConflictError`, `ConstraintError`, `PermissionError`, `NotFoundError`, `InternalError`), not as top-level GraphQL execution errors.
- All mutation error types implement the shared `MutationError` interface, so clients can use `... on MutationError { message }` as a forward-compatible fallback.

## Node interface and global IDs

Tables with primary keys implement the `Node` interface and expose an opaque `id: ID!` field.

The schema includes a `node(id: ID!): Node` query that resolves any object by its global ID.

Primary key columns named `id` are renamed to `databaseId` in the GraphQL schema to avoid
conflict with the Node `id` field.

### Keys with a `FLOAT` or `DOUBLE`

A floating-point number doesn't identify a row reliably, so a key that has a `FLOAT` or `DOUBLE` column isn't used. `REAL` is one too.

- **Primary key:** the table counts as one without a primary key. What that leaves out, and what stays, is the same as for [keys with hidden columns](schema-filters.md#keys-with-hidden-columns).
- **Unique index:** there is no lookup by it, and no connecting through it.
- **Foreign key:** its relationships are left out. A create then needs the values of its required columns, unless another connect can fill them in.

You can still read, write, filter, aggregate and sort by these columns as far as their table allows it. The server logs a warning for each key that it doesn't use for this reason.
To use the table in full, give it another primary key, such as an integer, and keep the number as an ordinary column. For exact numbers, use `DECIMAL`.

A key with a `SET` column that has an empty label, such as `SET('', 'a')`, isn't used either. The empty label and no label at all can't be told apart. This also leaves out the relationships of a foreign key that refers to such a column. Both are shown as an empty list, and a mutation that sets only the empty label stores no label.

### ID format

Global IDs are base64-encoded JSON arrays of the form `["TypeName", pk1, pk2, ...]`.
A `tinyint(1)` key shown as `Boolean` is written as `false` for 0, `true` for 1, and its number for any other value.
A `bit` key is written as its number.
A `set` key is written as its labels with commas between them, in the order that the table declares them, such as `a,b`. Arguments of a lookup can have the labels in any order.
A binary key is written as base64, also when it is mapped to `UUID`. A `UUID` key that is stored as text is written exactly as it is stored, so an ID that you build yourself needs the same case and hyphens.

In v0.14.0 and earlier, every `tinyint(1)` key shown as `Boolean`, other than 0, was written as `true`, and `bit` keys were written in a form that couldn't be read back correctly:
- An old ID or cursor that says `true` for another `tinyint(1)` value now means the row with 1. Fetch the row again to get its own ID.
- Old IDs and cursors with a `bit` value are refused. Fetch the rows again, and restart paging from the first page.

IDs with a `UUID` or `year` key didn't work in v0.14.0 and earlier, and cursors lost binary values and fractions of a second:
- An old ID with a `UUID` key that is stored as text is still refused. Fetch the row again.
- After the upgrade, restart paging from the first page if you order by a binary column or a time with a fraction. An old cursor can be refused, or continue from the wrong row.

In v0.14.0 and earlier, an `enum` label that is a number or starts with a space could be shown as another label, and its ID and cursor were those of the other row:
- An old ID with such a label can still find, update or delete the wrong row. It can't be refused, because it is the same as the other row's correct ID. Fetch the rows again before you use their IDs.
- After the upgrade, restart paging from the first page if you order by such a column. An old cursor can repeat or skip rows.

In v0.14.2 and earlier, IDs with a `set` key didn't work, and paging by a `set` column could repeat or skip rows. Old IDs and cursors with a `set` value are refused. Fetch the rows again, and restart paging from the first page.

## Relationships

Foreign keys create relationship fields on both sides:

- Many-to-one: singularized target table name.
  - `orders.user_id` -> `order.user`
- One-to-many: pluralized source table name.
  - `users` -> `user.orders`

Pluralization uses the [Inflection library](https://github.com/jinzhu/inflection) (with naming overrides).

Many-to-one fields remain nullable even when the FK column is NOT NULL, because role-based access can hide the related row.

Relationship fields are generated for one-to-many, many-to-many, and edge-list relationships when the related table has a primary key. They accept `first`, `after`, `last`, `before`, `orderBy`, `orderByPolicy`, and `where` (target table for many-to-many, junction table for edge-list).
For tables without primary keys, these to-many connection fields are not generated.

Every relationship uses the table and columns that its foreign key names, in that order. They don't have to be the primary key.
If several rows have the value that a link refers to, the link belongs to all of them.
If the table isn't in the schema, the relationship is left out.

A foreign key between `enum` or `set` columns should declare the same labels in the same order on both sides. If it doesn't, TiDB checks it by the position of the labels, and relationships compare the text. TiDB can then refuse labels that the other table has, or accept a row whose relationship is null.

Connects and nested creates need a value for every column of the foreign key. If the connected row, or the new row that the others refer to, has null in one of them, the mutation returns an `InputValidationError` and saves nothing.

Composite-key behavior:
- Many-to-many and edge-list relationship planning supports composite PK/FK mappings (multi-column joins and filters).
- Composite one-to-many reverse relationship generation is currently skipped.
- Skipped unsupported composite mappings emit a warning log during schema build/refresh with table, constraint, and column details.

### Connection types

Each connection provides:

- `edges { cursor node { ... } }`
- `nodes { ... }` (GitHub-style shortcut)
- `pageInfo { hasNextPage hasPreviousPage startCursor endCursor }`
- `totalCount` (lazy; filter-aware, cursor-agnostic)
- `aggregate { count, countDistinct, avg, sum, min, max }` (lazy; filter-aware, cursor-agnostic)

Connections support forward (`first`/`after`) and backward (`last`/`before`) pagination and use stable ordering based on indexed columns (default PK ASC).
`pageInfo` uses lightweight semantics: forward mode sets `hasPreviousPage` when `after` is provided; backward mode sets `hasNextPage` when `before` is provided.
For relationship connections, only forward first-page requests (no `after`, `before`, or `last`) are batched across parents to avoid N+1 lookups; cursor/backward pages run per-parent seek queries.
Null sorts before every value: rows with null come first in ascending order and last in descending order.
Paging by a `FLOAT` of 1e15 or more, or 1e-15 or less, ignoring the sign, only works if the value has at most 6 digits. With more, a page can repeat or skip rows.
Paging by a `set` column doesn't work from a value with a label after the 53rd, or if a row has nearly all of 64 labels. The query then gets an error. If the column has an empty label, paging from a value without labels is an error too.
In v0.14.2 and earlier, cursors of a column with nulls or a `FLOAT` could continue from the wrong row. After the upgrade, restart paging from the first page if you order by such a column.
Cursor compatibility note: cursors encode the active `orderBy` columns and per-column directions. Changing `orderBy` invalidates existing cursors.

#### Aggregate fields

Aggregates are exposed on connection types through `Connection.aggregate`; standalone root or relationship aggregate fields are not generated.

The generated aggregate shape depends on the table's columns:

```graphql
aggregate {
  count
  countDistinct {
    status
  }
  avg {
    total
  }
  sum {
    total
  }
  min {
    createdAt
  }
  max {
    createdAt
  }
}
```

- `count: Int!` is always available.
- `avg` and `sum` are generated when the table has numeric columns (`Int`, `BigInt`, `Float`, or `Decimal`), and each selected field returns nullable `Float`.
- `countDistinct`, `min`, and `max` are generated for comparable columns. `JSON` and `Vector` columns are excluded.
- `countDistinct` fields return non-null `Int`.
- `min` and `max` fields preserve the column's GraphQL type.

Aggregate results use the same filtered dataset as the connection. `where` scopes the aggregate, while pagination and cursor arguments (`first`, `after`, `last`, `before`) do not limit the aggregate result.

Root connection example:

```graphql
{
  orders(where: { status: { eq: PAID } }, first: 10) {
    nodes {
      id
      total
    }
    aggregate {
      count
      sum { total }
      avg { total }
      min { createdAt }
      max { createdAt }
    }
  }
}
```

Relationship connection example:

```graphql
{
  user_by_email(email: "ava.smith@example.com") {
    fullName
    orders {
      aggregate {
        count
        sum { total }
      }
    }
  }
}
```

For task-oriented examples, see [Query aggregates](../how-to/query-aggregates.md).

## Type mapping

SQL types are mapped to GraphQL scalars:

- `int`, `serial` -> `Int`
- `bit` -> `Int` (values above 2147483647 can't be shown)
- `bigint` -> `BigInt` (custom scalar, serialized as a string)
- `float`, `double` -> `Float`
- `decimal`, `numeric` -> `Decimal` (custom scalar, serialized as a string)
- `bool`, `tinyint(1)` -> `Boolean`
- `json` -> `JSON` (custom scalar)
- `enum` -> GraphQL enum named `<SingularTable><Column>` (e.g., `users.status` -> `UserStatus`). It sorts in the order the labels are declared in the table, not alphabetically
- `set` -> `[<SingularTable><Column>!]` (list of enum values). It sorts by the number that TiDB stores, in which each label is one bit: with `SET('a', 'b', 'c')`, the order is none, `a`, `b`, `a,b`, `c`
- `date` -> `Date` (YYYY-MM-DD, UTC)
- `datetime`, `timestamp` -> `DateTime` (RFC 3339, UTC)
- `time` -> `Time` (HH:MM:SS[.fraction], TiDB range)
- `year` -> `Year` (YYYY)
- `blob`, `binary`, `varbinary` -> `Bytes` (RFC4648 base64, padded)
- `vector`, `vector(D)` -> `Vector` (list of finite floats)
- `char`, `text` -> `String`

UUID mapping is explicit via config (`type_mappings.uuid_columns`): matched SQL columns are exposed as `UUID` (canonical lowercase hyphenated form). For binary storage, canonical RFC byte order (`UUID_TO_BIN(x,0)`) is assumed.
Filters, inputs and unique selectors accept other spellings and change them to that form. So if a text column holds a `UUID` in uppercase or without hyphens, they may not find it. Its `id` does.

Tinyint mapping is configurable via `type_mappings.tinyint1_boolean_columns` and `type_mappings.tinyint1_int_columns`.
When both patterns match the same column, `tinyint1_int_columns` takes precedence.

A `Boolean` field shows `false` for 0 and `true` for any other stored value. Filters compare the stored value, so `eq: true` matches only 1. Relationships, IDs and cursors use the stored value too.
Map the column to `Int` to see or filter other values.

Breaking change note:
- Legacy filters using numeric booleans like `eq: 1` / `eq: 0` on `tinyint(1)` columns must be updated to `eq: true` / `eq: false`.

## Multi-database mode

When [`database.databases`](./configuration.md#multiple-databases) lists more than one entry (or a single entry with an explicit `namespace`), the GraphQL schema changes in the following ways.

### Type naming

Each table's GraphQL type name is prefixed with the PascalCase namespace alias followed by an underscore:

- `shop` database, table `orders` → type `Shop_Order` (singular) / connection `Shop_OrderConnection`
- `auth` database, table `users` → type `Auth_User` / connection `Auth_UserConnection`

Both the singular type name (e.g. `Shop_Order`) and the list/connection name use this form. The `GraphQLTypeName` and `GraphQLSingleTypeName` are identical in multi-db mode to keep mutations and queries consistent.

Per-database `naming.type_overrides` can still override the base name before the namespace prefix is applied.

### Root schema structure

Instead of table queries and mutations appearing directly on `Query`/`Mutation`, each namespace becomes a field that returns a wrapper object containing that namespace's fields:

```graphql
type Query {
  shop: Shop_Query!   # all shop-database queries
  auth: Auth_Query!   # all auth-database queries
  node(id: ID!): Node # global node lookup (always on root)
}

type Mutation {
  shop: Shop_Mutation!
  auth: Auth_Mutation!
}

type Shop_Query {
  orders(first: Int, after: String, where: Shop_OrderWhere, orderBy: [Shop_OrderOrderBy!]): Shop_OrderConnection!
  order(id: ID!): Shop_Order
  # ... other shop tables
}

type Shop_Mutation {
  createShop_Order(input: CreateShop_OrderInput!): CreateShop_OrderResult!
  updateShop_Order(id: ID!, set: UpdateShop_OrderSetInput): UpdateShop_OrderResult!
  deleteShop_Order(id: ID!): DeleteShop_OrderResult!
  # ... other shop tables
}
```

The `node(id: ID!)` global lookup remains on the root `Query` and resolves objects across all namespaces.

A namespace wrapper field resolves to a non-null object, and child field resolvers are invoked normally. `@asOf` on a namespace applies to everything inside it. It isn't allowed on the fields inside.

### Cross-database relationships

Foreign keys that reference a table in a different SQL database produce a read-only many-to-one field on the source type. The inverse one-to-many field is added on the referenced type.

Restrictions apply to cross-database mutations:

| Operation | Cross-database? | Allowed |
|-----------|----------------|---------|
| Many-to-one connect | Yes | ✅ Allowed |
| One-to-many nested create | Yes | ❌ Blocked |
| One-to-many edge-list nested create | Yes | ❌ Blocked |
| Many-to-many connect | Yes | ❌ Blocked |

Blocked operations are silently omitted from the generated input types; no runtime error is produced.

Many-to-many relationships don't span databases either. If a junction table refers to a table in another database, its many-to-many fields are left out on both sides. If it has columns of its own, only the field on the other database's table is left out. The server logs a warning.

### Single-database with namespace

A single entry in `database.databases` with no `namespace` set preserves the existing flat root schema — queries and mutations appear directly on `Query`/`Mutation` without any wrapper, and type names are not prefixed. This is the backward-compatible default for all existing configurations.

A single entry **with** an explicit `namespace` enables namespace-prefixed type names and the wrapper structure, even with only one database.

## Descriptions

Table and column comments are emitted as GraphQL descriptions on the corresponding types and fields when present.

## Filter inputs

Each table gets a `TableWhere` input type (see [Filters](./filters.md)). JSON columns are excluded from filter inputs.
`TableWhere` includes scalar column filters and single-hop relationship filters:

- To-many: `{ some: RelatedScalarWhere, none: RelatedScalarWhere }`
- To-one: `{ is: RelatedScalarWhere, isNull: Boolean }`
