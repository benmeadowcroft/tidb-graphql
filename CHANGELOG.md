# Changelog

## [0.15.0](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.14.2...v0.15.0) (2027-01-02)


### ⚠ BREAKING CHANGES

* old IDs and cursors with a `SET` value are refused, GraphQL names can change in an `ENUM` or `SET` column that has a label with a backslash, and keys with a `SET` column that has an empty label are no longer used. See "To 0.15" in docs/how-to/upgrade.md.
* a request can run at most 1,000 SQL statements. Set `server.graphql_max_sql_statements` to change that, or to 0 for no limit. See "To 0.15" in docs/how-to/upgrade.md.
* in lists where every `orderBy` clause is `DESC` and some primary key columns aren't named, rows with equal values come in the reverse order, and cursors from v0.14.2 and earlier are refused. To keep the old order, add the missing key columns as `ASC`, in the order of the table's columns. Old cursors then work too, except for columns that can be null or are `FLOAT`, where clients restart from the first page. See "To 0.15" in docs/how-to/upgrade.md.
* primary keys, unique indexes and foreign keys with a FLOAT, DOUBLE or REAL column are no longer used. A table with such a primary key loses its `id`, list and mutations, and relationships through such a foreign key are gone. Give the table another primary key, such as an integer, and keep the number as an ordinary column. Separately, restart paging from the first page if you order by a column that can be null or by a FLOAT. See "To 0.15" in docs/how-to/upgrade.md.

### Bug Fixes

* connect by ID if the foreign key refers to another unique column ([03eb0fb](https://github.com/benmeadowcroft/tidb-graphql/commit/03eb0fb8e5bc03978b8c8fb0405c26d7a28b60e2))
* limit the SQL statements of a request ([e9bfb3f](https://github.com/benmeadowcroft/tidb-graphql/commit/e9bfb3fde56bbe52b1454e303ba8cb35b2417f4e))
* page over nulls and FLOAT values, and stop using keys with a FLOAT or DOUBLE ([#98](https://github.com/benmeadowcroft/tidb-graphql/issues/98)) ([b517bc1](https://github.com/benmeadowcroft/tidb-graphql/commit/b517bc1b1972f80b7df8cd008039ca9d400001bc))
* refuse connects and nested creates if a column that the foreign key needs is null ([03eb0fb](https://github.com/benmeadowcroft/tidb-graphql/commit/03eb0fb8e5bc03978b8c8fb0405c26d7a28b60e2))
* refuse to connect a deleted row by its ID if the columns declare their labels differently ([457cbbf](https://github.com/benmeadowcroft/tidb-graphql/commit/457cbbf7ab37d6ab0326ca77e1ce0fc9e3d1ae37))
* return null for a to-one field in a batch if its row isn't found ([457cbbf](https://github.com/benmeadowcroft/tidb-graphql/commit/457cbbf7ab37d6ab0326ca77e1ce0fc9e3d1ae37))
* return the same aggregates for a nested list without rows as for any other list ([e9bfb3f](https://github.com/benmeadowcroft/tidb-graphql/commit/e9bfb3fde56bbe52b1454e303ba8cb35b2417f4e))
* support SET keys and paging, and labels with a backslash ([457cbbf](https://github.com/benmeadowcroft/tidb-graphql/commit/457cbbf7ab37d6ab0326ca77e1ce0fc9e3d1ae37))
* use the table and columns that a foreign key names, which can remove or change relationship fields with several databases ([03eb0fb](https://github.com/benmeadowcroft/tidb-graphql/commit/03eb0fb8e5bc03978b8c8fb0405c26d7a28b60e2))


### Performance Improvements

* read nested totals, last pages and lists below to-one fields for many parents at once ([e9bfb3f](https://github.com/benmeadowcroft/tidb-graphql/commit/e9bfb3fde56bbe52b1454e303ba8cb35b2417f4e))
* read pages in descending order from the index ([f0c49d4](https://github.com/benmeadowcroft/tidb-graphql/commit/f0c49d4ec0a279d7680ff14aa286483efaf19767))

## [0.14.2](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.14.1...v0.14.2) (2027-01-01)


### Bug Fixes

* apply column filters to whole keys, which removes fields of tables with a partly hidden key ([#96](https://github.com/benmeadowcroft/tidb-graphql/issues/96)) ([26adc34](https://github.com/benmeadowcroft/tidb-graphql/commit/26adc341a700c239ddc3627ff7d6611b1dfc369f))
* apply deny_mutation_columns to nested creates ([#96](https://github.com/benmeadowcroft/tidb-graphql/issues/96)) ([26adc34](https://github.com/benmeadowcroft/tidb-graphql/commit/26adc341a700c239ddc3627ff7d6611b1dfc369f))

## [0.14.1](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.14.0...v0.14.1) (2026-12-31)


### Bug Fixes

* honour variable defaults in the asOf directive ([#90](https://github.com/benmeadowcroft/tidb-graphql/issues/90)) ([284120d](https://github.com/benmeadowcroft/tidb-graphql/commit/284120dc6e8bb030b80f2f4f398d1006e869de8f))
* keep UUID, binary and time keys intact in IDs, cursors and writes ([#93](https://github.com/benmeadowcroft/tidb-graphql/issues/93)) ([7da430b](https://github.com/benmeadowcroft/tidb-graphql/commit/7da430bdad50718434857a208f633a686646dfed))
* leave rows without a distance out of vector searches ([#95](https://github.com/benmeadowcroft/tidb-graphql/issues/95)) ([0c7cfd8](https://github.com/benmeadowcroft/tidb-graphql/commit/0c7cfd8a17a57b3bee254195db697db808dd28fc))
* match related rows consistently in batched queries ([#88](https://github.com/benmeadowcroft/tidb-graphql/issues/88)) ([b441959](https://github.com/benmeadowcroft/tidb-graphql/commit/b441959c9cb02e044a8d7b3772ceeeded21b418f))
* page by ENUM columns in order, and read numeric labels correctly ([#94](https://github.com/benmeadowcroft/tidb-graphql/issues/94)) ([2fb12e4](https://github.com/benmeadowcroft/tidb-graphql/commit/2fb12e43a629e27c190ab712d9306060de0558ec))
* show failed requests as errors in traces ([#91](https://github.com/benmeadowcroft/tidb-graphql/issues/91)) ([5cd26ed](https://github.com/benmeadowcroft/tidb-graphql/commit/5cd26ed77a2ba228ad263b016175d622ff50178e))
* use stored values for BIT and tinyint(1) keys ([#92](https://github.com/benmeadowcroft/tidb-graphql/issues/92)) ([44e2f4e](https://github.com/benmeadowcroft/tidb-graphql/commit/44e2f4ecfb9f0fcef3e5a5198b93082f7e82b959))

## [0.14.0](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.13.0...v0.14.0) (2026-12-30)


### ⚠ BREAKING CHANGES

* With server.auth.db_role_enabled, a server whose database user has privileges of its own on a configured database no longer starts. Grant them to the roles that need them, and revoke them from the user. See docs/how-to/upgrade.md.
* A server without OIDC needs server.auth.allow_anonymous set to true to start. database.tls.mode is now verify-full by default, so a database without TLS needs off, and one with its own CA needs database.tls.ca_file. The server doesn't start if the TLS mode is set in two places that disagree. See docs/how-to/upgrade.md.
* A GraphQL request that takes longer than 10 seconds now fails with the code REQUEST_TIMEOUT. If you raised server.write_timeout to allow slow queries, set server.graphql_timeout instead, or 0 for no limit. server.write_timeout is now server.response_timeout, and the old name still works. See "Time limit" in docs/reference/endpoints.md.
* If a field that a mutation returns has an error, the mutation is undone and data is null. When one of several mutations fails, or the changes can't be committed, the others return InternalError and nothing is saved. If the connection to the database fails while saving, the error has the code COMMIT_OUTCOME_UNKNOWN. See "Responses to mutations" in docs/reference/endpoints.md.

### Features

* limit how long a request can run ([011b45f](https://github.com/benmeadowcroft/tidb-graphql/commit/011b45fc864e5a2490fba366851502ce8471a8ba))
* require client authentication and verified database TLS by default ([88feebd](https://github.com/benmeadowcroft/tidb-graphql/commit/88feebd3b9bf60c0a7b8a70c3d5211e227bfb747))


### Bug Fixes

* finish mutations before responding ([c8d1e16](https://github.com/benmeadowcroft/tidb-graphql/commit/c8d1e166addb273007414321c70d7253f486ad0e))
* refuse a database user with privileges of its own when roles are on ([958c76e](https://github.com/benmeadowcroft/tidb-graphql/commit/958c76e06a80f3a1c2c97bdcffaf2778aa2e8feb))

## [0.13.0](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.11...v0.13.0) (2026-12-29)


### ⚠ BREAKING CHANGES

* return complete results and limit whole queries ([#77](https://github.com/benmeadowcroft/tidb-graphql/issues/77))
* Requests now have size limits, and operations have default limits on rows and complexity. Review graphql_max_depth, graphql_max_rows and graphql_max_complexity if you set them, because they now cover the whole operation. Conflicting copies of a field are errors. GraphQL requests that are refused now have a 4xx status instead of 200 and no data. Their content type can be application/graphql-response+json, depending on the Accept header. Mutations can't be sent by GET, and a POST body needs a supported Content-Type. Requests are refused if they have a query in both the URL and the body, a repeated part, a part of the wrong type or a malformed URL. Opening GraphiQL or Playground no longer runs the query in its URL. Validation stops after 100 errors.

### Bug Fixes

* apply asOf to everything in a namespace ([dd29cd4](https://github.com/benmeadowcroft/tidb-graphql/commit/dd29cd47edcca719e9254231dd6967f0ba99d87a))
* handle each GraphQL request in one place ([dd29cd4](https://github.com/benmeadowcroft/tidb-graphql/commit/dd29cd47edcca719e9254231dd6967f0ba99d87a))
* limit the cost of a whole GraphQL operation ([dd29cd4](https://github.com/benmeadowcroft/tidb-graphql/commit/dd29cd47edcca719e9254231dd6967f0ba99d87a))
* reduce request overhead for large queries ([#72](https://github.com/benmeadowcroft/tidb-graphql/issues/72)) ([81e7d53](https://github.com/benmeadowcroft/tidb-graphql/commit/81e7d53c984580b48302f08c6c93acdc9778ce3d))
* return complete results and limit whole queries ([#77](https://github.com/benmeadowcroft/tidb-graphql/issues/77)) ([dd29cd4](https://github.com/benmeadowcroft/tidb-graphql/commit/dd29cd47edcca719e9254231dd6967f0ba99d87a))
* return every column when a field is repeated ([dd29cd4](https://github.com/benmeadowcroft/tidb-graphql/commit/dd29cd47edcca719e9254231dd6967f0ba99d87a))
* return the right rows for every related field ([dd29cd4](https://github.com/benmeadowcroft/tidb-graphql/commit/dd29cd47edcca719e9254231dd6967f0ba99d87a))
* use the standard HTTP statuses for GraphQL requests ([dd29cd4](https://github.com/benmeadowcroft/tidb-graphql/commit/dd29cd47edcca719e9254231dd6967f0ba99d87a))

## [0.12.11](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.10...v0.12.11) (2026-12-16)


### Bug Fixes

* **deps:** bump Go toolchain to 1.26.12 and x/net to v0.65.0 ([#64](https://github.com/benmeadowcroft/tidb-graphql/issues/64)) ([2d12f9a](https://github.com/benmeadowcroft/tidb-graphql/commit/2d12f9abd9a4d396882c292ebac38d9e3d96cc32))
* **deps:** bump Go toolchain to go1.26.12 ([#65](https://github.com/benmeadowcroft/tidb-graphql/issues/65)) ([5aa8cc1](https://github.com/benmeadowcroft/tidb-graphql/commit/5aa8cc1364fb1d14b954abb42f8ca6e77b7c6eb8))
* **deps:** bump the go-minor-patch group with 13 updates ([#62](https://github.com/benmeadowcroft/tidb-graphql/issues/62)) ([b181f1b](https://github.com/benmeadowcroft/tidb-graphql/commit/b181f1b892c5d6d0472dea0b629f9b36a6e36661))
* **deps:** bump the go-minor-patch group with 4 updates ([#66](https://github.com/benmeadowcroft/tidb-graphql/issues/66)) ([34e9e3d](https://github.com/benmeadowcroft/tidb-graphql/commit/34e9e3de0a6e2f21eed5d7786ea55503e2e821ac))

## [0.12.10](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.9...v0.12.10) (2026-11-30)


### Bug Fixes

* **deps:** bump github.com/go-sql-driver/mysql ([#59](https://github.com/benmeadowcroft/tidb-graphql/issues/59)) ([def5ae9](https://github.com/benmeadowcroft/tidb-graphql/commit/def5ae9a74190550704012f3799fc58845622d1a))

## [0.12.9](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.8...v0.12.9) (2026-11-23)


### Bug Fixes

* **deps:** bump github.com/go-sql-driver/mysql ([#57](https://github.com/benmeadowcroft/tidb-graphql/issues/57)) ([8bc3026](https://github.com/benmeadowcroft/tidb-graphql/commit/8bc30261922d1a244c5005ece69e0c9ad3349bad))
* **deps:** bump Go toolchain to go1.26.11 ([#52](https://github.com/benmeadowcroft/tidb-graphql/issues/52)) ([5d098da](https://github.com/benmeadowcroft/tidb-graphql/commit/5d098da4038e9ff838fa0ba99cb9dd9d53f8b63a))

## [0.12.8](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.7...v0.12.8) (2026-11-15)


### Bug Fixes

* **release:** keep VERSION in sync with each release ([#50](https://github.com/benmeadowcroft/tidb-graphql/issues/50)) ([6360b00](https://github.com/benmeadowcroft/tidb-graphql/commit/6360b0034c24dd283cad9ba0b7722bf6d622bbb6))

## [0.12.7](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.6...v0.12.7) (2026-11-15)


### Bug Fixes

* **deps:** bump github.com/spf13/pflag ([#44](https://github.com/benmeadowcroft/tidb-graphql/issues/44)) ([74a0c65](https://github.com/benmeadowcroft/tidb-graphql/commit/74a0c65c6674271294d077cee2d9b5b6cabe8ecb))
* **deps:** bump the go-minor-patch group with 2 updates ([#47](https://github.com/benmeadowcroft/tidb-graphql/issues/47)) ([89d0585](https://github.com/benmeadowcroft/tidb-graphql/commit/89d0585716e26b37ce7a954d93ae24559b296665))

## [0.12.6](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.5...v0.12.6) (2026-11-03)


### Bug Fixes

* **deps:** bump google.golang.org/grpc ([#35](https://github.com/benmeadowcroft/tidb-graphql/issues/35)) ([55d4344](https://github.com/benmeadowcroft/tidb-graphql/commit/55d434418eeb31d58ade43fdaaaf93762083d20c))

## [0.12.5](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.4...v0.12.5) (2026-11-03)


### Bug Fixes

* **deps:** bump Go toolchain to go1.26.10 to resolve GO-2026-6809 ([#37](https://github.com/benmeadowcroft/tidb-graphql/issues/37)) ([9a29935](https://github.com/benmeadowcroft/tidb-graphql/commit/9a29935f4d4f3ab6bd5241fa61921abec63b3441))

## [0.12.4](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.3...v0.12.4) (2026-10-17)


### Bug Fixes

* **deps:** bump the go-minor-patch group with 2 updates ([#33](https://github.com/benmeadowcroft/tidb-graphql/issues/33)) ([e1d2279](https://github.com/benmeadowcroft/tidb-graphql/commit/e1d227965d9ff4fe0a05b2cd13a25c086e53f86a))

## [0.12.3](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.2...v0.12.3) (2026-10-09)


### Bug Fixes

* **deps:** update OpenTelemetry, x/net and Go toolchain to resolve vulnerabilities ([#28](https://github.com/benmeadowcroft/tidb-graphql/issues/28)) ([8156b15](https://github.com/benmeadowcroft/tidb-graphql/commit/8156b155dd619ee0b576e19ca30c6fb4972704ac))

## [0.12.2](https://github.com/benmeadowcroft/tidb-graphql/compare/v0.12.1...v0.12.2) (2026-08-30)


### Miscellaneous Chores

* trigger release ([75040d6](https://github.com/benmeadowcroft/tidb-graphql/commit/75040d6c4ea0e347c10718ca3666c7e97411eddc))
