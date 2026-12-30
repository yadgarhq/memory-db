# memory-db

The `memory` module's **`-db` twin**: the only writer of memories, serving
`yadgar.memory.v1.MemoryDbService` over gRPC on **PostgreSQL 17 or later**. Only
`memory` calls it (D4). It holds no business rules — the boundary is the job.

Decisions in [`yadgarhq/docs`](https://github.com/yadgarhq/docs): D4 (the twin as
connection concentrator), D5 (one call, one transaction), D7 (capabilities, not
SQL dialects), D69 (the boot check), D70 (how the protos get here), D87 (the
memory module), ADR-1638 (PostgreSQL). The build plan is
`plans/the-memory-module.md`.

## What this release serves

Stages M2 to M4, M11, M14, M18, M26 and M29 of the plan: boot, TLS, the schema and the chart (M2);
`CreateMemory`, `GetMemory`, `BatchGetMemories` and `ListMemories` (M3);
`UpdateMemory` and `DeleteMemory` (M4); `SearchMemories`, the BM25 arm on
pg_textsearch (M11); `AdjustHeat` (M14); the embedding columns,
`ListEmbeddingWork`, `SetEmbedding` and the vector arm of `SearchMemories`
(M18); `ListHeatTargets` (M26); the graph outbox, `ListGraphOutbox` and
`AckGraphOutbox` (M29). All thirteen `MemoryDbService` RPCs are served. Update and delete are compare-and-set on `expect_version`, by the owner
only, whatever the visibility; a deleted or expired memory refuses both with the same text as a
missing one. `SearchMemories` reads through the same predicate as the other
reads, scores with `-(fa_norm(content) <@> q)`, the query text passed through the
same `fa_norm` (ADR-1825, ADR-1895), and writes nothing.
`AdjustHeat` sets `heat = heat * decay + delta` in one statement, by the owner
only, and leaves `version`, `updated_at` and `updated_by` as they are
(ADR-1637, ADR-1834); a miss of any kind answers `NOT_FOUND`.
`ListHeatTargets` returns the id, owner and project of every live row of every
owner, 0 to 1,000 per page in id order, and writes nothing. It is admitted from
`memory`'s client certificate name (`memory-caller`) only; any other name, or
none, answers `PERMISSION_DENIED` before a row is read (MO16 (a)). The
listener therefore needs `tls.clientAuth` `optional` or `required` for `memory`
to reach it.

`ListEmbeddingWork` and `SetEmbedding` (M18, ADR-1639) pass the same gate.
`ListEmbeddingWork` returns the live rows of every owner with no vector, or a
vector under another checkpoint, in id order (0 gives 64, at most 256), within
4,194,304 encoded bytes. `SetEmbedding` stores a 384-wide vector (ADR-1875)
only while the row is still at `for_version`, and changes no version. An
`UpdateMemory` of `content` clears the vector. With a 384-wide
`query_embedding`, `SearchMemories` also runs the vector arm (HNSW, cosine,
`SET LOCAL hnsw.iterative_scan = relaxed_order` and `hnsw.ef_search = 200`,
ADR-1832) over the rows embedded under the query's checkpoint, under the same
read predicate, and fuses the two arms by reciprocal rank fusion (k = 60).
`score_kind` is BM25, COSINE or HYBRID by the arms that found the hit (MO7 (a)).

The graph outbox (M29, MO8 (c)) gets one row in the same transaction as each
create, each update whose mask holds `content` or `tags`, and each delete. The
row is the snapshot at that version: the encoded `Meta` on every row, and the
content and tag ids on an INDEX row; a FORGET row carries the `Meta` alone.
A replay, a refused write, `AdjustHeat` and `SetEmbedding` write no row.
`ListGraphOutbox` returns every unacked row of every owner in
`(memory_id, version)` order (0 gives 500, at most 1,000) and writes nothing.
A page is also cut by bytes: it holds the longest prefix whose encoded response
fits 4,194,304 bytes, its `next_page_token` included, so it can hold fewer rows
than `page_size`. A single row over that budget comes back alone, with a
`next_page_token` when more rows follow (erratum, yaadgaar #1446).
The page is read length first, as `ListEmbeddingWork` reads: one read takes
every column but `content` and `octet_length(content)` in its place, the cut is
made from those lengths, and a second read in the same REPEATABLE READ, READ
ONLY transaction takes the content of the page's rows alone. A call holds at
most one page's content, not `page_size + 1` contents (yaadgaar #1447).
`AckGraphOutbox` deletes the rows it names (0 to 1,000 keys; a version of 0 is
`INVALID_ARGUMENT`; a key with no row is OK). Both pass the same gate as
`ListHeatTargets`.

| Migration | Name                                | What it does                                                                                                                                                               |
| --------- | ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1         | `create_memory`                     | The memory row: `Meta` columns, `content TEXT`, `tags JSONB` (tag ids, ADR-1796), `heat`, `stability`, `anchor_reason` at most 1,024 bytes                                 |
| 2         | `memory_write_claim`                | The idempotency claim table, in `yadgar-store`'s PostgreSQL claim-unit shape (ADR-1620); `idem_key` is `VARCHAR(255)`, fingerprints 32 bytes                               |
| 3         | `memory_bm25_english`               | The `bm25` index on `content`, `text_config = 'english'` (ADR-1825). The index only: the chart creates the extension (ADR-1821)                                            |
| 4         | `memory_embedding_columns`          | `embedding VECTOR(384)`, `embedding_checkpoint_sha256 TEXT` and `embedding_model TEXT`, all nullable (ADR-1639, ADR-1875)                                                  |
| 5         | `memory_embedding_hnsw`             | `hnsw (embedding vector_cosine_ops)` at m 16 and ef_construction 64 (ADR-1832)                                                                                             |
| 6         | `memory_derived_from`               | `derived_from JSONB NOT NULL DEFAULT '[]'` (D26 lineage)                                                                                                                   |
| 7         | `fa_norm_function`                  | `fa_norm(text)`, IMMUTABLE SQL: ZWNJ and Arabic punctuation to a space, Arabic yeh/kaf to Persian, hamza-alef to alef, no harakat, digits to ASCII; never stems (ADR-1895) |
| 8         | `memory_bm25_english_drop`          | Drops migration 3's raw-content index, so migration 9 takes its name (ADR-1895)                                                                                            |
| 9         | `memory_bm25_fa_norm`               | `memory_bm25_english` again, as `bm25 ((fa_norm(content)))` with `text_config = 'english'` (ADR-1895)                                                                      |
| 10        | `memory_deleted_at_index`           | Plain btree on `memory (deleted_at)` for the tombstone sweep; not partial, so E4 admits it (yaadgaar #1432)                                                                |
| 11        | `memory_write_rpc_created_at_index` | Plain btree on `memory_write (rpc, created_at)` for the claim sweep (yaadgaar #1432)                                                                                       |
| 12        | `memory_graph_outbox`               | The graph outbox: PK `(memory_id, version)`, `kind` 1 INDEX or 2 FORGET, the `meta` snapshot, nullable `content` and `tags`; no FK, no collation named (E4)                |

Ids and keys are `COLLATE "C"`: byte equality (ADR-1808) and byte order. The one
exception is `memory_graph_outbox.memory_id`, which names no collation: argocd's
E4 classifier refuses `COLLATE "C"` in a new table, and the database default is
deterministic, so equality stays byte equality.
Migrations are appended, never edited; `tests/migrations_frozen.rs` pins each
digest.

## The protos are vendored, not fetched

`proto/` is a **subset** of [`yadgarhq/proto`](https://github.com/yadgarhq/proto),
exported at the tag in `PROTO_VERSION` for the packages in `PROTO_PATHS`.

```bash
make proto      # refresh from the pin — the only sanctioned way to change proto/
```

CI re-runs that export and **fails on any difference**.

## Boot order is a decision, not wiring

Engine check → migrate → serve, and the process does not listen until all three
succeed.

The engine check runs on a connection of its own, before the pool exists. It
refuses anything but PostgreSQL 17 or later (ADR-1638): a MariaDB or MySQL server
is refused with a sentence that names the engine. The check reads
`server_version_num` and asserts `transactions`, `row-locking` and `json`,
recording the version it saw. On the same connection, `yadgar-store` v0.9.0's
`probe::pg::probe_into` probes `vector` and `fulltext-bm25`.

This release requires `transactions`, `row-locking`, `fulltext-bm25` (M11) and
`vector` (M18). A database without the `pg_textsearch` extension refuses the
boot, naming `fulltext-bm25`, and one without `vector` (pgvector) refuses it,
naming `vector`, before any migration runs. The chart creates both extensions
(ADR-1821); no migration does.

## Installing

Install memory-db from the published OCI chart: `helm install memory-db oci://ghcr.io/yadgarhq/charts/memory-db --version <version>`. The release pins that chart to the image digest.

With `database.create: true` the chart renders a CloudNativePG `Cluster` named
`database.host` without its `-rw` suffix. CloudNativePG creates the database
`database.name`, its owner `database.user`, and the Secret `<cluster>-app` the pod
mounts. The defaults name the Cluster `memory-db-pg` (`database.host:
memory-db-pg-rw`, `database.passwordSecret: memory-db-pg-app`), because a Cluster
named `memory-db` collides with the chart's ServiceAccount and never bootstraps; a
render check refuses that name. The operator itself is `yadgarhq/platform`'s (P10a).

## Local development

```bash
podman run -d --name memorydb -p 5432:5432 --entrypoint sh \
  ghcr.io/yadgarhq/cnpg-postgresql:<tag>@sha256:<digest> -c \
  'initdb -D /tmp/pg --auth=trust --encoding=UTF8 --locale=C -U postgres &&
   echo "host all all 0.0.0.0/0 trust" >> /tmp/pg/pg_hba.conf &&
   exec postgres -D /tmp/pg -c listen_addresses=* -c shared_preload_libraries=pg_textsearch'
export YADGAR_TEST_PG_DSN='postgres://postgres:ci@127.0.0.1:5432/postgres'
cargo test
```

The engine needs pg_textsearch preloaded: use the estate's image (ADR-1821),
not upstream `postgres:17`. Each test creates both extensions in its own database,
so the DSN's user must be a superuser.

The tests read `YADGAR_TEST_PG_DSN` and never `YADGAR_TEST_DSN`, which stays the
MariaDB DSN for other repositories. They **panic** rather than skip without it.
Every per-test database starts with `memory_db_` (`.fleet-test-db.json`).

`protoc` must be on `PATH` — types are generated from the contract, never
hand-written (D16).

## Configuration

| variable                                                        | required? — and what the chart renders                                                        |                                                                                                                                                                                                                                                                                                                                                                                        |
| --------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DB_HOST` / `DB_PORT` / `DB_NAME` / `DB_USER`                   | required — from `database.host` / `.port` / `.name` / `.user`                                 |                                                                                                                                                                                                                                                                                                                                                                                        |
| `DB_PASSWORD_FILE`                                              | required — `/var/run/secrets/memory-db/password`                                              | a mounted Secret the operator issued (D58) — never an env var                                                                                                                                                                                                                                                                                                                          |
| `DB_MAX_CONNECTIONS` / `REPLICAS` / `DB_ENGINE_MAX_CONNECTIONS` | required — from `database.maxConnections`, the replica count, `database.engineMaxConnections` | the product is checked at boot and refused if it would exhaust the engine (D4)                                                                                                                                                                                                                                                                                                         |
| `DB_MIGRATION_LOCK_TIMEOUT_SECONDS`                             | required — from `database.migrationLockTimeoutSeconds`                                        | seconds a replica waits for another replica's migration lock; range 1..590 (`chart/values.schema.json`). Absent, empty, not a whole number or below 1 refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                     |
| `DB_ACQUIRE_TIMEOUT_SECONDS`                                    | required — from `database.acquireTimeoutSeconds`                                              | seconds the pool waits for a free connection; range 1..13, kept below the caller's 14s request timeout (ADR-1006). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                    |
| `DB_IDLE_TIMEOUT_SECONDS`                                       | required — from `database.idleTimeoutSeconds`                                                 | seconds an idle connection is kept before the pool closes it; minimum 1 (`chart/values.schema.json`). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                 |
| `DB_MAX_LIFETIME_SECONDS`                                       | required — from `database.maxLifetimeSeconds`                                                 | seconds before the pool retires a connection however busy it is; minimum 1 (`chart/values.schema.json`). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                              |
| `DB_ENGINE_OPERATOR_RESERVE`                                    | required — from `database.engineOperatorReserve`                                              | connections kept back for an operator in the headroom check of D4; minimum 1, and `store` refuses zero at boot (ADR-0849). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                            |
| `DB_SSL_CA_FILE`                                                | optional — rendered only when `database.sslCaSecret` names a Secret                           | the certificate authority `verify-full` checks the engine's certificate against (CloudNativePG's `<cluster>-ca`, key `ca.crt`). Unset means sqlx's own trust store — the PUBLIC web roots — so `verify-full` against a privately-signed engine is refused without this. Setting it WIDENS the trust set rather than replacing it. Inert under the non-verifying modes                  |
| `DB_SSL_MODE`                                                   | required — from `database.sslMode`                                                            | libpq's `sslmode`, for BOTH D7's boot engine check and the serving pool: `disable`, `allow`, `prefer`, `require`, `verify-full`. An unrecognised value (MariaDB's `required` among them) refuses the boot. `verify-ca` PARSES but no connection can be built with it: it names a check sqlx does not perform, so `store` refuses it at boot and the process exits naming `verify-full` |
| `LISTEN`                                                        | required — `0.0.0.0:50051`, matching the chart's `containerPort`                              |                                                                                                                                                                                                                                                                                                                                                                                        |
| `LISTEN_MAX_CONCURRENT_STREAMS`                                 | required — `server.limits.maxConcurrentStreams` (256)                                         | HTTP/2 streams per connection; range 1..10000 (ADR-1006)                                                                                                                                                                                                                                                                                                                               |
| `LISTEN_KEEPALIVE_INTERVAL_SECS`                                | required — `server.limits.keepaliveIntervalSeconds` (30)                                      | range 1..3600                                                                                                                                                                                                                                                                                                                                                                          |
| `LISTEN_KEEPALIVE_TIMEOUT_SECS`                                 | required — `server.limits.keepaliveTimeoutSeconds` (10)                                       | range 1..600, and below the interval; the chart refuses a pair that is not                                                                                                                                                                                                                                                                                                             |
| `LISTEN_MAX_HEADER_LIST_BYTES`                                  | required — `server.limits.maxHeaderListBytes` (16384)                                         | range 1024..1048576                                                                                                                                                                                                                                                                                                                                                                    |
| `LISTEN_MAX_CONNECTION_AGE_SECS`                                | required — `server.limits.maxConnectionAgeSeconds` (1800)                                     | range 1..86400; seconds a connection lives before GOAWAY. Read by yadgar-lifecycle from v0.4.0 on, ignored by older releases                                                                                                                                                                                                                                                           |

## The Service is headless, deliberately

A normal Service balances at L4, and a gRPC client holds one long-lived HTTP/2
connection — so it would pin to a single pod and leave the rest idle.
`clusterIP: None` publishes every pod address and the client balances across them
(D23).

## Releases

The first release, `v0.1.0`, is cut by the release App from the first merge
that carries a readable Changelog (yaadgaar 1105). Every later version is derived
from the Changelog of each merge.
