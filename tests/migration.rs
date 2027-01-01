//! The schema: migrations 1 and 2 (M2 of `plans/the-memory-module.md`),
//! migration 3's `bm25` index (M11, ADR-1825), migrations 4 and 5's embedding
//! columns and HNSW index (M18, ADR-1832, ADR-1875), and the constraints
//! PostgreSQL enforces itself (D82: a contract binds where it is enforced).
//!
//! Every insert here goes straight to the table. M2 has no RPC that writes a
//! row, and the point is what the ENGINE refuses, whoever the writer is.

mod support;

use sqlx::PgPool;
use support::World;

/// PostgreSQL's SQLSTATEs for the ways a row is refused here.
///
/// `23514` is `check_violation`. `22001` is `string_data_right_truncation`: a
/// value wider than its `VARCHAR` is refused, never cut. `23505` is
/// `unique_violation`.
const CHECK_FAILED: &str = "23514";
const TOO_LONG: &str = "22001";
const DUPLICATE: &str = "23505";

fn code(err: &sqlx::Error) -> String {
    err.as_database_error()
        .and_then(|e| e.code())
        .map(|c| c.into_owned())
        .unwrap_or_else(|| panic!("not a PostgreSQL refusal: {err}"))
}

/// One column as `information_schema.columns` reports it.
#[derive(Debug, PartialEq)]
struct Column {
    data_type: String,
    nullable: bool,
    default: Option<String>,
    max_length: Option<i32>,
}

async fn column(pool: &PgPool, table: &str, name: &str) -> Column {
    let (data_type, nullable, default, max_length): (String, String, Option<String>, Option<i32>) =
        sqlx::query_as(
            "SELECT data_type::text, is_nullable::text, column_default::text, \
             character_maximum_length::int FROM information_schema.columns \
             WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2",
        )
        .bind(table)
        .bind(name)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|e| panic!("{table}.{name} is not a column: {e}"));
    Column {
        data_type,
        nullable: nullable == "YES",
        default,
        max_length,
    }
}

async fn insert_memory(pool: &PgPool, id: &str, anchor_reason: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO memory (id, version, project_id, owner_user_id, visibility, created_by, \
         updated_by, created_at, updated_at, content, anchor_reason) \
         VALUES ($1, 1, 'p', 'u', 1, 'u', 'u', now(), now(), 'c', $2)",
    )
    .bind(id)
    .bind(anchor_reason)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn insert_claim(pool: &PgPool, user: &str, key: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO memory_write (project_id, user_id, idem_key, rpc, response) \
         VALUES ('p', $1, $2, 'CreateMemory', ''::bytea)",
    )
    .bind(user)
    .bind(key)
    .execute(pool)
    .await
    .map(|_| ())
}

#[tokio::test]
async fn an_empty_database_boots_to_migration_13_with_the_three_tables() {
    let w = World::fresh("memory_db_migration_boot").await;
    assert_eq!(w.applied, 13, "migrations 1-13 apply, and no other");
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::text FROM information_schema.tables \
         WHERE table_schema = current_schema() \
         AND table_name IN ('memory', 'memory_graph_outbox', 'memory_write') \
         ORDER BY table_name",
    )
    .fetch_all(&w.pool)
    .await
    .expect("tables");
    assert_eq!(tables, ["memory", "memory_graph_outbox", "memory_write"]);
}

#[tokio::test]
async fn the_memory_columns_have_the_plans_types() {
    let w = World::fresh("memory_db_migration_memory_columns").await;
    let p = &w.pool;

    let content = column(p, "memory", "content").await;
    assert_eq!(content.data_type, "text");
    assert!(!content.nullable);

    assert_eq!(column(p, "memory", "tags").await.data_type, "jsonb");

    // Meta.derived_from (D26 lineage, yaadgaar #1143): a JSON array of URNs,
    // never NULL, empty by default.
    let derived = column(p, "memory", "derived_from").await;
    assert_eq!(derived.data_type, "jsonb");
    assert!(!derived.nullable);
    assert_eq!(derived.default.as_deref(), Some("'[]'::jsonb"));

    let heat = column(p, "memory", "heat").await;
    assert_eq!(heat.data_type, "double precision");
    assert_eq!(heat.default.as_deref(), Some("1.0"));

    let stability = column(p, "memory", "stability").await;
    assert_eq!(stability.data_type, "double precision");
    assert_eq!(stability.default.as_deref(), Some("0.0"));

    let anchor_reason = column(p, "memory", "anchor_reason").await;
    assert_eq!(anchor_reason.data_type, "text");
    assert!(anchor_reason.nullable);

    for name in ["deleted_at", "valid_until"] {
        let c = column(p, "memory", name).await;
        assert_eq!(c.data_type, "timestamp with time zone", "{name}");
        assert!(c.nullable, "{name} must be nullable");
    }
}

#[tokio::test]
async fn an_anchor_reason_of_1025_bytes_is_refused_and_1024_is_stored() {
    let w = World::fresh("memory_db_migration_anchor_reason").await;
    let err = insert_memory(&w.pool, "m1", &"r".repeat(1025))
        .await
        .expect_err("1,025 bytes must be refused");
    assert_eq!(code(&err), CHECK_FAILED, "{err}");
    insert_memory(&w.pool, "m2", &"r".repeat(1024))
        .await
        .expect("1,024 bytes is the limit, inclusive");
}

/// BYTES, not characters (ADR-1637): 342 three-byte characters are 1,026
/// bytes, so `char_length` would pass what `octet_length` refuses.
#[tokio::test]
async fn the_anchor_reason_bound_counts_bytes_not_characters() {
    let w = World::fresh("memory_db_migration_anchor_bytes").await;
    let err = insert_memory(&w.pool, "m1", &"€".repeat(342))
        .await
        .expect_err("1,026 bytes in 342 characters must be refused");
    assert_eq!(code(&err), CHECK_FAILED, "{err}");
}

#[tokio::test]
async fn the_memory_write_columns_and_key_are_the_claim_units() {
    let w = World::fresh("memory_db_migration_write_columns").await;
    let p = &w.pool;

    let key = column(p, "memory_write", "idem_key").await;
    assert_eq!(key.data_type, "character varying");
    assert_eq!(key.max_length, Some(255));

    assert!(!column(p, "memory_write", "rpc").await.nullable);

    for name in ["request_fingerprint", "caller_fingerprint"] {
        let c = column(p, "memory_write", name).await;
        assert_eq!(c.data_type, "bytea", "{name}");
        assert!(c.nullable, "{name} must be nullable");
    }

    let created = column(p, "memory_write", "created_at").await;
    assert!(!created.nullable, "created_at feeds M21's sweep");

    let response = column(p, "memory_write", "response").await;
    assert_eq!(response.data_type, "bytea");
    assert!(!response.nullable);

    let pk: Vec<String> = sqlx::query_scalar(
        "SELECT a.attname::text FROM pg_index i \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
         WHERE i.indrelid = 'memory_write'::regclass AND i.indisprimary \
         ORDER BY array_position(i.indkey::int2[], a.attnum)",
    )
    .fetch_all(p)
    .await
    .expect("primary key");
    assert_eq!(pk, ["project_id", "user_id", "idem_key"]);
}

#[tokio::test]
async fn an_idem_key_of_255_characters_is_stored_and_256_is_refused() {
    let w = World::fresh("memory_db_migration_idem_key").await;
    insert_claim(&w.pool, "u", &"k".repeat(255))
        .await
        .expect("255 characters is the limit, inclusive");
    let err = insert_claim(&w.pool, "u", &"k".repeat(256))
        .await
        .expect_err("256 characters must be refused");
    assert_eq!(code(&err), TOO_LONG, "{err}");
}

/// A fingerprint is a SHA-256: exactly 32 bytes when it is set.
#[tokio::test]
async fn a_fingerprint_that_is_not_32_bytes_is_refused() {
    let w = World::fresh("memory_db_migration_fingerprint").await;
    for column in ["request_fingerprint", "caller_fingerprint"] {
        // AUDIT: `column` is one of two literals above.
        let sql = format!(
            "INSERT INTO memory_write (project_id, user_id, idem_key, rpc, response, {column}) \
             VALUES ('p', 'u', $1, 'CreateMemory', ''::bytea, $2)"
        );
        let err = sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
            .bind(format!("short-{column}"))
            .bind(vec![0u8; 31])
            .execute(&w.pool)
            .await
            .expect_err("31 bytes must be refused");
        assert_eq!(code(&err), CHECK_FAILED, "{column}: {err}");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(format!("exact-{column}"))
            .bind(vec![0u8; 32])
            .execute(&w.pool)
            .await
            .unwrap_or_else(|e| panic!("{column}: 32 bytes must be stored: {e}"));
    }
}

/// ADR-1808: a key compares byte for byte. A trailing space and a case
/// variant are two claims, never one.
#[tokio::test]
async fn claim_keys_differing_by_a_trailing_space_or_case_are_distinct() {
    let w = World::fresh("memory_db_migration_claim_exact").await;
    for key in ["k9", "k9 ", "K9"] {
        insert_claim(&w.pool, "u", key)
            .await
            .unwrap_or_else(|e| panic!("{key:?} is its own claim: {e}"));
    }
    let err = insert_claim(&w.pool, "u", "k9")
        .await
        .expect_err("the same key twice is one claim");
    assert_eq!(code(&err), DUPLICATE, "{err}");
}

/// ADR-1808 for ids: a case variant or a trailing space is another row.
#[tokio::test]
async fn memory_ids_differing_by_a_trailing_space_or_case_are_distinct() {
    let w = World::fresh("memory_db_migration_id_exact").await;
    for id in ["yadgar:memory:a", "yadgar:memory:a ", "yadgar:memory:A"] {
        insert_memory(&w.pool, id, "")
            .await
            .unwrap_or_else(|e| panic!("{id:?} is its own row: {e}"));
    }
}

/// `"C"` orders by byte, so M3's keyset pages do not depend on the locale the
/// cluster was initialised with: upper case sorts before lower case.
#[tokio::test]
async fn ids_sort_by_byte() {
    let w = World::fresh("memory_db_migration_id_order").await;
    for id in ["b", "a", "B"] {
        insert_memory(&w.pool, id, "").await.expect("insert");
    }
    let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM memory ORDER BY id")
        .fetch_all(&w.pool)
        .await
        .expect("ids");
    assert_eq!(ids, ["B", "a", "b"]);
}

#[tokio::test]
async fn a_second_migrate_applies_nothing() {
    let w = World::fresh("memory_db_migration_twice").await;
    let again = yadgar_store::migrate::pg::apply(
        &w.pool,
        &yadgar_memory_db::schema::migrations().expect("set"),
        &support::lock(),
    )
    .await
    .expect("migrate again");
    assert_eq!(again, 13);
}

/// Migrations 3, 8 and 9 (M11, ADR-1895): one `bm25` index, under migration
/// 3's name, over `fa_norm(content)` in the text configuration `english`.
/// Migration 3's raw-content index is gone.
#[tokio::test]
async fn the_bm25_index_is_over_fa_norm_content_in_english() {
    let w = World::fresh("memory_db_migration_bm25").await;
    let rows: Vec<(String, String, Option<Vec<String>>, String)> = sqlx::query_as(
        "SELECT c.relname::text, am.amname::text, c.reloptions::text[], \
         pg_get_indexdef(c.oid) FROM pg_index i \
         JOIN pg_class c ON c.oid = i.indexrelid \
         JOIN pg_am am ON am.oid = c.relam \
         WHERE i.indrelid = 'memory'::regclass AND am.amname = 'bm25'",
    )
    .fetch_all(&w.pool)
    .await
    .expect("indexes");
    assert_eq!(rows.len(), 1, "{rows:?}");
    let (name, method, options, def) = &rows[0];
    assert_eq!(name, "memory_bm25_english");
    assert_eq!(method, "bm25");
    assert_eq!(
        options.as_deref(),
        Some(&["text_config=english".to_string()][..])
    );
    assert!(def.contains("USING bm25 (fa_norm(content))"), "{def}");
}

/// The index definition of `index` on `table`, or None when there is none.
async fn index_def(pool: &PgPool, table: &str, index: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes \
         WHERE schemaname = current_schema() AND tablename = $1 AND indexname = $2",
    )
    .bind(table)
    .bind(index)
    .fetch_optional(pool)
    .await
    .expect("pg_indexes")
}

/// Migration 10 (yaadgaar #1432): the tombstone sweep's `deleted_at < $1`
/// reads an index, not the table. A plain btree with no `WHERE` and no
/// expression, the shape argocd's E4 classifier admits as class B.
#[tokio::test]
async fn migration_10_indexes_deleted_at() {
    let w = World::fresh("memory_db_migration_deleted_at_index").await;
    let def = index_def(&w.pool, "memory", "memory_deleted_at")
        .await
        .expect("memory_deleted_at exists");
    assert!(
        def.ends_with("USING btree (deleted_at)"),
        "a plain btree on deleted_at alone: {def}"
    );
}

/// Migration 11 (yaadgaar #1432): the claim sweep's `rpc = $1 AND created_at <
/// $2` reads an index. `rpc` leads, because the sweep pins it to one value.
#[tokio::test]
async fn migration_11_indexes_memory_write_rpc_and_created_at() {
    let w = World::fresh("memory_db_migration_memory_write_index").await;
    let def = index_def(&w.pool, "memory_write", "memory_write_rpc_created_at")
        .await
        .expect("memory_write_rpc_created_at exists");
    assert!(
        def.ends_with("USING btree (rpc, created_at)"),
        "a plain btree on (rpc, created_at), rpc first: {def}"
    );
}

/// Migration 4 (M18): `embedding vector(384)` (ADR-1875's width),
/// `embedding_checkpoint_sha256` and `embedding_model`, all nullable, with no
/// default, so every existing row starts unembedded.
#[tokio::test]
async fn migration_4_adds_the_three_nullable_embedding_columns() {
    let w = World::fresh("memory_db_migration_embedding_columns").await;
    let p = &w.pool;

    let embedding: (String, bool, Option<String>) = sqlx::query_as(
        "SELECT format_type(a.atttypid, a.atttypmod), NOT a.attnotnull,          pg_get_expr(d.adbin, d.adrelid) FROM pg_attribute a          LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum          WHERE a.attrelid = 'memory'::regclass AND a.attname = 'embedding'",
    )
    .fetch_one(p)
    .await
    .expect("memory.embedding is a column");
    assert_eq!(embedding, ("vector(384)".to_string(), true, None));

    for name in ["embedding_checkpoint_sha256", "embedding_model"] {
        let c = column(p, "memory", name).await;
        assert_eq!(c.data_type, "text", "{name}");
        assert!(c.nullable, "{name} must be nullable");
        assert_eq!(c.default, None, "{name}");
    }

    // A vector of another width is refused by the column itself (D82).
    insert_memory(p, "m-width", "").await.expect("row");
    let err = sqlx::query("UPDATE memory SET embedding = '[1,2,3]' WHERE id = 'm-width'")
        .execute(p)
        .await
        .expect_err("a 3-wide vector does not fit vector(384)");
    assert_eq!(code(&err), "22000", "{err}");
}

/// Migration 5 (M18, ADR-1832): `hnsw (embedding vector_cosine_ops)` at m 16
/// and ef_construction 64, the one index on `embedding`.
#[tokio::test]
async fn migration_5_builds_an_hnsw_cosine_index_on_embedding() {
    let w = World::fresh("memory_db_migration_hnsw").await;
    let rows: Vec<(String, String, Option<Vec<String>>, String)> = sqlx::query_as(
        "SELECT c.relname::text, am.amname::text, c.reloptions::text[],          pg_get_indexdef(c.oid) FROM pg_index i          JOIN pg_class c ON c.oid = i.indexrelid          JOIN pg_am am ON am.oid = c.relam          WHERE i.indrelid = 'memory'::regclass AND pg_get_indexdef(c.oid) LIKE '%embedding%'",
    )
    .fetch_all(&w.pool)
    .await
    .expect("indexes");
    assert_eq!(rows.len(), 1, "{rows:?}");
    let (name, method, options, def) = &rows[0];
    assert_eq!(name, "memory_embedding_hnsw");
    assert_eq!(method, "hnsw");
    assert_eq!(
        options.as_deref(),
        Some(&["m=16".to_string(), "ef_construction=64".to_string()][..])
    );
    assert!(def.contains("(embedding vector_cosine_ops)"), "{def}");
}

/// Each new migration is ONE statement, so the argocd E4 classifier can judge
/// it (one statement per migration; yaadgaar #1172 widens its classes B and C
/// for the type and the operator class).
#[test]
fn migrations_4_and_5_are_one_statement_each() {
    let set = yadgar_memory_db::schema::migrations().expect("set");
    for m in set.pending_after(3) {
        assert!(
            !m.sql.trim_end().trim_end_matches(';').contains(';'),
            "migration {} holds more than one statement",
            m.version
        );
    }
}

/// No migration creates an extension: the chart does (ADR-1821). No
/// migration's SQL holds `CREATE EXTENSION`.
#[test]
fn no_migration_creates_an_extension() {
    let set = yadgar_memory_db::schema::migrations().expect("set");
    for m in set.pending_after(0) {
        assert!(
            !m.sql.to_ascii_uppercase().contains("CREATE EXTENSION"),
            "migration {} creates an extension",
            m.version
        );
    }
}

/// Migration 12 (M29, MO8 (c), yaadgaar #1127): `memory_graph_outbox` as
/// Schema 6 drafts it.
#[tokio::test]
async fn migration_12_creates_the_graph_outbox_as_drafted() {
    let w = World::fresh("memory_db_migration_outbox").await;
    let p = &w.pool;
    let id = column(p, "memory_graph_outbox", "memory_id").await;
    assert_eq!(
        (id.data_type.as_str(), id.nullable, id.max_length),
        ("character varying", false, Some(96))
    );
    for (name, data_type, nullable) in [
        ("version", "bigint", false),
        ("kind", "smallint", false),
        ("meta", "bytea", false),
        ("content", "text", true),
        ("tags", "jsonb", true),
        ("created_at", "timestamp with time zone", false),
    ] {
        let c = column(p, "memory_graph_outbox", name).await;
        assert_eq!(
            (c.data_type.as_str(), c.nullable),
            (data_type, nullable),
            "{name}"
        );
    }
    assert_eq!(
        column(p, "memory_graph_outbox", "created_at")
            .await
            .default
            .as_deref(),
        Some("now()")
    );

    // No collation is named on memory_id: E4 refuses `COLLATE "C"`.
    let collation: Option<String> = sqlx::query_scalar(
        "SELECT collation_name::text FROM information_schema.columns \
         WHERE table_schema = current_schema() AND table_name = 'memory_graph_outbox' \
         AND column_name = 'memory_id'",
    )
    .fetch_one(p)
    .await
    .expect("collation");
    assert_eq!(collation, None);

    // The primary key (memory_id, version) and the two CHECKs; no foreign key.
    let constraints: Vec<(String, String)> = sqlx::query_as(
        "SELECT contype::text, pg_get_constraintdef(oid) FROM pg_constraint \
         WHERE conrelid = 'memory_graph_outbox'::regclass ORDER BY contype, 2",
    )
    .fetch_all(p)
    .await
    .expect("constraints");
    assert_eq!(
        constraints,
        [
            (
                "c".to_string(),
                "CHECK ((kind = ANY (ARRAY[1, 2])))".to_string()
            ),
            ("c".to_string(), "CHECK ((version >= 1))".to_string()),
            (
                "p".to_string(),
                "PRIMARY KEY (memory_id, version)".to_string()
            ),
        ]
    );

    // No index beyond the primary key.
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT indexname::text FROM pg_indexes \
         WHERE schemaname = current_schema() AND tablename = 'memory_graph_outbox'",
    )
    .fetch_all(p)
    .await
    .expect("indexes");
    assert_eq!(indexes, ["memory_graph_outbox_pkey"]);
}

#[tokio::test]
async fn the_outbox_refuses_version_0_an_unknown_kind_and_a_repeated_key() {
    let w = World::fresh("memory_db_migration_outbox_checks").await;
    let insert = |version: i64, kind: i16| {
        sqlx::query(
            "INSERT INTO memory_graph_outbox (memory_id, version, kind, meta) \
             VALUES ('m', $1, $2, ''::bytea)",
        )
        .bind(version)
        .bind(kind)
        .execute(&w.pool)
    };
    assert_eq!(code(&insert(0, 1).await.unwrap_err()), CHECK_FAILED);
    assert_eq!(code(&insert(1, 0).await.unwrap_err()), CHECK_FAILED);
    assert_eq!(code(&insert(1, 3).await.unwrap_err()), CHECK_FAILED);
    insert(1, 1).await.expect("INDEX at 1");
    insert(2, 2).await.expect("FORGET at 2");
    assert_eq!(code(&insert(1, 2).await.unwrap_err()), DUPLICATE);
}

/// E4's class A refuses double-quoted text and the grammar has no room for a
/// collation clause on this table: migration 12 carries neither.
#[test]
fn migration_12_holds_no_double_quote_and_no_collation() {
    let set = yadgar_memory_db::schema::migrations().expect("set");
    let m = set.pending_after(11).next().expect("migration 12 exists");
    assert_eq!(m.version, 12);
    assert_eq!(m.name, "memory_graph_outbox");
    assert!(!m.sql.contains('"'), "{}", m.sql);
    assert!(!m.sql.to_ascii_uppercase().contains("COLLATE"), "{}", m.sql);
    assert!(
        !m.sql.to_ascii_uppercase().contains("REFERENCES"),
        "{}",
        m.sql
    );
    assert!(!m.sql.contains('$') && !m.sql.contains("--"), "{}", m.sql);
}
