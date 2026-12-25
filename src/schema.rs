//! This module's migrations. `yadgar-store` runs them; it never holds them (D7).
//!
//! Migrations are APPENDED, never edited. A store that has applied version 1
//! never applies it again, and `yadgar-store` refuses to boot when an applied
//! migration's bytes changed, so `tests/migrations_frozen.rs` pins each digest.
//!
//! PostgreSQL 17 or later (ADR-1638), through `yadgar_store::migrate::pg`: one
//! migration and its ledger row are one transaction.
//!
//! **IDS AND KEYS ARE `COLLATE "C"`.** ADR-1808 asks every column compared as
//! an identifier or key to compare byte for byte. On PostgreSQL a
//! deterministic collation already compares equal only byte-equal strings, so
//! `'k'` and `'k '`, and `'A'` and `'a'`, are distinct under the default too.
//! `"C"` is stated anyway, for ORDER: it sorts by byte, so M3's keyset pages
//! by `id` do not depend on the locale the cluster was initialised with.

use yadgar_store::migrate::{Migration, MigrationError, MigrationSet};

pub fn migrations() -> Result<MigrationSet, MigrationError> {
    MigrationSet::new(vec![
        create_memory(),
        memory_write_claim(),
        memory_bm25_english(),
    ])
}

/// The memory row (plan, Schema 1).
///
/// - The `Meta` id widths are task-db's, translated to PostgreSQL: `id` 96,
///   `project_id` 255, the user and team ids 64.
/// - `visibility` is `SMALLINT`, PostgreSQL having no `TINYINT`. No CHECK
///   narrows it: M3 validates the value, and PROJECT is 4 (ADR-1818).
/// - `content` is `TEXT` with no bound: the gRPC message limit (4 MiB) binds
///   first.
/// - `tags` is a JSON array of tag ids, never names (ADR-1796).
/// - `anchor_reason` is at most 1,024 BYTES (ADR-1637): `octet_length`, not
///   `char_length`.
/// - Expiry is a read-time predicate on `valid_until`, never a stored flag
///   (ADR-1637).
fn create_memory() -> Migration {
    Migration {
        version: 1,
        name: "create_memory".into(),
        sql: r#"CREATE TABLE memory (
                  id               VARCHAR(96)  COLLATE "C" PRIMARY KEY,
                  version          BIGINT       NOT NULL CHECK (version >= 1),
                  project_id       VARCHAR(255) COLLATE "C" NOT NULL,
                  owner_user_id    VARCHAR(64)  COLLATE "C" NOT NULL,
                  team_id          VARCHAR(64)  COLLATE "C" NOT NULL DEFAULT '',
                  visibility       SMALLINT     NOT NULL,
                  created_by       VARCHAR(64)  COLLATE "C" NOT NULL,
                  updated_by       VARCHAR(64)  COLLATE "C" NOT NULL,
                  created_at       TIMESTAMPTZ  NOT NULL,
                  updated_at       TIMESTAMPTZ  NOT NULL,
                  deleted_at       TIMESTAMPTZ  NULL,
                  content          TEXT         NOT NULL,
                  tags             JSONB        NOT NULL DEFAULT '[]',
                  source_path      VARCHAR(1024) NULL,
                  provenance_agent VARCHAR(64)  NULL,
                  heat             DOUBLE PRECISION NOT NULL DEFAULT 1.0,
                  stability        DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                  is_anchor        BOOLEAN      NOT NULL DEFAULT FALSE,
                  anchor_reason    TEXT         NULL
                                   CHECK (octet_length(anchor_reason) <= 1024),
                  valid_until      TIMESTAMPTZ  NULL
              );
              CREATE INDEX memory_project_id ON memory (project_id, id);"#
            .into(),
    }
}

/// The idempotency claim table, in the shape `yadgar-store`'s claim unit reads
/// and writes on PostgreSQL (`idem::pg`, ADR-1620, MQ9 (a)).
///
/// - `idem_key` is `VARCHAR(255)`, as task-db's: memory-db stores the
///   caller's key without a prefix (plan, Schema 2).
/// - `response` is `BYTEA NOT NULL`: the unit inserts `''::bytea` with the
///   claim and records the answer into it. The plan's column list omits it;
///   the unit's column contract requires it.
/// - Both fingerprints are nullable and exactly 32 bytes when set (SHA-256).
/// - `created_at` is non-null from the first migration, for M21's claim sweep.
fn memory_write_claim() -> Migration {
    Migration {
        version: 2,
        name: "memory_write_claim".into(),
        sql: r#"CREATE TABLE memory_write (
                  project_id          VARCHAR(255) COLLATE "C" NOT NULL,
                  user_id             VARCHAR(64)  COLLATE "C" NOT NULL,
                  idem_key            VARCHAR(255) COLLATE "C" NOT NULL,
                  rpc                 VARCHAR(32)  NOT NULL,
                  response            BYTEA        NOT NULL,
                  request_fingerprint BYTEA        NULL
                                      CHECK (octet_length(request_fingerprint) = 32),
                  caller_fingerprint  BYTEA        NULL
                                      CHECK (octet_length(caller_fingerprint) = 32),
                  created_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
                  PRIMARY KEY (project_id, user_id, idem_key)
              )"#
        .into(),
    }
}

/// The `bm25` index `SearchMemories` scores with (M11, ADR-1638).
///
/// - `text_config = 'english'` (ADR-1825): stemming for natural-language
///   queries. Changing it means a new index, so a new migration.
/// - THE INDEX ONLY. The `pg_textsearch` extension is the chart's to create,
///   through a CNPG `Database` object (ADR-1821): the app role is not a
///   superuser, and a migration that ran `CREATE EXTENSION` would fail there.
///   The boot requires `fulltext-bm25` before it migrates, so a database
///   without the extension is refused naming it, never half-migrated.
/// - The name is [`crate::search::BM25_INDEX`]: `to_bm25query` takes it.
fn memory_bm25_english() -> Migration {
    Migration {
        version: 3,
        name: "memory_bm25_english".into(),
        sql: "CREATE INDEX memory_bm25_english ON memory USING bm25 (content) \
              WITH (text_config = 'english')"
            .into(),
    }
}
