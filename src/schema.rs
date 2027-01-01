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
        memory_embedding_columns(),
        memory_embedding_hnsw(),
        memory_derived_from(),
        fa_norm_function(),
        memory_bm25_english_drop(),
        memory_bm25_fa_norm(),
        memory_deleted_at_index(),
        memory_write_rpc_created_at_index(),
        memory_graph_outbox(),
        team_id_at_most_96(),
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

/// The embedding columns (M18, ADR-1639, ADR-1875). ONE statement, so the
/// argocd E4 classifier can judge it (class C once yaadgaar #1172 admits
/// `VECTOR(n)`).
///
/// - `embedding` is `VECTOR(384)`: all-MiniLM-L6-v2's width (ADR-1875,
///   MO6 (a)). The column refuses a vector of any other width, whoever
///   writes it. A model with another width needs a new column and a full
///   re-embed (MO6).
/// - `embedding_checkpoint_sha256` is the embed model manifest's SHA-256,
///   as `recall/v1` `query_embedding_checkpoint_sha256`. `TEXT`, not the
///   plan's `CHAR(64)`: `SetEmbeddingRequest` lists no refusal for a longer
///   value, and `CHAR(64)` would answer one with SQLSTATE 22001 (ADR-1621).
/// - `embedding_model` is the model name, for diagnosis only (ADR-1664).
/// - All three are nullable with no default, so every row starts unembedded
///   and `ListEmbeddingWork` finds it.
/// - THE TYPE ONLY. The `vector` extension is the chart's to create
///   (ADR-1821), and the boot requires `vector` before it migrates.
fn memory_embedding_columns() -> Migration {
    Migration {
        version: 4,
        name: "memory_embedding_columns".into(),
        sql: "ALTER TABLE memory ADD COLUMN embedding VECTOR(384) NULL, \
              ADD COLUMN embedding_checkpoint_sha256 TEXT NULL, \
              ADD COLUMN embedding_model TEXT NULL"
            .into(),
    }
}

/// The HNSW index the vector arm reads (M18, ADR-1832): cosine distance, at
/// m 16 and ef_construction 64. ONE statement (class B once yaadgaar #1172
/// admits the operator class).
///
/// Every `embedding` is NULL when it is built, so the build reads the table
/// and indexes nothing: it is not `CONCURRENTLY`, because `yadgar-store`
/// runs each migration in a transaction. The name is
/// [`crate::search::HNSW_INDEX`].
fn memory_embedding_hnsw() -> Migration {
    Migration {
        version: 5,
        name: "memory_embedding_hnsw".into(),
        sql: "CREATE INDEX memory_embedding_hnsw ON memory USING hnsw \
              (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64)"
            .into(),
    }
}

/// `Meta.derived_from` (D26 lineage, yaadgaar #1143, ruled 2026-12-30): the
/// URNs a memory was synthesised from, recorded unconditionally because
/// lineage cannot be rebuilt after the fact. ONE statement, NOT NULL
/// with a constant literal default, so the argocd E4 classifier admits it.
///
/// - `JSONB NOT NULL DEFAULT '[]'`, as `tags`: `common.proto` types the field
///   `repeated string`, so the column holds a JSON array of strings in the
///   order sent. Existing rows read as empty lineage.
/// - No index: nothing queries by lineage.
fn memory_derived_from() -> Migration {
    Migration {
        version: 6,
        name: "memory_derived_from".into(),
        sql: "ALTER TABLE memory ADD COLUMN derived_from JSONB NOT NULL DEFAULT '[]'".into(),
    }
}

/// `fa_norm(text)`, the Persian normalisation the BM25 index and its query
/// share (ADR-1895). ONE statement.
///
/// The rules are the measured function's (docs 995c095,
/// measurements/memory-bm25-language-2026-12-30/run.py), in this order:
///
/// 1. `translate`: Arabic yeh U+064A to Persian yeh U+06CC, Arabic kaf U+0643
///    to keheh U+06A9, heh with yeh U+06C0 to heh U+0647, alef with hamza
///    above and below (U+0623, U+0625) to alef U+0627, and Arabic-Indic and
///    Persian digits to ASCII.
/// 2. The harakat U+064B to U+0652 and tatweel U+0640 are removed.
/// 3. Arabic comma U+060C, semicolon U+061B, question mark U+061F and the
///    guillemets U+00AB and U+00BB become a space.
/// 4. ZWNJ U+200C becomes a space, so a joined plural suffix is its own term.
///
/// It never stems. The SQL spells each character literally inside a
/// single-quoted body: run.py's `$$` body and `\u` escapes are refused by the
/// argocd E4 lexer, and `tests/search.rs` proves the two texts agree.
///
/// - `IMMUTABLE`: an index expression requires it. `PARALLEL SAFE`, as
///   measured. No `SET search_path`: a SQL function with one is not inlined,
///   and every function the body calls is in `pg_catalog`.
/// - A change to these rules is an index rebuild: a NEW migration, never an
///   edit of this one (ADR-1895 point 4).
fn fa_norm_function() -> Migration {
    Migration {
        version: 7,
        name: "fa_norm_function".into(),
        sql: "CREATE FUNCTION fa_norm(t text) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE \
              AS 'SELECT replace(regexp_replace(regexp_replace(translate(t, \
              ''\u{64a}\u{643}\u{6c0}\u{623}\u{625}\
              \u{660}\u{661}\u{662}\u{663}\u{664}\u{665}\u{666}\u{667}\u{668}\u{669}\
              \u{6f0}\u{6f1}\u{6f2}\u{6f3}\u{6f4}\u{6f5}\u{6f6}\u{6f7}\u{6f8}\u{6f9}'', \
              ''\u{6cc}\u{6a9}\u{647}\u{627}\u{627}01234567890123456789''), \
              ''[\u{64b}\u{64c}\u{64d}\u{64e}\u{64f}\u{650}\u{651}\u{652}\u{640}]'', '''', ''g''), \
              ''[\u{60c}\u{61b}\u{61f}\u{ab}\u{bb}]'', '' '', ''g''), ''\u{200c}'', '' '')'"
            .into(),
    }
}

/// Migration 3's raw-content index goes, so migration 9 can build the
/// normalised one under the same name (ADR-1895). ONE statement.
///
/// Between this migration and the next no BM25 index exists. The boot
/// serves nothing until every migration has applied, so no search runs in
/// that gap; a boot that stops between the two applies migration 9 on the
/// next start.
fn memory_bm25_english_drop() -> Migration {
    Migration {
        version: 8,
        name: "memory_bm25_english_drop".into(),
        sql: "DROP INDEX memory_bm25_english".into(),
    }
}

/// The `bm25` index `SearchMemories` scores with, over `fa_norm(content)`
/// in `text_config = 'english'` (ADR-1895, which supersedes ADR-1825's
/// raw-content index). ONE statement.
///
/// - The name stays [`crate::search::BM25_INDEX`], migration 3's, so
///   `to_bm25query` names the same index.
/// - The query side passes its text through the same `fa_norm`
///   ([`crate::search`]): the index expression and the query function are
///   one definition.
/// - Not `CONCURRENTLY`: `yadgar-store` runs each migration in a
///   transaction.
fn memory_bm25_fa_norm() -> Migration {
    Migration {
        version: 9,
        name: "memory_bm25_fa_norm".into(),
        sql: "CREATE INDEX memory_bm25_english ON memory USING bm25 ((fa_norm(content))) \
              WITH (text_config = 'english')"
            .into(),
    }
}

/// The tombstone sweep's index (yaadgaar #1432): `deleted_at < $1` reads it
/// instead of the table. ONE statement, one plain btree.
///
/// - NOT a partial index (`WHERE deleted_at IS NOT NULL`). argocd's E4
///   classifier admits `CREATE INDEX ... USING btree (column)` as class B and
///   refuses `WHERE`, so a partial index would need a human gate. The plain
///   index also holds a NULL entry per live row; a range scan on
///   `deleted_at < $1` skips them.
/// - Not `CONCURRENTLY`: `yadgar-store` runs each migration in a transaction.
fn memory_deleted_at_index() -> Migration {
    Migration {
        version: 10,
        name: "memory_deleted_at_index".into(),
        sql: "CREATE INDEX memory_deleted_at ON memory USING btree (deleted_at)".into(),
    }
}

/// The claim sweep's index (yaadgaar #1432): `rpc = $1 AND created_at < $2`
/// reads it instead of the table. `rpc` leads, as the sweep pins it to one
/// value. ONE statement, one plain btree (E4 class B).
fn memory_write_rpc_created_at_index() -> Migration {
    Migration {
        version: 11,
        name: "memory_write_rpc_created_at_index".into(),
        sql:
            "CREATE INDEX memory_write_rpc_created_at ON memory_write USING btree (rpc, created_at)"
                .into(),
    }
}

/// The graph outbox (plan M29, Schema 6; MO8 (c), yaadgaar #1127). ONE
/// `CREATE TABLE` statement, E4 class A.
///
/// - One row per graph job: `kind` 1 is INDEX, 2 is FORGET. Each create,
///   each update whose mask holds `content` or `tags`, and each delete writes
///   one, in its own transaction (`crate::graph_outbox`).
/// - `meta` is the encoded `yadgar.common.v1.Meta` at that version. An INDEX
///   row also holds `content` and the tag ids; a FORGET row holds neither.
/// - No foreign key to `memory`: the tombstone sweep (M21) erases `memory`
///   rows, and a cascade would drop an unacked FORGET row.
/// - No index beyond the primary key, and no sweep: an ack deletes the row
///   (#1127 Q3). The page query is a range read of the primary key.
/// - **`memory_id` NAMES NO COLLATION**, the one key column here that does
///   not say `COLLATE "C"`. argocd's E4 classifier refuses double-quoted text
///   in class A, so `COLLATE "C"` would need a human gate, and a second
///   named collation (`ucs_basic`) would make a later comparison with
///   `memory.id` fail as a collation mismatch. The database default is
///   deterministic, so equality stays byte equality (ADR-1808); the keyset
///   holds because the page query's comparison and its order both use that
///   one default, which is also the primary key's.
fn memory_graph_outbox() -> Migration {
    Migration {
        version: 12,
        name: "memory_graph_outbox".into(),
        sql: "CREATE TABLE memory_graph_outbox (
                  memory_id  VARCHAR(96)  NOT NULL,
                  version    BIGINT       NOT NULL CHECK (version >= 1),
                  kind       SMALLINT     NOT NULL CHECK (kind IN (1, 2)),
                  meta       BYTEA        NOT NULL,
                  content    TEXT         NULL,
                  tags       JSONB        NULL,
                  created_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
                  PRIMARY KEY (memory_id, version)
              )"
        .into(),
    }
}

/// `memory.team_id` holds every legal team id (yaadgaar #1523).
///
/// A team id is `yadgar:team:` plus a name of up to 63 characters: 75 code
/// points. iam-db's `iam_team.id` and the `scope.team_ids` bound
/// (`sql::MAX_TEAM_ID`) are 96. Migration 1 made this column 64, so a team
/// whose name is longer than 52 characters could not own a TEAM memory. 96, not
/// 75: the column then holds every id the scope check admits, and a later
/// change to the name rule needs no second migration.
///
/// - **`COLLATE "C"` IS RESTATED.** `ALTER COLUMN ... TYPE` without a COLLATE
///   gives the column the new type's default collation, the database's. With
///   the collation unchanged, a wider `varchar` is binary-coercible, so
///   PostgreSQL rewrites no row and rebuilds no index: no index names the
///   column (the bm25 index is on `fa_norm(content)`, the hnsw index on
///   `embedding`).
/// - `NOT NULL` and `DEFAULT ''` are kept by the ALTER.
/// - Every stored value is at most 64 code points and fits.
/// - argocd E4 (ADR-1099) admits only `ADD COLUMN` among `ALTER TABLE`
///   clauses, so the pin that carries this needs a hand pin.
fn team_id_at_most_96() -> Migration {
    Migration {
        version: 13,
        name: "team_id_at_most_96".into(),
        sql: r#"ALTER TABLE memory ALTER COLUMN team_id TYPE VARCHAR(96) COLLATE "C""#.into(),
    }
}
