//! Every migration memory-db has shipped stays byte for byte as it shipped
//! (the rule task-db learned in yaadgaar #488 and #249).
//!
//! `yadgar-store` records a SHA-256 of each applied migration's exact bytes and
//! refuses to boot when a recorded digest differs from the binary's. So a
//! cosmetic edit to an applied migration (a re-indent, a move to another
//! module, a change to a `format!` constant its SQL is built from) reaches no
//! deployed store as new SQL and instead stops every one of them booting.
//!
//! The digests are of each migration's SQL as the PR that added it shipped it.
//! They are literals, never derived at run time. The comparison uses
//! `Migration::checksum`, the same function the boot check calls, so this test
//! and the boot refusal cannot disagree about what a digest is.

use yadgar_memory_db::schema;
use yadgar_store::migrate::Migration;

const FROZEN: [(u64, &str, &str); 13] = [
    (
        1,
        "create_memory",
        "dd2a4a822dfc707b32fca630b4958984a2f38fc1194aaa8dbea10ccb90f67192",
    ),
    (
        2,
        "memory_write_claim",
        "8b7204d079bd824fd9852c18fe9e09f6edb86d1ae23cd939c16b1dd95e271eaf",
    ),
    (
        3,
        "memory_bm25_english",
        "4aa75721bd821cfc474e776029970d8e925dd8a52fac8002840d79685077269e",
    ),
    (
        4,
        "memory_embedding_columns",
        "49ad7505be70dd205ea062e4efd0a6d88c880056a3bba55039b31541f2a94811",
    ),
    (
        5,
        "memory_embedding_hnsw",
        "76bd90d9950fb7a9b7acea7140417dcef2e95cb1e098d85ea54588a371897c38",
    ),
    (
        6,
        "memory_derived_from",
        "53df5558c99741f4b01ef0afd23f9e16af2bce67814dec6d1eb559c053fb7c68",
    ),
    (
        7,
        "fa_norm_function",
        "d4aefc8e72140534f7f7e86a400464ee4e1ce596ea01c06065b3edcce9666238",
    ),
    (
        8,
        "memory_bm25_english_drop",
        "61e642662e17cd4a0eb6fada529a23da84355f5ffbab3e0c3c08ae316354c341",
    ),
    (
        9,
        "memory_bm25_fa_norm",
        "d21fce470c9f5d90578278b42fa682a2d847ac5b0d95f23e82074e390e80168f",
    ),
    (
        10,
        "memory_deleted_at_index",
        "e97e6519ce55e892732a4c0451ea53fe2f25fe73dccee02110bdc200b158b69d",
    ),
    (
        11,
        "memory_write_rpc_created_at_index",
        "9237fc179833b9dbe4e5edba5cb8d98deabe88872bc4dc8777f2fa6745e31659",
    ),
    (
        12,
        "memory_graph_outbox",
        "2a98dd8b33b7ea97ac1c8067f8ce1a4550927b8b1c9175f339284c26e6780923",
    ),
    (
        13,
        "team_id_at_most_96",
        "6d7e5333ec90cb62537544f9d30d55ac704410ac8c7c5b501ef52e4cc5cd5977",
    ),
];

/// The comparison itself, over any list of migrations, so a test can hand it
/// an edited copy and watch it refuse.
fn check(all: &[&Migration]) -> Result<(), String> {
    for (version, name, digest) in FROZEN {
        let m = all
            .iter()
            .find(|m| m.version == version)
            .ok_or_else(|| format!("migration {version} is gone"))?;
        if m.name != name {
            return Err(format!("migration {version} was renamed"));
        }
        if m.checksum() != digest {
            return Err(format!("migration {version} ({name}) was edited"));
        }
    }
    Ok(())
}

#[test]
fn every_shipped_migration_is_unchanged() {
    let set = schema::migrations().expect("set");
    let all: Vec<_> = set.pending_after(0).collect();
    if let Err(e) = check(&all) {
        panic!("{e}");
    }
}

/// The M2 criterion: edit the text of migration 1 and the check fails. One
/// trailing space is enough, which is the whole point.
#[test]
fn an_edit_to_migration_1_fails_the_check() {
    let set = schema::migrations().expect("set");
    let mut edited: Vec<Migration> = set.pending_after(0).cloned().collect();
    edited[0].sql.push(' ');
    let all: Vec<&Migration> = edited.iter().collect();
    assert_eq!(
        check(&all),
        Err("migration 1 (create_memory) was edited".to_string())
    );
}

#[test]
fn the_set_holds_exactly_the_frozen_migrations() {
    // A new migration is added here deliberately, with its digest, in the PR
    // that adds it. Forgetting to is the failure this assertion names.
    let set = schema::migrations().expect("set");
    let expected: Vec<u64> = FROZEN.iter().map(|(v, _, _)| *v).collect();
    assert_eq!(set.versions(), expected);
}
