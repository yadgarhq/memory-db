//! `.fleet-test-db.json` and the names this suite gives its databases.
//!
//! The fleet drops per-test databases by the declared prefix. Every database
//! this suite creates goes through `support::assert_test_db_name`, so a name
//! outside the prefix fails the test that chose it, before anything is created.

mod support;

#[test]
fn the_declared_prefix_is_memory_db() {
    let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/.fleet-test-db.json"))
        .expect("file");
    assert!(
        text.contains("\"test_db_prefix\": \"memory_db_\""),
        "{text}"
    );
    assert_eq!(support::test_db_prefix(), "memory_db_");
}

#[test]
fn a_name_inside_the_prefix_is_accepted() {
    support::assert_test_db_name("memory_db_anything");
}

#[test]
#[should_panic(expected = "must start with \"memory_db_\"")]
fn a_name_outside_the_prefix_is_refused() {
    support::assert_test_db_name("td_mig5_column");
}

/// Every literal database name in the suite's sources starts with the prefix.
/// The guard catches a name at run time; this catches one in a test that has
/// not run yet.
#[test]
fn every_literal_database_name_in_the_suite_starts_with_the_prefix() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests");
    let mut seen = 0;
    for entry in std::fs::read_dir(dir).expect("tests/") {
        let path = entry.expect("entry").path();
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).expect("source");
        for call in ["World::fresh(\"", "fresh_boot_database(\""] {
            for (i, _) in text.match_indices(call) {
                let rest = &text[i + call.len()..];
                let name = &rest[..rest.find('"').expect("closing quote")];
                assert!(name.starts_with("memory_db_"), "{}: {name}", path.display());
                seen += 1;
            }
        }
    }
    assert!(
        seen >= 8,
        "the scan found only {seen} names; is it reading the suite?"
    );
}

/// The plan's Test DB rule: PostgreSQL tests read `YADGAR_TEST_PG_DSN`, and no
/// test reads the MariaDB variable. Scanned in the sources rather than trusted,
/// so a copied MariaDB fixture cannot slip in. The needle is built at run time
/// so this file does not match itself.
#[test]
fn every_test_reads_the_postgresql_dsn_and_none_reads_the_mariadb_one() {
    let mariadb = format!("\"{}\"", ["YADGAR", "TEST", "DSN"].join("_"));
    let postgres = format!("\"{}\"", ["YADGAR", "TEST", "PG", "DSN"].join("_"));
    let mut readers = 0;
    for dir in ["/tests", "/tests/support", "/src", "/src/boot"] {
        let dir = format!("{}{dir}", env!("CARGO_MANIFEST_DIR"));
        for entry in std::fs::read_dir(&dir).expect("source directory") {
            let path = entry.expect("entry").path();
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let text = std::fs::read_to_string(&path).expect("source");
            assert!(
                !text.contains(&mariadb),
                "{} names the MariaDB test DSN",
                path.display()
            );
            readers += text.matches(&postgres).count();
        }
    }
    assert!(readers >= 1, "no source reads the PostgreSQL test DSN");
}
