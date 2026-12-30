//! Unit tests for the page bounds, the token, the ack keys and the byte
//! budget's cut (`fit`), with no engine.

use super::page::{fit_lens, row_len};
use super::{after, fit, keys, page_size, token};
use crate::embedding::LIST_RESPONSE_BUDGET as BUDGET;
use crate::pb::yadgar::common::v1::Meta;
use crate::pb::yadgar::memory::v1::{
    AckGraphOutboxRequest, GraphOutboxKind, GraphOutboxRow, ListGraphOutboxResponse, OutboxKey,
};
use prost::Message as _;
use tonic::Code;

const ID: &str = "yadgar:memory:0192f3c1-8a4e-7c2d-9b11-00000000000a";

#[test]
fn page_sizes() {
    assert_eq!(page_size(0).ok(), Some(500));
    assert_eq!(page_size(1).ok(), Some(1));
    assert_eq!(page_size(1_000).ok(), Some(1_000));
    assert_eq!(page_size(5_000).ok(), Some(1_000));
    assert_eq!(page_size(-1).unwrap_err().code(), Code::InvalidArgument);
}

#[test]
fn tokens() {
    assert_eq!(after("").ok(), Some(None));
    assert_eq!(
        after(&format!("{ID}/2")).ok(),
        Some(Some((ID.to_string(), 2)))
    );
    for bad in [
        "x".to_string(),
        ID.to_string(),
        format!("{ID}/"),
        format!("{ID}/0"),
        format!("{ID}/01"),
        format!("{ID}/+1"),
        format!("{ID}/-1"),
        format!("{ID}/9223372036854775808"),
        format!("{}/1", ID.to_ascii_uppercase()),
        "yadgar:task:0192f3c1-8a4e-7c2d-9b11-00000000000a/1".to_string(),
    ] {
        assert_eq!(
            after(&bad).unwrap_err().code(),
            Code::InvalidArgument,
            "{bad}"
        );
    }
}

fn key(id: &str, version: u64) -> OutboxKey {
    OutboxKey {
        memory_id: id.into(),
        version,
    }
}

#[test]
fn ack_keys_are_sorted_deduplicated_and_bounded() {
    let req = AckGraphOutboxRequest {
        scope: None,
        keys: vec![key("b", 1), key("a", 2), key("b", 1), key("a", u64::MAX)],
    };
    let (ids, versions) = keys(&req).expect("keys");
    assert_eq!(ids, ["a", "b"]);
    assert_eq!(versions, [2, 1]);
    let zero = AckGraphOutboxRequest {
        scope: None,
        keys: vec![key("a", 1), key("b", 0)],
    };
    assert_eq!(keys(&zero).unwrap_err().code(), Code::InvalidArgument);
    let many = AckGraphOutboxRequest {
        scope: None,
        keys: (0..1_001).map(|i| key(&i.to_string(), 1)).collect(),
    };
    assert_eq!(keys(&many).unwrap_err().code(), Code::InvalidArgument);
}

/// An INDEX row of `bytes` content, the `n`th memory in key order.
fn outbox_row(n: usize, bytes: usize) -> GraphOutboxRow {
    GraphOutboxRow {
        memory_id: format!("yadgar:memory:0192f3c1-8a4e-7c2d-9b11-{n:012}"),
        version: 1,
        kind: GraphOutboxKind::Index as i32,
        meta: Some(Meta::default()),
        content: "x".repeat(bytes),
        tags: vec!["yadgar:tag:a".into()],
        created_at: None,
    }
}

/// The bytes of the page `fit` chose from `found`, its token included.
fn page_len(found: &[GraphOutboxRow], held: usize) -> usize {
    let rows = found[..held].to_vec();
    let next_page_token = match rows.last() {
        Some(last) if held < found.len() => token(last),
        _ => String::new(),
    };
    ListGraphOutboxResponse {
        rows,
        next_page_token,
    }
    .encoded_len()
}

#[test]
fn a_page_is_cut_by_bytes_before_rows() {
    // Three rows of 1.5 MiB pass 4 MiB; two fit.
    let found: Vec<_> = (0..5).map(|n| outbox_row(n, 1_572_864)).collect();
    let held = fit(&found, 500, BUDGET);
    assert_eq!(held, 2);
    assert!(page_len(&found, held) <= BUDGET);
    assert!(page_len(&found, held + 1) > BUDGET, "the longest prefix");
}

#[test]
fn the_next_page_token_counts_against_the_budget() {
    // Two rows that fit 4 MiB alone, and pass it with the token beside
    // them: a third row follows, so the page carries a token.
    let mut found: Vec<_> = (0..3).map(|n| outbox_row(n, 2_000_000)).collect();
    let without_token = |found: &[GraphOutboxRow]| {
        ListGraphOutboxResponse {
            rows: found[..2].to_vec(),
            next_page_token: String::new(),
        }
        .encoded_len()
    };
    let mut bytes = 2_000_000;
    while without_token(&found) < BUDGET {
        bytes += 1;
        found[1] = outbox_row(1, bytes);
    }
    if without_token(&found) > BUDGET {
        found[1] = outbox_row(1, bytes - 1);
    }
    assert!(without_token(&found) <= BUDGET);
    assert!(page_len(&found, 2) > BUDGET);
    assert_eq!(fit(&found, 500, BUDGET), 1);
}

#[test]
fn a_row_over_the_budget_comes_back_alone() {
    // Content at the 4,194,304-byte payload bound, plus Meta and tags.
    let big = |n| outbox_row(n, BUDGET);
    assert!(page_len(&[big(0)], 1) > BUDGET);
    assert_eq!(fit(&[big(0), outbox_row(1, 10)], 500, BUDGET), 1);
    assert_eq!(fit(&[big(0)], 500, BUDGET), 1);
    assert_eq!(fit(&[outbox_row(0, 10), big(1)], 500, BUDGET), 1);
}

#[test]
fn small_rows_are_cut_at_the_limit_alone() {
    let found: Vec<_> = (0..3).map(|n| outbox_row(n, 10)).collect();
    assert_eq!(fit(&found, 2, BUDGET), 2);
    assert_eq!(fit(&found, 5, BUDGET), 3);
    assert_eq!(fit(&[], 500, BUDGET), 0);
}

/// `row` with its content taken out, and the content's length in bytes, as
/// the length-first read holds it (#1447).
fn without_content(row: &GraphOutboxRow) -> (GraphOutboxRow, usize) {
    let bytes = row.content.len();
    let head = GraphOutboxRow {
        content: String::new(),
        ..row.clone()
    };
    (head, bytes)
}

#[test]
fn the_length_from_the_parts_is_the_encoded_length() {
    // Each varint width of the content's length prefix, and empty content.
    for bytes in [0, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, BUDGET] {
        let row = outbox_row(7, bytes);
        let (head, len) = without_content(&row);
        assert_eq!(row_len(&head, len), row.encoded_len(), "{bytes}");
    }
    // A FORGET row: no content and no tags.
    let forget = GraphOutboxRow {
        kind: GraphOutboxKind::Forget as i32,
        content: String::new(),
        tags: vec![],
        ..outbox_row(8, 0)
    };
    assert_eq!(row_len(&forget, 0), forget.encoded_len());
}

#[test]
fn the_cut_from_lengths_is_the_cut_from_whole_rows() {
    let cases: Vec<Vec<GraphOutboxRow>> = vec![
        (0..5).map(|n| outbox_row(n, 1_572_864)).collect(),
        vec![outbox_row(0, BUDGET), outbox_row(1, 10)],
        vec![outbox_row(0, 10), outbox_row(1, BUDGET)],
        (0..3).map(|n| outbox_row(n, 10)).collect(),
        vec![],
    ];
    for found in &cases {
        let (heads, lens): (Vec<_>, Vec<_>) = found
            .iter()
            .map(|row| {
                let (head, bytes) = without_content(row);
                let len = row_len(&head, bytes);
                (head, len)
            })
            .unzip();
        for limit in [1, 2, 500] {
            assert_eq!(
                fit_lens(&heads, &lens, limit, BUDGET),
                fit(found, limit, BUDGET),
                "{} rows, limit {limit}",
                found.len()
            );
        }
    }
}
