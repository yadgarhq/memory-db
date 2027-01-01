//! Migration 13: `memory.team_id` holds every legal team id (yaadgaar #1523).
//!
//! A legal team id is `yadgar:team:` plus a name of up to 63 characters (75
//! code points). iam-db's `iam_team.id` and the `scope.team_ids` bound
//! (`MAX_TEAM_ID`) are 96. Migration 1 made the column VARCHAR(64), and
//! `CreateMemory` refused a longer `memory.meta.team_id`, so a team whose name
//! is longer than 52 characters could not own a TEAM memory.

mod support;

use support::memory::*;
use support::World;
use yadgar_memory_db::pb::yadgar::common::v1::{ScopeProjectClass, Visibility};

/// 96 code points, the `scope.team_ids` bound. Two-byte characters, so the
/// width is shown in code points, not bytes.
fn widest() -> String {
    let id = format!("yadgar:team:{}", "ی".repeat(84));
    assert_eq!(id.chars().count(), 96);
    id
}

/// The longest id iam mints: a 63-character name.
fn longest_real() -> String {
    let id = format!("yadgar:team:a{}", "b".repeat(62));
    assert_eq!(id.chars().count(), 75);
    id
}

/// A TEAM create whose team id is 75 or 96 code points is stored, and the
/// memory reads back with the whole team id, for the owner and for another
/// member of that team.
#[tokio::test]
async fn a_team_memory_with_the_widest_team_id_round_trips() {
    let world = World::fresh("memory_db_team_id_width").await;
    for team in [longest_real(), widest()] {
        let mut owner = s1();
        owner.team_ids = vec![team.clone()];
        let id = world
            .created(&owner, with_visibility(c1(), Visibility::Team, &team))
            .await;

        let mut member = scope(U2, P_A, ScopeProjectClass::Org);
        member.team_ids = vec![team.clone()];
        for (who, scope) in [("owner", &owner), ("member", &member)] {
            let meta = world
                .get(scope, &id)
                .await
                .unwrap_or_else(|e| panic!("{who} reads the TEAM memory: {e:?}"))
                .meta
                .expect("meta");
            assert_eq!(meta.team_id, team, "{who}: the team id reads back whole");
            assert_eq!(meta.visibility, Visibility::Team as i32, "{who}");
        }
    }
}

/// `team_id` is VARCHAR(96) and keeps its collation, nullability and default.
#[tokio::test]
async fn team_id_is_varchar_96_with_its_collation_kept() {
    let world = World::fresh("memory_db_team_id_shape").await;
    let (data_type, nullable, default, max_length, collation): (
        String,
        String,
        Option<String>,
        Option<i32>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT data_type::text, is_nullable::text, column_default::text, \
         character_maximum_length::int, collation_name::text \
         FROM information_schema.columns \
         WHERE table_schema = current_schema() AND table_name = 'memory' \
         AND column_name = 'team_id'",
    )
    .fetch_one(&world.pool)
    .await
    .expect("memory.team_id");
    assert_eq!(data_type, "character varying");
    assert_eq!(max_length, Some(96), "width");
    assert_eq!(collation.as_deref(), Some("C"), "byte-for-byte ids");
    assert_eq!(nullable, "NO");
    assert_eq!(default.as_deref(), Some("''::character varying"));
}
