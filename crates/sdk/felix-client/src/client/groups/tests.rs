use super::*;

mod kept_streams;

/// A group with no cursor starts at offset 0, so everything up to the tail is
/// still ahead of it.
#[test]
fn lag_counts_from_the_cursor_or_the_start() {
    let info = GroupInfo {
        committed: Some(4),
        tail: 10,
        in_flight: 0,
        owed: 0,
        dead_letters: 0,
        claims: felix_wire::GroupClaims::Durable,
    };
    assert_eq!(info.lag(), 6);
    assert_eq!(
        GroupInfo {
            committed: None,
            ..info
        }
        .lag(),
        10
    );
}

/// **A refused redrive or discard names itself**, not the dead-letter call a
/// worker makes, so the operator is pointed at the right permission.
#[test]
fn a_refused_dead_letter_change_names_its_operation() {
    assert_eq!(dead_letter_change_refusal(true), "group redrive refused");
    assert_eq!(dead_letter_change_refusal(false), "group discard refused");
}
