use super::*;

/// The root sequence a group below its level does not keep is logged once
/// per level, not once per heartbeat.
#[test]
fn an_unkept_root_sequence_is_logged_once_per_level() {
    let logged = OncePerLevel::default();
    assert!(logged.first_at(32));
    assert!(!logged.first_at(32));
    assert!(logged.first_at(31));
    assert!(logged.first_at(32));
    assert!(!logged.first_at(32));
}

/// **A leader that cannot read delete fences answers "none" only below
/// level 57** (#3433). Below it every delete was proposed without a fence,
/// so there is none to wait on; from 57 a delete must not be answered from
/// a guess.
#[test]
fn a_leader_without_the_fence_read_means_no_fence_only_below_57() {
    assert!(
        fences_from(None, STREAM_FENCE_LEVEL - 1)
            .expect("an older leader")
            .is_empty()
    );
    assert!(fences_from(None, STREAM_FENCE_LEVEL).is_err());
    assert!(
        fences_from(
            Some(MetaResponse::DeleteFences { fences: Vec::new() }),
            STREAM_FENCE_LEVEL
        )
        .expect("answered")
        .is_empty()
    );
}
