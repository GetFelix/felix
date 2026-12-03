use super::*;

const NOW: i64 = 1_000_000;

#[test]
fn a_jti_is_accepted_once() {
    let mut used = UsedJtis::default();
    assert_eq!(used.claim("i", "a", NOW + 60, NOW, 10), JtiClaim::Claimed);
    assert_eq!(used.claim("i", "a", NOW + 60, NOW, 10), JtiClaim::Replayed);
    assert_eq!(used.claim("i", "b", NOW + 60, NOW, 10), JtiClaim::Claimed);
    // Another issuer's `jti` of the same value is its own.
    assert_eq!(used.claim("j", "a", NOW + 60, NOW, 10), JtiClaim::Claimed);
}

#[test]
fn the_record_is_bounded_and_forgets_only_expired_entries() {
    let mut used = UsedJtis::default();
    assert_eq!(used.claim("i", "a", NOW + 60, NOW, 2), JtiClaim::Claimed);
    assert_eq!(used.claim("i", "b", NOW + 1, NOW, 2), JtiClaim::Claimed);
    assert_eq!(used.claim("i", "c", NOW + 60, NOW, 2), JtiClaim::Full);
    // b's last second has passed, so c takes its place and a stays.
    assert_eq!(
        used.claim("i", "c", NOW + 60, NOW + 2, 2),
        JtiClaim::Claimed
    );
    assert_eq!(
        used.claim("i", "a", NOW + 60, NOW + 2, 2),
        JtiClaim::Replayed
    );
    assert_eq!(used.claim("i", "d", NOW + 60, NOW + 2, 2), JtiClaim::Full);
}

#[test]
fn one_issuer_filling_its_record_does_not_affect_another() {
    let mut used = UsedJtis::default();
    used.claim("noisy", "a", NOW + 60, NOW, 2);
    used.claim("noisy", "b", NOW + 60, NOW, 2);
    assert_eq!(used.claim("noisy", "c", NOW + 60, NOW, 2), JtiClaim::Full);
    assert_eq!(
        used.claim("quiet", "c", NOW + 60, NOW, 2),
        JtiClaim::Claimed
    );
}

#[test]
fn a_jti_is_held_through_the_last_second_its_token_is_accepted() {
    let mut used = UsedJtis::default();
    assert_eq!(used.claim("i", "a", NOW, NOW - 5, 10), JtiClaim::Claimed);
    // exp + skew == now: the token still verifies, so its jti still counts.
    assert_eq!(used.claim("i", "a", NOW, NOW, 10), JtiClaim::Replayed);
}

/// The race between pruning and an exchange: a claim whose token's last
/// second is behind the horizon is refused, because the record may already
/// have dropped an earlier use of it. This holds whatever clock moved the
/// horizon, so a proposer whose clock runs ahead cannot open a replay for a
/// replica whose clock runs behind.
#[test]
fn a_claim_behind_the_horizon_is_refused_even_if_never_seen() {
    let mut used = UsedJtis::default();
    assert_eq!(used.claim("i", "a", NOW + 10, NOW, 10), JtiClaim::Claimed);
    // A proposer ten seconds ahead prunes a.
    assert_eq!(
        used.claim("i", "b", NOW + 60, NOW + 11, 10),
        JtiClaim::Claimed
    );
    assert_eq!(used.export().records.len(), 1);
    // A slow replica still finds a valid and proposes it again with its own
    // clock. It is refused: the horizon never moves back.
    assert_eq!(
        used.claim("i", "a", NOW + 10, NOW + 5, 10),
        JtiClaim::Expired
    );
    assert_eq!(used.export().horizon, NOW + 11);
}

#[test]
fn the_record_round_trips_through_its_export() {
    let mut used = UsedJtis::default();
    used.claim("i", "a", NOW + 60, NOW, 10);
    used.claim("j", "b", NOW + 30, NOW, 10);
    let exported = used.export();
    let mut restored = UsedJtis::import(exported.clone());
    assert_eq!(restored.export(), exported);
    assert_eq!(
        restored.claim("i", "a", NOW + 60, NOW, 10),
        JtiClaim::Replayed
    );
    assert_eq!(
        restored.claim("j", "b", NOW + 30, NOW, 10),
        JtiClaim::Replayed
    );
    // The cap counts restored entries.
    assert_eq!(restored.claim("i", "c", NOW + 60, NOW, 1), JtiClaim::Full);
    // And they still expire.
    assert_eq!(
        restored.claim("j", "c", NOW + 60, NOW + 31, 1),
        JtiClaim::Claimed
    );
}
