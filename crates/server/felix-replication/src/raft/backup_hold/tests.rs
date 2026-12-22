use super::*;

const LENGTH: Duration = Duration::from_secs(600);
const MIB: u64 = 1 << 20;

fn hold() -> BackupHold {
    BackupHold::new(Limits {
        length: LENGTH,
        shard_bytes: 10 * MIB,
        broker_bytes: 25 * MIB,
    })
}

fn check_one(hold: &BackupHold, member: &MemberHold, bytes: u64) -> (Found, bool) {
    let (found, again) = hold.check(&[(member, bytes)]);
    (found[0], again)
}

#[tokio::test(start_paused = true)]
async fn a_hold_ends_a_while_after_the_last_point() {
    let hold = hold();
    let member = Arc::default();
    assert!(hold.build(&member).is_some(), "no point was taken");
    assert!(hold.extend(), "nothing checks the members yet");
    assert!(!hold.extend(), "one task is enough");
    assert!(hold.build(&member).is_none());
    tokio::time::advance(LENGTH - Duration::from_secs(1)).await;
    assert!(hold.build(&member).is_none());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(hold.build(&member).is_some());
}

/// **A snapshot put off is due once the hold lapses**, though openraft asks
/// for none while the cache is quiet, and the checks go on until it is taken.
#[tokio::test(start_paused = true)]
async fn a_member_that_goes_quiet_is_due_when_the_hold_lapses() {
    let hold = hold();
    let (quiet, idle) = (Arc::default(), MemberHold::default());
    assert!(hold.extend());
    assert!(hold.build(&quiet).is_none());
    let (found, again) = hold.check(&[(&quiet, 0), (&idle, 0)]);
    assert!(again && !found[0].due && !found[1].due);
    tokio::time::advance(LENGTH).await;
    for _ in 0..2 {
        let (found, again) = hold.check(&[(&quiet, 0), (&idle, 0)]);
        assert!(found[0].due, "it put a snapshot off");
        assert!(!found[1].due, "it put none off");
        assert!(again);
    }
    drop(hold.build(&quiet).expect("nothing holds it"));
    assert_eq!(check_one(&hold, &quiet, 0), (Found::default(), false));
    assert!(hold.extend(), "the last task was told to stop");
}

/// **Polling the route cannot stop a member's snapshots**, only space them
/// out.
#[tokio::test(start_paused = true)]
async fn a_member_polled_without_end_still_snapshots() {
    let hold = hold();
    let member = Arc::default();
    let mut taken = 0;
    for _ in 0..100 {
        let _ = hold.extend();
        let asked = hold.build(&member);
        let (found, _) = check_one(&hold, &member, 0);
        assert_eq!(found.due, found.ended.is_some());
        if let Some((bound, _)) = found.ended {
            assert_eq!(bound, Bound::Time);
        }
        taken += usize::from(asked.is_some());
        tokio::time::advance(Duration::from_secs(60)).await;
    }
    // One about every twenty minutes of the hundred.
    assert_eq!(taken, 4);
}

/// **Nor can it keep a log growing.** A log that gained what a shard may is
/// let go, and its next hold counts from the size it has then.
#[tokio::test(start_paused = true)]
async fn a_log_that_grew_past_its_bound_is_let_go() {
    let hold = hold();
    let member = Arc::default();
    assert!(hold.extend());
    assert_eq!(check_one(&hold, &member, 100 * MIB).0, Found::default());
    assert_eq!(check_one(&hold, &member, 110 * MIB - 1).0.ended, None);
    assert!(hold.build(&member).is_none());
    let (found, _) = check_one(&hold, &member, 110 * MIB);
    assert_eq!(found.ended, Some((Bound::ShardBytes, 10 * MIB)));
    assert!(found.due);
    let (found, _) = check_one(&hold, &member, 111 * MIB);
    assert_eq!(found.ended, None, "told once");
    assert!(found.due, "until it is taken");
    drop(hold.build(&member).expect("let go"));

    // The purge after the snapshot shrank the log, and the hold is on again.
    assert_eq!(check_one(&hold, &member, 2 * MIB).0, Found::default());
    assert!(hold.build(&member).is_none());
    let (found, _) = check_one(&hold, &member, 12 * MIB);
    assert_eq!(found.ended, Some((Bound::ShardBytes, 10 * MIB)));
}

/// **Many shards under their own bound cannot fill the disk together**: the
/// one that gained most goes first.
#[tokio::test(start_paused = true)]
async fn the_held_logs_together_are_bounded() {
    let hold = hold();
    let members: Vec<MemberHold> = (0..4).map(|_| MemberHold::default()).collect();
    let sized = |sizes: [u64; 4]| -> Vec<(&MemberHold, u64)> {
        members.iter().zip(sizes.map(|mib| mib * MIB)).collect()
    };
    assert!(hold.extend());
    hold.check(&sized([0; 4]));
    let (found, _) = hold.check(&sized([5, 9, 5, 5]));
    assert!(found.iter().all(|found| found.ended.is_none()));
    let (found, _) = hold.check(&sized([6, 9, 5, 5]));
    let ended: Vec<_> = found.iter().map(|found| found.ended).collect();
    assert_eq!(
        ended,
        [None, Some((Bound::BrokerBytes, 9 * MIB)), None, None]
    );
}

/// A later point holds a member for the whole length again, from the log it
/// has then, once the earlier hold is over and what it owed is taken.
#[tokio::test(start_paused = true)]
async fn a_later_point_starts_a_new_hold() {
    let hold = hold();
    let (owing, idle) = (Arc::default(), MemberHold::default());
    assert!(hold.extend());
    assert!(hold.build(&owing).is_none());
    hold.check(&[(&owing, 0), (&idle, 0)]);
    tokio::time::advance(LENGTH).await;
    drop(hold.build(&owing).expect("lapsed"));
    let (_, again) = hold.check(&[(&owing, 0), (&idle, 0)]);
    assert!(!again);
    tokio::time::advance(LENGTH * 5).await;
    assert!(hold.extend());
    assert!(hold.build(&owing).is_none());
    let (found, _) = hold.check(&[(&owing, 50 * MIB), (&idle, 50 * MIB)]);
    assert_eq!(found, [Found::default(); 2]);
}

/// **A point read just after each lapse does not start the bounds over**,
/// whether or not a check saw the lapse: a cron job must not be able to keep
/// a cache from ever snapshotting.
#[tokio::test(start_paused = true)]
async fn points_read_as_each_hold_lapses_cannot_outrun_the_bounds() {
    for checked_at_lapse in [false, true] {
        let hold = hold();
        let member = Arc::default();
        let (mut log, mut taken) = (0, 0);
        for _ in 0..40 {
            let _ = hold.extend();
            // openraft's own request, put off or let through.
            taken += u32::from(hold.build(&member).is_some());
            check_one(&hold, &member, log);
            log += MIB;
            tokio::time::advance(LENGTH + Duration::from_millis(10)).await;
            if checked_at_lapse {
                // The next point lands before the snapshot this asks for.
                check_one(&hold, &member, log);
            }
        }
        assert!(taken >= 10, "{taken} snapshots in 40 holds");
    }
}

/// **Nor the byte bound**: growth adds up over holds that follow at once.
#[tokio::test(start_paused = true)]
async fn growth_adds_up_over_holds_that_follow_at_once() {
    let hold = hold();
    let member = Arc::default();
    let mut ended = Vec::new();
    for round in 0..3 {
        let _ = hold.extend();
        ended.extend(check_one(&hold, &member, round * 5 * MIB).0.ended);
        tokio::time::advance(LENGTH + Duration::from_millis(10)).await;
    }
    assert_eq!(ended, [(Bound::ShardBytes, 10 * MIB)]);
}

/// **A build let through before the hold is waited for**, so the offsets a
/// point takes are read after the snapshot it stores.
#[tokio::test(start_paused = true)]
async fn a_build_under_way_is_waited_for() {
    let hold = hold();
    let member = Arc::default();
    let build = hold.build(&member).expect("no hold");
    let _ = hold.extend();
    let wait = LENGTH / 2;
    tokio::time::timeout(wait, member.built())
        .await
        .expect_err("still building");
    drop(build);
    tokio::time::timeout(wait, member.built())
        .await
        .expect("built");
}
