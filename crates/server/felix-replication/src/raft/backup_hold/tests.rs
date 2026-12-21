use super::*;

const LENGTH: Duration = Duration::from_secs(600);

#[tokio::test(start_paused = true)]
async fn a_hold_ends_a_while_after_the_last_point() {
    let hold = BackupHold::new(LENGTH);
    let mut member = None;
    assert!(!hold.puts_off(&mut member), "no point was taken");
    hold.extend();
    assert!(hold.puts_off(&mut member));
    tokio::time::advance(LENGTH - Duration::from_secs(1)).await;
    assert!(hold.puts_off(&mut member));
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!hold.puts_off(&mut member));
}

/// **Polling the route cannot stop a member's snapshots**, only space them
/// out.
#[tokio::test(start_paused = true)]
async fn a_member_polled_without_end_still_snapshots() {
    let hold = BackupHold::new(LENGTH);
    let mut member = None;
    let mut taken = 0;
    for _ in 0..100 {
        hold.extend();
        taken += usize::from(!hold.puts_off(&mut member));
        tokio::time::advance(Duration::from_secs(60)).await;
    }
    // One every twenty minutes of the hundred.
    assert_eq!(taken, 4);
}

/// A member idle since an earlier point gets the whole hold after a new one.
#[tokio::test(start_paused = true)]
async fn a_later_point_starts_a_new_hold() {
    let hold = BackupHold::new(LENGTH);
    let mut member = None;
    hold.extend();
    assert!(hold.puts_off(&mut member));
    tokio::time::advance(LENGTH * 5).await;
    hold.extend();
    assert!(hold.puts_off(&mut member));
}
