use std::path::Path;

use super::*;

const GIB: u64 = 1024 * 1024 * 1024;

fn watch(reserve: u64) -> Watch {
    Watch::new(PathBuf::from("/data"), reserve, Arc::default())
}

fn space(free: u64) -> DiskSpace {
    DiskSpace {
        free,
        usable: 95 * GIB,
        total: 100 * GIB,
    }
}

#[test]
fn with_no_reserve_a_disk_with_nothing_left_refuses_nothing() {
    let mut watch = watch(0);
    for free in [100 * GIB, GIB, 1, 0] {
        watch.saw(space(free));
        assert_eq!(watch.guard.disk_room(), DiskRoom::Enough, "{free} free");
    }
}

#[test]
fn below_the_reserve_new_data_is_refused_until_a_quarter_more_is_free() {
    let mut watch = watch(8 * GIB);
    let mut sees = |free| {
        watch.saw(space(free));
        watch.guard.disk_room()
    };
    assert_eq!(sees(8 * GIB), DiskRoom::Enough);
    assert_eq!(sees(8 * GIB - 1), DiskRoom::Low);
    assert_eq!(sees(10 * GIB - 1), DiskRoom::Low);
    assert_eq!(sees(10 * GIB), DiskRoom::Enough);
    // Not while it was refusing nothing.
    assert_eq!(sees(9 * GIB), DiskRoom::Enough);
}

#[test]
fn with_half_the_reserve_gone_polls_stop_and_resume_with_the_same_margin() {
    let mut watch = watch(8 * GIB);
    let mut sees = |free| {
        watch.saw(space(free));
        watch.guard.disk_room()
    };
    assert_eq!(sees(4 * GIB), DiskRoom::Low);
    assert_eq!(sees(4 * GIB - 1), DiskRoom::HalfGone);
    assert_eq!(sees(5 * GIB - 1), DiskRoom::HalfGone);
    assert_eq!(sees(5 * GIB), DiskRoom::Low);
    // From empty to roomy in one look.
    assert_eq!(sees(0), DiskRoom::HalfGone);
    assert_eq!(sees(50 * GIB), DiskRoom::Enough);
}

#[test]
fn the_warning_is_at_a_twentieth_of_the_volume_and_at_most_five_gibibytes() {
    assert_eq!(warn_below(20 * GIB), GIB);
    assert_eq!(warn_below(1000 * GIB), 5 * GIB);
}

/// The refusal ends on what the broker may write, which never reaches the
/// volume's size when some of it is kept for root.
#[test]
fn a_reserve_has_to_leave_a_way_out_of_the_refusal() {
    let mut watch = watch(76 * GIB);
    let empty = space(95 * GIB);
    assert!(can_lift(76 * GIB, empty));
    watch.saw(space(0));
    watch.saw(empty);
    assert_eq!(watch.guard.disk_room(), DiskRoom::Enough);

    // 1.25 times this fits the volume, and never what is free.
    let mut watch = self::watch(77 * GIB);
    assert!(lifts_at(77 * GIB) < empty.total && !can_lift(77 * GIB, empty));
    watch.saw(space(0));
    watch.saw(empty);
    assert_eq!(watch.guard.disk_room(), DiskRoom::Low);
}

#[tokio::test]
async fn a_reserve_larger_than_the_volume_does_not_start() {
    let dir = tempfile::tempdir().expect("dir");
    let broker = durable_broker(dir.path());
    let stop = CancellationToken::new();
    let refused = start(&broker, u64::MAX / 2, &stop).expect_err("no such volume");
    assert!(
        refused.to_string().contains("FELIX_DISK_RESERVE_BYTES"),
        "{refused}"
    );
}

#[tokio::test]
async fn a_reserve_on_a_root_that_cannot_be_read_does_not_start() {
    let dir = tempfile::tempdir().expect("dir");
    let broker = durable_broker(dir.path());
    std::fs::remove_dir_all(dir.path()).expect("remove");
    let stop = CancellationToken::new();
    start(&broker, 1, &stop).expect_err("a guard it cannot give");
    start(&broker, 0, &stop).expect("only the warning is lost");
}

/// The first look is made before `start` returns, so the broker cannot take
/// a write on a low disk while the watch is still starting.
#[tokio::test]
async fn a_start_on_a_low_disk_refuses_from_the_first_write() {
    let dir = tempfile::tempdir().expect("dir");
    let broker = durable_broker(dir.path());
    let space = DiskSpace::of(dir.path()).expect("space");
    // Above what is free, and small enough for the volume.
    let reserve = space.free + (space.usable - space.free) / 4;
    if !can_lift(reserve, space) {
        return;
    }
    let stop = CancellationToken::new();
    start(&broker, reserve, &stop).expect("start");
    assert_ne!(broker.storage_guard().disk_room(), DiskRoom::Enough);
    stop.cancel();
}

fn durable_broker(root: &Path) -> Broker {
    let storage =
        felix_broker::DurableStorage::open(root, felix_storage::log::LogConfig::default())
            .expect("storage");
    Broker::new(Box::new(felix_storage::EphemeralCache::new())).with_durable_storage(storage)
}
