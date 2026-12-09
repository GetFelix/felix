//! The futures every group keeps for its life. A broker holds one of each
//! per member, so their size is per-member memory.

use super::*;

fn size4<A, B, C, D, R>(_: impl Fn(A, B, C, D) -> R) -> usize {
    std::mem::size_of::<R>()
}

fn size5<A, B, C, D, E, R>(_: impl Fn(A, B, C, D, E) -> R) -> usize {
    std::mem::size_of::<R>()
}

#[cfg(not(feature = "testing"))]
fn size8<A, B, C, D, E, F, G, H, R>(_: impl Fn(A, B, C, D, E, F, G, H) -> R) -> usize {
    std::mem::size_of::<R>()
}

#[cfg(feature = "testing")]
fn size8<A, B, C, D, E, F, G, H, I, R>(_: impl Fn(A, B, C, D, E, F, G, H, I) -> R) -> usize {
    std::mem::size_of::<R>()
}

#[test]
fn per_group_futures_stay_small() {
    let lead = size4(crate::raft::lead::run);
    let driver = size5(crate::raft::group::driver::run::<Arc<crate::raft::group::Group>>);
    let propose = size8(crate::raft::propose::run);
    eprintln!("per-group futures: lead {lead} B, driver {driver} B, propose {propose} B");
    // Boxing a membership pass took the driver from 12.5 KB to 2.4 KB, and
    // boxing the renewal and the write took propose from 4.6 KB to 0.6 KB.
    assert!(lead <= 1024, "lead::run is {lead} B");
    assert!(driver <= 4096, "driver::run is {driver} B");
    assert!(propose <= 1024, "propose::run is {propose} B");
}
