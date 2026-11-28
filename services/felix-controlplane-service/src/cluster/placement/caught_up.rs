//! The clock a placement pass reads the cluster as of.

/// The instant a pass plans as of, on the store's clock.
///
/// A trait so a test can plan with no clock at all ([`NothingCaughtUp`]).
/// Without one, no broker counts as lost, a young cluster does not wait for
/// its brokers, and no operator move of a Raft leader is timed.
pub trait CaughtUp {
    /// The store's clock when the pass read the catalog. Node heartbeats and
    /// a move's start are stamped on the same clock.
    fn as_of_millis(&self) -> Option<u64> {
        None
    }
}

/// No clock: what a test plans with when time plays no part.
pub struct NothingCaughtUp;

impl CaughtUp for NothingCaughtUp {}

/// The store's clock as one pass read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsOf(pub u64);

impl CaughtUp for AsOf {
    fn as_of_millis(&self) -> Option<u64> {
        Some(self.0)
    }
}
