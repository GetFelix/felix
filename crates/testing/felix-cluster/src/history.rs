//! A list-append history checker, in the style of Jepsen's Elle, and the
//! campaign that feeds it: concurrent clients appending to and reading
//! `Quorum` streams, and putting to and getting `Quorum` cache keys, while a
//! nemesis kills, pauses and partitions brokers, and with
//! [`RandomNemesis::all_faults`] also cuts links, skews clocks, fails
//! fsyncs, moves shards and drains brokers. [`RandomNemesis::adversarial`]
//! overlaps faults, forces failovers, and cuts moves and restarts short.
//!
//! - [`model`]: what a history is.
//! - [`checker`]: the rules, and the report of what broke them.
//! - [`register`]: `Quorum` cache keys as registers, and the stale-read check.
//! - [`linearizable`]: the search that decides whether a cache key's
//!   operations have a legal order.
//! - [`commit`]: atomic commits, and the check that no reader sees part of one.
//! - [`nemesis`]: which fault next, and how to inject and heal it.
//! - [`campaign`]: the run itself, configured from the environment, and
//!   the state dump a failing run prints.
//! - [`group`]: what the clients of a consumer group saw, for the group rules.
//! - `leaders`: rule 21, one leader per generation, read from the broker
//!   logs.
//! - `liveness`: after every heal, the check that each shard serves again.
//! - `subscriber`: one live subscriber per list for the whole run, for the
//!   delivery rules.
//!
//! What each rule means and how to read a violation is in
//! `docs/history-checker.md`.

pub mod campaign;
pub mod checker;
pub mod commit;
mod dump;
pub mod group;
mod leaders;
pub mod linearizable;
mod liveness;
pub mod model;
pub mod nemesis;
pub mod register;
pub mod rng;
mod subscriber;
mod workload;

pub use campaign::Campaign;
pub use checker::{Report, Rule, Violation, check, check_list_append};
pub use model::History;
pub use nemesis::{EveryFamily, Fault, FaultFamily, FaultKind, Nemesis, RandomNemesis};
