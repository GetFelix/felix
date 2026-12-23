//! One stream shard in memory: its subscribers, its replay ring, and the
//! batches fanned out to them.
//!
//! [`StreamState`] is the per-shard core the publish path appends to and
//! subscribers register with. Each subscriber has its own queue, bounded by
//! entries and by bytes, and [`SubQueuePolicy`] decides what a full one costs, so a slow subscriber
//! never slows the publisher. A [`DeliveryEnvelope`] is shared by every
//! subscriber and encodes its frame once.

mod budget;
mod catch_up;
mod committed;
mod delivery;
mod producers;
mod ring;
mod state;
mod stats;
mod subscription;

pub use committed::{ANSWERED_AHEAD, ReadBound, ReadBounds};
pub use delivery::{DeliveryEnvelope, FrameShape, SubQueuePolicy};
pub use stats::{SubscriberOwner, SubscriberStats};
pub use subscription::{SubscriberDrops, Subscription, SubscriptionGuard, SubscriptionReceiver};

pub use budget::HeldBytes;
pub(crate) use budget::{QueueBytes, SubscriberBytes};
pub(crate) use catch_up::CatchUp;
pub(crate) use committed::{HeldBatch, Pass, ReadSource, TrimRecord};
pub(crate) use delivery::QueuedDelivery;
pub(crate) use producers::Sequenced;
pub(crate) use ring::RingBytes;
pub(crate) use state::{CommitInFlight, Rejoin, ScanEnd, StreamState, SubscriberEntry};
pub(crate) use subscription::Lag;
