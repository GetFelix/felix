//! What a subscription handle reads from.
//!
//! A subscription with an `end` is the Rust client's bounded range, which is
//! not followed across a shard move: resubscribing would drop the bound. Both
//! kinds sit behind one handle so C has one subscription type.

use std::sync::Arc;

use anyhow::Result;
use felix_client::{
    Client, ClusterSubscription, Event, StartPosition, Subscription, SubscriptionDropped,
    SubscriptionLagged, SubscriptionLost,
};

pub(crate) enum Feed {
    Followed(ClusterSubscription),
    Range(Subscription),
}

impl Feed {
    /// Open a followed subscription, or a range when `end` is given. A range
    /// without a `start` begins at the live tail, as a subscription does.
    pub(crate) async fn open(
        client: &Arc<Client>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: Option<StartPosition>,
        end: Option<u64>,
    ) -> Result<Self> {
        match end {
            Some(end) => client
                .subscribe_range(
                    tenant_id,
                    namespace,
                    stream,
                    shard,
                    start.unwrap_or(StartPosition::Latest),
                    end,
                )
                .await
                .map(Self::Range),
            None => client
                .subscribe_shard(tenant_id, namespace, stream, shard, start)
                .await
                .map(Self::Followed),
        }
    }

    pub(crate) async fn next_event(&mut self) -> Result<Option<Event>> {
        match self {
            Self::Followed(subscription) => subscription.next_event().await,
            Self::Range(subscription) => subscription.next_event().await,
        }
    }

    /// Whether `err`, from [`Self::next_event`], ended the feed for good.
    ///
    /// Reading on after one of these finds a closed queue, which reads as a
    /// clean end. A followed subscription returns a loss or a drop only when it
    /// has no offset to resume from; its other errors are failed resubscribes,
    /// which the next read tries again.
    pub(crate) fn ended_by(&self, err: &anyhow::Error) -> bool {
        match self {
            Self::Range(_) => true,
            Self::Followed(_) => err.chain().any(|cause| {
                cause.is::<SubscriptionDropped>()
                    || cause.is::<SubscriptionLagged>()
                    || cause.is::<SubscriptionLost>()
            }),
        }
    }

    pub(crate) fn start_offset(&self) -> Option<u64> {
        match self {
            Self::Followed(subscription) => subscription.start_offset(),
            Self::Range(subscription) => subscription.start_offset(),
        }
    }

    pub(crate) fn live_offset(&self) -> Option<u64> {
        match self {
            Self::Followed(subscription) => subscription.live_offset(),
            Self::Range(subscription) => subscription.live_offset(),
        }
    }

    pub(crate) fn queue_capacity(&self) -> Option<u32> {
        match self {
            Self::Followed(subscription) => subscription.queue_capacity(),
            Self::Range(subscription) => subscription.queue_capacity(),
        }
    }

    pub(crate) fn stream_deleted(&self) -> bool {
        match self {
            Self::Followed(subscription) => subscription.stream_deleted(),
            Self::Range(subscription) => subscription.stream_deleted(),
        }
    }

    /// A range is never followed, so it has no moves or reconnects to count.
    pub(crate) fn moves(&self) -> u64 {
        match self {
            Self::Followed(subscription) => subscription.moves(),
            Self::Range(_) => 0,
        }
    }

    pub(crate) fn reconnects(&self) -> u64 {
        match self {
            Self::Followed(subscription) => subscription.reconnects(),
            Self::Range(_) => 0,
        }
    }

    /// Whether a range delivered everything below its `end`. Never true for a
    /// subscription opened without one.
    pub(crate) fn reached_end(&self) -> bool {
        match self {
            Self::Followed(_) => false,
            Self::Range(subscription) => subscription.reached_end(),
        }
    }
}
