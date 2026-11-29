//! Starting the target history delete fences read, as soon as the group can.
//!
//! Every member records each shard's stored targets from the first applied
//! entry that needed level 57, so they all start at the same log index. A
//! group whose writes need nothing newer would not reach one until its first
//! delete, and a fence would then miss the targets stored before. So once
//! every member is at the level the leader proposes one entry that needs it.
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::{MetaCommand, RaftStore};
use crate::model::{ShardKind, StreamKey};

const RETRY: Duration = Duration::from_secs(5);

impl RaftStore {
    /// Propose a level-57 entry once the group can take it, then stop. The
    /// entry is a stop report naming no fence, which changes nothing.
    pub fn spawn_target_history_start(
        self: &Arc<Self>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let store = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                if store.machine.levels_used() >= super::STREAM_FENCE_LEVEL {
                    return;
                }
                if store.handle.confirm_leadership().await
                    && store
                        .group_level()
                        .await
                        .is_ok_and(|level| level >= super::STREAM_FENCE_LEVEL)
                {
                    let mark = MetaCommand::RecordStreamStopped {
                        node_id: String::new(),
                        kind: ShardKind::Stream,
                        key: StreamKey {
                            tenant_id: String::new(),
                            namespace: String::new(),
                            stream: String::new(),
                        },
                        incarnation: 0,
                    };
                    if let Err(err) = store.propose(mark).await {
                        tracing::debug!(error = %err, "target history not started yet");
                    }
                }
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(RETRY) => {}
                }
            }
        })
    }
}
