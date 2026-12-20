//! Starting the tenant key counter once every member keeps it.
//!
//! A broker reports a census only with the `seq` of a key answer, and an
//! answer carries one only once the counter has started. Every key add
//! raises it from then on, so no version is replaced without a `seq`. A
//! fleet that rotates nothing after the upgrade would otherwise never get
//! one, so once every member is at level 66 the leader starts it.
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::{MetaCommand, RaftGroup};

const RETRY: Duration = Duration::from_secs(5);

impl RaftGroup {
    /// Propose the counter's start once the group can take it, then stop.
    /// A second start changes nothing, so two leaders at once are harmless.
    /// Stops when `shutdown` is cancelled.
    pub fn spawn_key_counter_start(
        self: &Arc<Self>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let store = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                if store.machine.store().tenant_keys_seq().await > 0 {
                    return;
                }
                if store.handle.confirm_leadership().await
                    && store
                        .group_level()
                        .await
                        .is_ok_and(|level| level >= super::TENANT_KEY_REPORTS_LEVEL)
                    && let Err(err) = store.propose(MetaCommand::StartTenantKeyCounter {}).await
                {
                    tracing::debug!(error = %err, "tenant key counter not started yet");
                }
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(RETRY) => {}
                }
            }
        })
    }
}
