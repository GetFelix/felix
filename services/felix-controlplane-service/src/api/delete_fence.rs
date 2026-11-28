//! A delete answers only once the deleted streams' Raft groups can no longer
//! commit ([`crate::model::StreamDeleteFence`]). Until then a group keeps
//! acknowledging writes that go with it.
use std::time::Duration;

use axum::http::StatusCode;

use super::AppState;
use super::error::{ApiError, api_error};
use crate::model::StreamDeleteFence;

/// How long a delete waits for its fence. Brokers report at their next
/// heartbeat once they applied the delete, so this covers several beats.
pub(crate) const FENCE_WAIT: Duration = Duration::from_secs(20);

const POLL: Duration = Duration::from_millis(50);

/// Wait until no fence that `covers` is left. 503 `deleting` when one is
/// still there after [`FENCE_WAIT`]: the delete stands, and a retry waits on
/// the same fence.
pub(crate) async fn await_fences(
    state: &AppState,
    covers: impl Fn(&StreamDeleteFence) -> bool,
) -> Result<(), ApiError> {
    let deadline = tokio::time::Instant::now() + FENCE_WAIT;
    loop {
        if !pending(state, &covers).await? {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(deleting(
                "deleted, but the old Raft groups have not all stopped yet: they could still \
                 acknowledge writes; retry the delete",
            ));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Whether a fence that `covers` is left.
pub(crate) async fn pending(
    state: &AppState,
    covers: impl Fn(&StreamDeleteFence) -> bool,
) -> Result<bool, ApiError> {
    // The leader's, not this instance's: a delete forwarded from here is
    // applied on the leader first, and its fence may not be here yet.
    let fences = state
        .store
        .confirmed_delete_fences()
        .await
        // Most often a leader change mid-read: the delete stands, retry it.
        .map_err(|err| {
            tracing::warn!(error = %err, "could not read the deletes in progress on the leader");
            api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "could not confirm with the metadata leader whether the deleted groups stopped; retry the delete",
            )
        })?;
    Ok(fences.iter().any(covers))
}

/// 503 `deleting`: retry once the delete's fence completes.
pub(crate) fn deleting(message: &str) -> ApiError {
    api_error(StatusCode::SERVICE_UNAVAILABLE, "deleting", message)
}

#[cfg(test)]
mod tests;
