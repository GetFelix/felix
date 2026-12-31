//! Conditional head trims, sent to whichever broker leads the shard.

use anyhow::Result;

use super::Client;
use crate::ConditionalTrim;

impl Client {
    /// [`crate::Connection::trim_before`], on whichever broker leads `shard`.
    /// Never forwarded between brokers; this follows the leader's redirect
    /// instead.
    ///
    /// Asked again after a coded `not_leader`, and while an atomic commit on
    /// the stream is in flight (`stream_has_commits` with reason
    /// `commit_in_flight`): the broker answers both before it writes anything.
    /// The client's [`crate::ReconnectPolicy`] bounds it, and the last refusal
    /// is returned when that runs out. A stale tail is returned as
    /// [`ConditionalTrim::Refused`] and never retried. `unacknowledged` or a
    /// lost answer ([`crate::outcome_unknown`]) is returned as it came because
    /// the trim may have landed; repeating the same call is safe.
    #[allow(clippy::too_many_arguments)]
    pub async fn trim_before(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        before: u64,
        expected_offset: u64,
        headers: Option<&[u8]>,
    ) -> Result<ConditionalTrim> {
        self.on_write_shard(
            (
                tenant_id.to_owned(),
                namespace.to_owned(),
                stream.to_owned(),
                shard,
            ),
            |client| async move {
                client
                    .trim_before(
                        tenant_id,
                        namespace,
                        stream,
                        shard,
                        before,
                        expected_offset,
                        headers,
                    )
                    .await
            },
        )
        .await
    }
}
