//! Conditional head trims through a [`Connection`].

use std::sync::atomic::Ordering;

use anyhow::Result;
use bytes::Bytes;
use felix_wire::{ErrorCode, Message, PublishRefusalReason, RetryClass};

use super::Connection;
use crate::BrokerError;
use crate::trim::ConditionalTrim;

impl Connection {
    /// Hide the records of `shard` below `before`, only if the shard's next
    /// offset is exactly `expected_offset`. Afterwards a read below the floor
    /// is refused with a [`crate::SubscribeCursorError`] (`TooOld`) naming the
    /// floor, and `headers`, if given, come back on it as `trim_headers`.
    ///
    /// The trim is a record of its own and lands at `expected_offset`, so
    /// `before` can be at most that. A `before` at or below the current floor
    /// writes nothing and answers with the floor, but only when the tail
    /// matches. Needs the `stream.trim` permission, and a durable stream
    /// without atomic commits.
    ///
    /// A stale tail is an answer, not an error: [`ConditionalTrim::Refused`]
    /// carries the tail, and nothing was written. Every other refusal is a
    /// [`crate::BrokerError`]. `feature_not_enabled` means the fleet has not
    /// finalized head trims, and is not worth retrying until it has.
    /// `stream_has_commits` is final unless its reason is `commit_in_flight`,
    /// when nothing was written and the trim can be sent again.
    /// `unacknowledged` (`trim_timed_out`) or an [`crate::outcome_unknown`]
    /// error (`AckLost` / `OutcomeUnknown`) is ambiguous: the trim may have
    /// been written, and the same call again is safe. If it landed, it is
    /// answered `Refused` with the current tail (one past the trim if nothing
    /// else was written since), or `Trimmed` with no offset if the floor
    /// already stood at or past `before`. Read the shard's earliest offset to
    /// tell the two apart.
    ///
    /// Bound to this broker: a shard led elsewhere is refused with a
    /// [`crate::NotLeaderError`], which a [`crate::Client`] follows.
    /// [`felix_wire::FEATURE_HEAD_TRIM`] is in the baseline, so the client
    /// always sends the trim; a broker that has not finalized `head_trim`
    /// refuses it with `feature_not_enabled`.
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
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        let message = Message::TrimBefore {
            tenant_id: tenant_id.to_owned(),
            namespace: namespace.to_owned(),
            stream: stream.to_owned(),
            shard,
            before,
            expected_offset,
            headers: headers.map(Bytes::copy_from_slice),
            request_id,
        };
        match self
            .write_round_trip(message, request_id, "trim_before refused")
            .await?
        {
            Message::TrimOk { offset, oldest, .. } => {
                Ok(ConditionalTrim::Trimmed { offset, oldest })
            }
            Message::PublishRefused {
                reason: PublishRefusalReason::OffsetMismatch { tail },
                ..
            } => Ok(ConditionalTrim::Refused { tail }),
            // Only a stale tail is a trim's refusal. Any other reason is the
            // broker misusing the frame, and a `PublishRefused` would tell a
            // caller its producer is finished.
            Message::PublishRefused {
                reason, message, ..
            } => Err(BrokerError::new(
                ErrorCode::InvalidRequest,
                RetryClass::Fatal,
                format!("trim_before got a publish refusal ({reason:?}): {message}"),
            )
            .into()),
            Message::PublishError {
                message,
                code,
                retry,
                detail,
                ..
            } => {
                let uncoded = code.is_none();
                let refusal =
                    crate::error::refused("trim_before refused", message, code, retry, detail);
                // A coded refusal says what happened; an uncoded one says
                // nothing about whether the trim landed.
                Err(if uncoded {
                    crate::answer::lost(format!("{refusal:#}"))
                } else {
                    refusal
                })
            }
            other => Err(crate::answer::lost(format!(
                "unexpected answer to trim_before: {:?}",
                std::mem::discriminant(&other)
            ))),
        }
    }
}
