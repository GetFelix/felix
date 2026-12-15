//! Test-only writes that skip the checks a proposal goes through. Not an API.

use super::runtime::GroupRuntime;
use super::types::{Command, ProducerMark};
use crate::ShardKey;
use bytes::Bytes;

/// One record for [`GroupRuntime::write_unchecked`]: its payload and, for
/// an idempotent producer's batch of one record, `(producer_id, sequence)`.
pub type UncheckedRecord = (Bytes, Option<(u64, u64)>);

impl GroupRuntime {
    /// Write `records` to `shard`'s group as entries of their own, at
    /// whatever term this member leads, with no check against the log. For
    /// tests above this crate that need records in the log without a
    /// publish. Returns each record's offset, or `None` if the member does
    /// not lead or a write failed.
    pub async fn write_unchecked(
        &self,
        shard: &ShardKey,
        records: Vec<UncheckedRecord>,
    ) -> Option<Vec<u64>> {
        let group = self.group(shard)?;
        let mut offsets = Vec::new();
        for (payload, mark) in records {
            let producer = mark.map(|(producer_id, sequence)| ProducerMark {
                producer_id,
                sequence,
            });
            let written = group
                .raft()
                .client_write(command(payload, producer))
                .await
                .ok()?;
            offsets.push(written.log_id.index);
        }
        Some(offsets)
    }
}

fn command(payload: Bytes, producer: Option<ProducerMark>) -> Command {
    Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1_700_000_000,
        payload,
        producer,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    }
}
