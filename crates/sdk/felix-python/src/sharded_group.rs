//! One consumer group over every shard of a stream: the record it hands out.

use std::sync::Arc;

use pyo3::prelude::*;

use crate::errors::to_py_err;
use crate::runtime::finish_if_dropped;
use crate::types::{GroupRecord, OwnedGroupRecord};

/// A record claimed through a sharded group, and the shard it came from.
/// Offsets are per shard, so settling it needs both.
#[pyclass(module = "felix", frozen, get_all)]
pub struct ShardedGroupRecord {
    pub shard: u32,
    pub record: Py<GroupRecord>,
}

#[pymethods]
impl ShardedGroupRecord {
    fn __repr__(&self) -> String {
        format!(
            "ShardedGroupRecord(shard={}, offset={})",
            self.shard,
            self.record.get().offset
        )
    }
}

impl ShardedGroupRecord {
    /// The record as the client settles it.
    pub(crate) fn to_client(&self) -> felix_client::ShardedGroupRecord {
        felix_client::ShardedGroupRecord {
            shard: self.shard,
            record: self.record.get().delivery(),
        }
    }
}

/// `ShardedGroup::poll`, handing the records back if the caller stops waiting
/// before it gets them.
pub(crate) async fn poll(
    group: Arc<felix_client::ShardedGroup>,
    max_records: u32,
) -> PyResult<Vec<felix_client::ShardedGroupRecord>> {
    let poller = Arc::clone(&group);
    finish_if_dropped(
        async move { poller.poll(max_records).await },
        |records| async move {
            for record in records.into_iter().flatten() {
                // A failed nack leaves the claim to lapse on its own.
                let _ = group.nack(&record).await;
            }
        },
    )
    .await
    .map_err(to_py_err)
}

/// Records carried off the runtime thread before there is a `Python<'_>`.
pub(crate) struct OwnedShardedGroupRecord(pub felix_client::ShardedGroupRecord);

impl<'py> IntoPyObject<'py> for OwnedShardedGroupRecord {
    type Target = ShardedGroupRecord;
    type Output = Bound<'py, ShardedGroupRecord>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let record = OwnedGroupRecord::from(self.0.record)
            .into_pyobject(py)?
            .unbind();
        Bound::new(
            py,
            ShardedGroupRecord {
                shard: self.0.shard,
                record,
            },
        )
    }
}
