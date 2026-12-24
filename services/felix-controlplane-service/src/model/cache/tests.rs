use serde_json::json;

use super::*;
use crate::model::ConsistencyLevel;

/// Snapshots, log entries and backups written without the field.
#[test]
fn a_stored_cache_without_consistency_was_created_as_leader() {
    let cache: Cache = serde_json::from_value(json!({
        "tenant_id": "t", "namespace": "n", "cache": "c", "display_name": "c"
    }))
    .expect("stored cache");
    assert_eq!(cache.consistency, ConsistencyLevel::Leader);
}
