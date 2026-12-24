use felix_broker::{BrokerError, StorageLimit};
use kafka_protocol::ResponseError;

use super::from_broker;

#[test]
fn read_errors_map_to_what_a_client_should_do_next() {
    let cases = [
        (
            BrokerError::CursorTooOld {
                oldest: 10,
                requested: 2,
                trim_headers: None,
            },
            ResponseError::OffsetOutOfRange,
        ),
        (
            BrokerError::StreamNotFound {
                tenant_id: "t".into(),
                namespace: "n".into(),
                stream: "s".into(),
            },
            ResponseError::UnknownTopicOrPartition,
        ),
        (
            BrokerError::StreamHandleInactive(7),
            ResponseError::NotLeaderOrFollower,
        ),
        (
            BrokerError::Storage("disk".into()),
            ResponseError::KafkaStorageError,
        ),
    ];
    for (err, expected) in cases {
        assert_eq!(from_broker(&err), expected, "{err}");
    }
}

/// A quota is the tenant's to fix, so the client is not told to retry; a low
/// disk is the operator's, and may pass.
#[test]
fn a_storage_refusal_is_retried_only_for_a_low_disk() {
    for (limit, expected) in [
        (StorageLimit::Tenant, ResponseError::PolicyViolation),
        (StorageLimit::Namespace, ResponseError::PolicyViolation),
        (StorageLimit::Disk, ResponseError::KafkaStorageError),
    ] {
        let answered = from_broker(&BrokerError::StorageRefused { limit });
        assert_eq!(answered, expected, "{limit:?}");
        assert_eq!(answered.is_retriable(), limit == StorageLimit::Disk);
    }
}
