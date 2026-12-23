use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::{ListOffsetsRequest, TopicName};
use kafka_protocol::protocol::StrBytes;

use super::{Fixture, REMOTE};
use crate::cluster::Placement;

fn request(partition: i32, timestamp: i64) -> ListOffsetsRequest {
    ListOffsetsRequest::default().with_topics(vec![
        ListOffsetsTopic::default()
            .with_name(TopicName(StrBytes::from_static_str("orders.created")))
            .with_partitions(vec![
                ListOffsetsPartition::default()
                    .with_partition_index(partition)
                    .with_timestamp(timestamp),
            ]),
    ])
}

async fn answer(
    client: &mut super::Client,
    partition: i32,
    timestamp: i64,
    version: i16,
) -> (i16, i64, i64) {
    let response = client.call(&request(partition, timestamp), version).await;
    let partition = &response.topics[0].partitions[0];
    (partition.error_code, partition.timestamp, partition.offset)
}

#[tokio::test]
async fn earliest_and_latest_come_from_the_shard_log() {
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    let mut client = fixture.connect();
    assert_eq!(answer(&mut client, 0, -2, 1).await, (0, -1, 0));
    assert_eq!(answer(&mut client, 0, -1, 1).await, (0, -1, 0));

    fixture
        .publish("orders", "created", 0, &["a", "b", "c"])
        .await;
    for version in 1..=7 {
        assert_eq!(
            answer(&mut client, 0, -2, version).await,
            (0, -1, 0),
            "v{version}"
        );
        assert_eq!(
            answer(&mut client, 0, -1, version).await,
            (0, -1, 3),
            "v{version}"
        );
    }
}

/// `latest` is the commit point, not the log's end: a consumer that starts
/// from it must not be handed a position past what is committed.
#[tokio::test]
async fn latest_is_the_commit_point() {
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    fixture
        .publish("orders", "created", 0, &["a", "b", "c"])
        .await;
    fixture.cluster.commit_until("created", 0, 1);
    let mut client = fixture.connect();
    assert_eq!(answer(&mut client, 0, -1, 1).await, (0, -1, 1));
}

/// A shard that stops serving here between placement and the read is
/// refused, not answered with the log start: a consumer resetting to
/// `latest` would otherwise start from the beginning.
#[tokio::test]
async fn latest_is_refused_once_the_shard_is_not_served_here() {
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    fixture
        .publish("orders", "created", 0, &["a", "b", "c"])
        .await;
    fixture.cluster.stop_serving("created", 0);
    let mut client = fixture.connect();
    let (error, _, _) = answer(&mut client, 0, -1, 1).await;
    assert_eq!(
        error,
        kafka_protocol::ResponseError::NotLeaderOrFollower.code()
    );
}

/// A broker that just took a shard over has no commit point yet. `latest`
/// is refused with a code clients retry, not answered with the log start,
/// which a consumer resetting to `latest` would start from.
#[tokio::test]
async fn latest_is_refused_while_a_new_leader_settles() {
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    fixture
        .publish("orders", "created", 0, &["a", "b", "c"])
        .await;
    fixture.cluster.settle("created", 0);
    let mut client = fixture.connect();
    // `OFFSET_NOT_AVAILABLE` from v5; older clients do not know it.
    for version in 1..=7 {
        let (error, _, _) = answer(&mut client, 0, -1, version).await;
        let expected = if version >= 5 {
            kafka_protocol::ResponseError::OffsetNotAvailable
        } else {
            kafka_protocol::ResponseError::LeaderNotAvailable
        };
        assert_eq!(error, expected.code(), "v{version}");
    }
    // Earliest needs no commit point and is answered.
    assert_eq!(answer(&mut client, 0, -2, 5).await, (0, -1, 0));
}

#[tokio::test]
async fn a_time_finds_the_first_record_at_or_after_it() {
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    fixture.publish("orders", "created", 0, &["a"]).await;
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    let middle = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    fixture.publish("orders", "created", 0, &["b", "c"]).await;

    let mut client = fixture.connect();
    let (error, timestamp, offset) = answer(&mut client, 0, middle, 4).await;
    assert_eq!((error, offset), (0, 1));
    assert!(timestamp >= middle);
    assert_eq!(answer(&mut client, 0, 0, 4).await.2, 0, "before everything");
    assert_eq!(
        answer(&mut client, 0, i64::MAX / 2, 4).await,
        (0, -1, -1),
        "after everything"
    );

    // v7's "max timestamp" names the newest record.
    let (error, _, offset) = answer(&mut client, 0, -3, 7).await;
    assert_eq!((error, offset), (0, 2));
}

#[tokio::test]
async fn offsets_are_only_answered_by_the_leader() {
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    fixture.cluster.place(
        "created",
        0,
        Placement::Remote {
            leader: REMOTE.to_string(),
            replicas: Vec::new(),
        },
    );
    let mut client = fixture.connect();
    assert_eq!(answer(&mut client, 0, -1, 5).await.0, 6);
}

/// A generation-start record is never a timestamp lookup's answer: the latest
/// record is the client record before it, and a time lookup lands on client
/// records only.
#[tokio::test]
async fn lookups_step_over_a_generation_start_record() {
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    fixture.publish("orders", "created", 0, &["a", "b"]).await;
    let marker = fixture.generation_start("orders", "created", 0).await;
    assert_eq!(marker, 2);
    let mut client = fixture.connect();

    let (code, time, offset) = answer(&mut client, 0, -3, 7).await;
    assert_eq!(
        (code, offset),
        (0, 1),
        "the last client record, not the marker"
    );
    assert!(time > 0);
    // Newer than every client record: no answer, rather than the marker.
    assert_eq!(answer(&mut client, 0, time + 1, 7).await, (0, -1, -1));

    // Timestamps are milliseconds; keep `c` clear of the others.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    fixture.publish("orders", "created", 0, &["c"]).await;
    let (_, time_c, offset) = answer(&mut client, 0, -3, 7).await;
    assert_eq!(offset, 3);
    // The first record at or after `c`'s time is `c`, past the marker.
    assert_eq!(answer(&mut client, 0, time_c, 7).await.2, 3);
    assert_eq!(answer(&mut client, 0, -1, 7).await, (0, -1, 4));
}

/// Lookups step over trailing membership and counter records as over a
/// generation-start record: the last record is the client record before
/// them, and `latest` is past them.
#[tokio::test]
async fn lookups_step_over_membership_and_counter_records() {
    use felix_storage::log::RecordMark;
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    fixture.publish("orders", "created", 0, &["a", "b"]).await;
    fixture
        .append_v9(
            "orders",
            "created",
            0,
            &[
                (RecordMark::Membership, "set"),
                (RecordMark::CounterDelta, "add"),
                (RecordMark::CounterCheckpoint, "sums"),
            ],
        )
        .await;
    let mut client = fixture.connect();

    let (code, time, offset) = answer(&mut client, 0, -3, 7).await;
    assert_eq!((code, offset), (0, 1), "the last client record");
    assert_eq!(answer(&mut client, 0, time + 1, 7).await, (0, -1, -1));
    assert_eq!(answer(&mut client, 0, -1, 7).await, (0, -1, 5));
}

/// `earliest` is where reads start after a head trim, and lookups step over
/// the trim record as over a generation-start record.
#[tokio::test]
async fn earliest_is_a_trims_floor() {
    let fixture = Fixture::anonymous().await;
    fixture.stream("orders", "created", 1, true).await;
    fixture
        .publish("orders", "created", 0, &["a", "b", "c"])
        .await;
    assert_eq!(fixture.trim("orders", "created", 0, 2).await, 3);
    let mut client = fixture.connect();
    assert_eq!(answer(&mut client, 0, -2, 7).await, (0, -1, 2));
    assert_eq!(answer(&mut client, 0, -1, 7).await, (0, -1, 4));
    let (code, _, offset) = answer(&mut client, 0, -3, 7).await;
    assert_eq!(
        (code, offset),
        (0, 2),
        "the last client record, not the trim"
    );
}

#[tokio::test]
async fn a_parked_stream_answers_not_leader() {
    let fixture = Fixture::anonymous().await;
    fixture.parked("orders", "created", 1).await;
    let mut client = fixture.connect();
    assert_eq!(answer(&mut client, 0, -1, 1).await.0, 6);
}
