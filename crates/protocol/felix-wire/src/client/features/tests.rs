#[test]
fn a_feature_bit_is_only_supported_when_advertised() {
    assert!(crate::supports_feature(
        crate::FEATURE_TOPOLOGY,
        crate::FEATURE_TOPOLOGY
    ));
    assert!(!crate::supports_feature(0, crate::FEATURE_TOPOLOGY));
}

/// The two feature bits are distinct, and neither implies the other.
#[test]
fn the_feature_bits_do_not_overlap() {
    assert_ne!(crate::FEATURE_TOPOLOGY, crate::FEATURE_REDIRECT);
    assert!(!crate::supports_feature(
        crate::FEATURE_TOPOLOGY,
        crate::FEATURE_REDIRECT
    ));
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_REDIRECT
    ));
}

/// Feature bits say a request *exists*; frame flags select a payload layout.
/// They are separate number spaces, and a new feature must not disturb either
/// the frozen v1 flag set or the bits already handed out.
#[test]
fn cache_delete_is_a_new_feature_bit_and_disturbs_nothing() {
    assert_eq!(
        crate::FEATURE_CACHE_DELETE & (crate::FEATURE_TOPOLOGY | crate::FEATURE_REDIRECT),
        0,
        "the new bit overlaps one already in use",
    );
    assert_eq!(
        crate::FEATURE_CONSUMER_GROUP
            & (crate::FEATURE_TOPOLOGY | crate::FEATURE_REDIRECT | crate::FEATURE_CACHE_DELETE),
        0,
        "the consumer-group bit overlaps one already in use",
    );
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_CACHE_DELETE
    ));
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_CONSUMER_GROUP
    ));
    assert!(!crate::supports_feature(0, crate::FEATURE_CONSUMER_GROUP));
    assert_eq!(
        crate::FEATURE_GROUP_DEAD_LETTERS
            & (crate::FEATURE_TOPOLOGY
                | crate::FEATURE_REDIRECT
                | crate::FEATURE_CACHE_DELETE
                | crate::FEATURE_CONSUMER_GROUP),
        0,
        "the dead-letter bit overlaps one already in use",
    );
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_GROUP_DEAD_LETTERS
    ));
    // Serving groups does not imply serving dead letters: a broker built before
    // these requests existed advertises the first bit and not the second.
    assert!(!crate::supports_feature(
        crate::FEATURE_CONSUMER_GROUP,
        crate::FEATURE_GROUP_DEAD_LETTERS
    ));
    // Silence from a peer that predates negotiation must not be read as support.
    assert!(!crate::supports_feature(0, crate::FEATURE_CACHE_DELETE));
}

/// The watch feature is a new bit: disjoint from every bit already handed out,
/// absent from a silent peer, and never implied by the other cache features.
#[test]
fn cache_watch_is_a_new_feature_bit_and_disturbs_nothing() {
    assert_eq!(
        crate::FEATURE_CACHE_WATCH
            & (crate::FEATURE_TOPOLOGY
                | crate::FEATURE_REDIRECT
                | crate::FEATURE_CACHE_DELETE
                | crate::FEATURE_CONSUMER_GROUP
                | crate::FEATURE_GROUP_DEAD_LETTERS
                | crate::FEATURE_STREAM_SHARDS),
        0,
        "the watch bit overlaps one already in use",
    );
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_CACHE_WATCH
    ));
    // Deleting does not imply watching: a broker built before watches exist
    // advertises the delete bit and not this one.
    assert!(!crate::supports_feature(
        crate::FEATURE_CACHE_DELETE,
        crate::FEATURE_CACHE_WATCH
    ));
    // Silence from a peer that predates negotiation must not be read as support.
    assert!(!crate::supports_feature(0, crate::FEATURE_CACHE_WATCH));
}

/// The retained bit is new, disjoint, and never implied by the watch bit: a
/// broker built when the watch bit meant live-and-resume only must not be
/// asked for retained delivery it would silently not perform.
#[test]
fn cache_watch_retained_is_a_new_feature_bit_and_disturbs_nothing() {
    assert_eq!(
        crate::FEATURE_CACHE_WATCH_RETAINED
            & (crate::FEATURE_TOPOLOGY
                | crate::FEATURE_REDIRECT
                | crate::FEATURE_CACHE_DELETE
                | crate::FEATURE_CONSUMER_GROUP
                | crate::FEATURE_GROUP_DEAD_LETTERS
                | crate::FEATURE_STREAM_SHARDS
                | crate::FEATURE_CACHE_WATCH),
        0,
        "the retained bit overlaps one already in use",
    );
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_CACHE_WATCH_RETAINED
    ));
    assert!(!crate::supports_feature(
        crate::FEATURE_CACHE_WATCH,
        crate::FEATURE_CACHE_WATCH_RETAINED
    ));
    assert!(!crate::supports_feature(
        0,
        crate::FEATURE_CACHE_WATCH_RETAINED
    ));
}

/// The counters bit is new and disjoint, absent from silence, and not implied
/// by any cache feature.
#[test]
fn counters_is_a_new_feature_bit_and_disturbs_nothing() {
    assert_eq!(
        crate::FEATURE_COUNTERS
            & (crate::FEATURE_TOPOLOGY
                | crate::FEATURE_REDIRECT
                | crate::FEATURE_CACHE_DELETE
                | crate::FEATURE_CONSUMER_GROUP
                | crate::FEATURE_GROUP_DEAD_LETTERS
                | crate::FEATURE_STREAM_SHARDS
                | crate::FEATURE_CACHE_WATCH
                | crate::FEATURE_CACHE_WATCH_RETAINED),
        0,
        "the counters bit overlaps one already in use",
    );
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_COUNTERS
    ));
    assert!(!crate::supports_feature(
        crate::FEATURE_CACHE_DELETE | crate::FEATURE_CACHE_WATCH,
        crate::FEATURE_COUNTERS
    ));
    assert!(!crate::supports_feature(0, crate::FEATURE_COUNTERS));
}

/// The bit is new, disjoint, and absent from silence.
#[test]
fn idempotent_producer_is_a_new_feature_bit_and_disturbs_nothing() {
    let older = crate::FEATURE_TOPOLOGY
        | crate::FEATURE_REDIRECT
        | crate::FEATURE_CACHE_DELETE
        | crate::FEATURE_CONSUMER_GROUP
        | crate::FEATURE_GROUP_DEAD_LETTERS
        | crate::FEATURE_STREAM_SHARDS
        | crate::FEATURE_CACHE_WATCH
        | crate::FEATURE_CACHE_WATCH_RETAINED
        | crate::FEATURE_COUNTERS;
    assert_eq!(crate::FEATURE_IDEMPOTENT_PRODUCER & older, 0);
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_IDEMPOTENT_PRODUCER
    ));
    assert!(!crate::supports_feature(
        older,
        crate::FEATURE_IDEMPOTENT_PRODUCER
    ));
    assert!(!crate::supports_feature(
        0,
        crate::FEATURE_IDEMPOTENT_PRODUCER
    ));
}

/// The cache-shards bit is new and disjoint, absent from silence, and not
/// implied by the stream-shards bit: a broker that only knows `stream_shards`
/// has no arm for `cache_shards`.
#[test]
fn cache_shards_is_a_new_feature_bit_and_disturbs_nothing() {
    let older = crate::FEATURE_TOPOLOGY
        | crate::FEATURE_REDIRECT
        | crate::FEATURE_CACHE_DELETE
        | crate::FEATURE_CONSUMER_GROUP
        | crate::FEATURE_GROUP_DEAD_LETTERS
        | crate::FEATURE_STREAM_SHARDS
        | crate::FEATURE_CACHE_WATCH
        | crate::FEATURE_CACHE_WATCH_RETAINED
        | crate::FEATURE_COUNTERS
        | crate::FEATURE_IDEMPOTENT_PRODUCER;
    assert_eq!(crate::FEATURE_CACHE_SHARDS & older, 0);
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_CACHE_SHARDS
    ));
    assert!(!crate::supports_feature(older, crate::FEATURE_CACHE_SHARDS));
    assert!(!crate::supports_feature(0, crate::FEATURE_CACHE_SHARDS));
}

#[test]
fn error_codes_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_ERROR_CODES;
    assert_eq!(crate::FEATURE_ERROR_CODES & others, 0);
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_ERROR_CODES
    ));
}

#[test]
fn shard_moved_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_SHARD_MOVED;
    assert_eq!(crate::FEATURE_SHARD_MOVED & others, 0);
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_SHARD_MOVED
    ));
}

#[test]
fn sequence_reused_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_SEQUENCE_REUSED;
    assert_eq!(crate::FEATURE_SEQUENCE_REUSED & others, 0);
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_SEQUENCE_REUSED
    ));
    assert!(!crate::supports_feature(0, crate::FEATURE_SEQUENCE_REUSED));
}

#[test]
fn stream_publish_window_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_STREAM_PUBLISH_WINDOW;
    assert_eq!(crate::FEATURE_STREAM_PUBLISH_WINDOW & others, 0);
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_STREAM_PUBLISH_WINDOW
    ));
}

#[test]
fn shard_owners_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_SHARD_OWNERS;
    assert_eq!(crate::FEATURE_SHARD_OWNERS & others, 0);
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES,
        crate::FEATURE_SHARD_OWNERS
    ));
    assert!(!crate::supports_feature(0, crate::FEATURE_SHARD_OWNERS));
}

#[test]
fn group_admin_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_GROUP_ADMIN;
    assert_eq!(crate::FEATURE_GROUP_ADMIN & others, 0);
    // A broker that serves groups from before these requests does not serve
    // them.
    assert!(!crate::supports_feature(
        crate::FEATURE_CONSUMER_GROUP | crate::FEATURE_GROUP_DEAD_LETTERS,
        crate::FEATURE_GROUP_ADMIN
    ));
    assert!(!crate::supports_feature(0, crate::FEATURE_GROUP_ADMIN));
}

#[test]
fn group_claim_control_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_GROUP_CLAIM_CONTROL;
    assert_eq!(crate::FEATURE_GROUP_CLAIM_CONTROL & others, 0);
    // A broker that serves groups from before these requests does not serve
    // them, and would ignore `delay_ms` and `visibility_ms`.
    assert!(!crate::supports_feature(
        crate::FEATURE_CONSUMER_GROUP | crate::FEATURE_GROUP_ADMIN,
        crate::FEATURE_GROUP_CLAIM_CONTROL
    ));
    assert!(!crate::supports_feature(
        0,
        crate::FEATURE_GROUP_CLAIM_CONTROL
    ));
}

#[test]
fn stream_read_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_STREAM_READ;
    assert_eq!(crate::FEATURE_STREAM_READ & others, 0);
    // Serving subscriptions and record times does not imply serving reads.
    assert!(!crate::supports_feature(
        crate::FEATURE_RECORD_TIMESTAMPS | crate::FEATURE_SUBSCRIPTION_LAGGED,
        crate::FEATURE_STREAM_READ
    ));
    assert!(!crate::supports_feature(0, crate::FEATURE_STREAM_READ));
}

#[test]
fn subscribe_queue_is_a_new_feature_bit_and_disturbs_nothing() {
    let others = crate::KNOWN_FEATURES & !crate::FEATURE_SUBSCRIBE_QUEUE;
    assert_eq!(crate::FEATURE_SUBSCRIBE_QUEUE & others, 0);
    assert_eq!(crate::FEATURE_SUBSCRIBE_QUEUE, 0x4000_0000);
    assert!(!crate::supports_feature(
        crate::FEATURE_SUBSCRIPTION_LAGGED,
        crate::FEATURE_SUBSCRIBE_QUEUE
    ));
}

/// **Every feature bit is its own.** The per-bit tests above mask a bit out of
/// `KNOWN_FEATURES`, which two constants sharing a value pass. This lists them
/// all, so a new bit given a value already in use fails here.
#[test]
fn every_feature_bit_is_distinct_and_known() {
    let bits = [
        ("FEATURE_TOPOLOGY", crate::FEATURE_TOPOLOGY),
        ("FEATURE_REDIRECT", crate::FEATURE_REDIRECT),
        ("FEATURE_CACHE_DELETE", crate::FEATURE_CACHE_DELETE),
        ("FEATURE_CONSUMER_GROUP", crate::FEATURE_CONSUMER_GROUP),
        (
            "FEATURE_GROUP_DEAD_LETTERS",
            crate::FEATURE_GROUP_DEAD_LETTERS,
        ),
        ("FEATURE_STREAM_SHARDS", crate::FEATURE_STREAM_SHARDS),
        ("FEATURE_CACHE_WATCH", crate::FEATURE_CACHE_WATCH),
        (
            "FEATURE_CACHE_WATCH_RETAINED",
            crate::FEATURE_CACHE_WATCH_RETAINED,
        ),
        ("FEATURE_COUNTERS", crate::FEATURE_COUNTERS),
        (
            "FEATURE_IDEMPOTENT_PRODUCER",
            crate::FEATURE_IDEMPOTENT_PRODUCER,
        ),
        ("FEATURE_CACHE_SHARDS", crate::FEATURE_CACHE_SHARDS),
        ("FEATURE_ERROR_CODES", crate::FEATURE_ERROR_CODES),
        ("FEATURE_SHARD_MOVED", crate::FEATURE_SHARD_MOVED),
        ("FEATURE_UNSUPPORTED", crate::FEATURE_UNSUPPORTED),
        ("FEATURE_SEQUENCE_REUSED", crate::FEATURE_SEQUENCE_REUSED),
        ("FEATURE_PUBLISH_PIPELINE", crate::FEATURE_PUBLISH_PIPELINE),
        ("FEATURE_ATOMIC_COMMIT", crate::FEATURE_ATOMIC_COMMIT),
        (
            "FEATURE_STREAM_PUBLISH_WINDOW",
            crate::FEATURE_STREAM_PUBLISH_WINDOW,
        ),
        ("FEATURE_ACK_ON_COMMIT", crate::FEATURE_ACK_ON_COMMIT),
        ("FEATURE_GROUP_CONSUMER", crate::FEATURE_GROUP_CONSUMER),
        ("FEATURE_SHARD_OWNERS", crate::FEATURE_SHARD_OWNERS),
        (
            "FEATURE_SUBSCRIPTION_LAGGED",
            crate::FEATURE_SUBSCRIPTION_LAGGED,
        ),
        ("FEATURE_GROUP_SKIPPED", crate::FEATURE_GROUP_SKIPPED),
        ("FEATURE_GROUP_PUBLISHER", crate::FEATURE_GROUP_PUBLISHER),
        ("FEATURE_GROUP_ADMIN", crate::FEATURE_GROUP_ADMIN),
        (
            "FEATURE_CACHE_CONDITIONAL",
            crate::FEATURE_CACHE_CONDITIONAL,
        ),
        (
            "FEATURE_RECORD_TIMESTAMPS",
            crate::FEATURE_RECORD_TIMESTAMPS,
        ),
        (
            "FEATURE_GROUP_CLAIM_CONTROL",
            crate::FEATURE_GROUP_CLAIM_CONTROL,
        ),
        (
            "FEATURE_PUBLISH_CONDITIONAL",
            crate::FEATURE_PUBLISH_CONDITIONAL,
        ),
        ("FEATURE_STREAM_READ", crate::FEATURE_STREAM_READ),
        ("FEATURE_SUBSCRIBE_QUEUE", crate::FEATURE_SUBSCRIBE_QUEUE),
    ];
    let mut seen = 0u32;
    for (name, bit) in bits {
        assert_eq!(bit.count_ones(), 1, "{name} is not a single bit");
        assert_eq!(seen & bit, 0, "{name} reuses a bit already taken");
        seen |= bit;
    }
    assert_eq!(
        seen,
        crate::KNOWN_FEATURES,
        "KNOWN_FEATURES and this list disagree"
    );
}

/// The marker takes the last bit of the first word and is never offered by
/// accident: it is set only alongside an extended word.
#[test]
fn the_extended_marker_is_the_last_bit_and_not_a_known_feature() {
    assert_eq!(crate::FEATURE_EXTENDED, 0x8000_0000);
    assert_eq!(crate::KNOWN_FEATURES & crate::FEATURE_EXTENDED, 0);
    assert_eq!(
        crate::offer_features(crate::KNOWN_FEATURES, 0),
        (crate::KNOWN_FEATURES, None)
    );
    assert_eq!(
        crate::offer_features(crate::FEATURE_TOPOLOGY, 4),
        (crate::FEATURE_TOPOLOGY | crate::FEATURE_EXTENDED, Some(4))
    );
}

/// Inspection is the first extended bit, so it rides the second word and
/// only reaches a peer that set the marker.
#[test]
fn inspect_is_the_first_extended_bit() {
    assert_eq!(crate::FEATURE_INSPECT, 0x0000_0001);
    assert!(crate::supports_feature(
        crate::KNOWN_FEATURES_HI,
        crate::FEATURE_INSPECT
    ));
    assert_eq!(
        crate::offer_features(crate::KNOWN_FEATURES, crate::KNOWN_FEATURES_HI),
        (
            crate::KNOWN_FEATURES | crate::FEATURE_EXTENDED,
            Some(crate::KNOWN_FEATURES_HI)
        )
    );
    // Not the low word's topology bit, which shares the value.
    assert!(!crate::supports_feature(
        crate::peer_features_hi(crate::FEATURE_TOPOLOGY, None),
        crate::FEATURE_INSPECT
    ));
}

/// A word the peer sent without the marker is not counted, and a broker
/// answering a client that did not set it sends no extended word at all.
#[test]
fn an_extended_word_without_the_marker_is_ignored() {
    assert_eq!(
        crate::peer_features_hi(crate::KNOWN_FEATURES, Some(crate::FEATURE_INSPECT)),
        0
    );
    assert_eq!(
        crate::answer_features(
            crate::KNOWN_FEATURES,
            crate::FEATURE_INSPECT,
            crate::KNOWN_FEATURES
        ),
        (crate::KNOWN_FEATURES, None)
    );
    assert_eq!(
        crate::answer_features(
            crate::KNOWN_FEATURES,
            crate::FEATURE_INSPECT,
            crate::KNOWN_FEATURES | crate::FEATURE_EXTENDED
        ),
        (
            crate::KNOWN_FEATURES | crate::FEATURE_EXTENDED,
            Some(crate::FEATURE_INSPECT)
        )
    );
}

/// `stream_deleted` is the second extended bit: it rides the second word, so
/// a client that sends no extended word never sees the message.
#[test]
fn stream_deleted_is_the_second_extended_bit() {
    assert_eq!(crate::FEATURE_STREAM_DELETED, 0x0000_0002);
    assert_ne!(crate::KNOWN_FEATURES_HI & crate::FEATURE_STREAM_DELETED, 0);
    assert!(!crate::supports_feature(
        crate::peer_features_hi(crate::KNOWN_FEATURES, Some(crate::FEATURE_STREAM_DELETED)),
        crate::FEATURE_STREAM_DELETED
    ));
    assert!(crate::supports_feature(
        crate::peer_features_hi(
            crate::KNOWN_FEATURES | crate::FEATURE_EXTENDED,
            Some(crate::FEATURE_STREAM_DELETED)
        ),
        crate::FEATURE_STREAM_DELETED
    ));
}

/// `publish_width` is the third extended bit, advertised only in the second
/// word, so a broker answering a client that sent none never claims it.
#[test]
fn publish_width_is_the_third_extended_bit() {
    assert_eq!(crate::FEATURE_PUBLISH_WIDTH, 0x0000_0004);
    assert_eq!(
        crate::KNOWN_FEATURES_HI
            & !(crate::FEATURE_EXPLICIT_SHARD
                | crate::FEATURE_HEAD_TRIM
                | crate::FEATURE_LEASE_TOKEN
                | crate::FEATURE_PUBLISH_ANSWER_ON_COMPLETION
                | crate::FEATURE_SUBSCRIBE_END
                | crate::FEATURE_ACK_DURABILITY
                | crate::FEATURE_LEADER_CLAIMS
                | crate::FEATURE_SUBSCRIPTION_DROPPED),
        crate::FEATURE_INSPECT | crate::FEATURE_STREAM_DELETED | crate::FEATURE_PUBLISH_WIDTH
    );
    assert_eq!(
        crate::answer_features(crate::KNOWN_FEATURES, crate::FEATURE_PUBLISH_WIDTH, 0),
        (crate::KNOWN_FEATURES, None)
    );
}

/// An explicit shard is the fourth extended bit, advertised only in the
/// second word, so a client that offered none is never told about it.
#[test]
fn explicit_shard_is_the_fourth_extended_bit() {
    assert_eq!(crate::FEATURE_EXPLICIT_SHARD, 0x0000_0008);
    assert_ne!(crate::KNOWN_FEATURES_HI & crate::FEATURE_EXPLICIT_SHARD, 0);
    assert_eq!(
        crate::answer_features(crate::KNOWN_FEATURES, crate::FEATURE_EXPLICIT_SHARD, 0),
        (crate::KNOWN_FEATURES, None)
    );
}

/// Head trim is the fifth extended bit, in the second word only, so a client
/// that offered none is never told about it.
#[test]
fn head_trim_is_the_fifth_extended_bit() {
    assert_eq!(crate::FEATURE_HEAD_TRIM, 0x0000_0010);
    assert_eq!(
        crate::KNOWN_FEATURES_HI,
        crate::FEATURE_INSPECT
            | crate::FEATURE_STREAM_DELETED
            | crate::FEATURE_PUBLISH_WIDTH
            | crate::FEATURE_EXPLICIT_SHARD
            | crate::FEATURE_HEAD_TRIM
            | crate::FEATURE_LEASE_TOKEN
            | crate::FEATURE_PUBLISH_ANSWER_ON_COMPLETION
            | crate::FEATURE_SUBSCRIBE_END
            | crate::FEATURE_ACK_DURABILITY
            | crate::FEATURE_LEADER_CLAIMS
            | crate::FEATURE_SUBSCRIPTION_DROPPED
    );
    assert_eq!(
        crate::answer_features(crate::KNOWN_FEATURES, crate::FEATURE_HEAD_TRIM, 0),
        (crate::KNOWN_FEATURES, None)
    );
}

/// Lease tokens are the sixth extended bit, in the second word only, so a
/// client that offered none is never told about them.
#[test]
fn lease_token_is_the_sixth_extended_bit() {
    assert_eq!(crate::FEATURE_LEASE_TOKEN, 0x0000_0020);
    assert_ne!(crate::KNOWN_FEATURES_HI & crate::FEATURE_LEASE_TOKEN, 0);
    assert_eq!(
        crate::answer_features(crate::KNOWN_FEATURES, crate::FEATURE_LEASE_TOKEN, 0),
        (crate::KNOWN_FEATURES, None)
    );
}

/// Answers on completion are the seventh extended bit, in the second word
/// only, so a client that offered none is never told about them.
#[test]
fn publish_answer_on_completion_is_the_seventh_extended_bit() {
    assert_eq!(crate::FEATURE_PUBLISH_ANSWER_ON_COMPLETION, 0x0000_0040);
    assert_ne!(
        crate::KNOWN_FEATURES_HI & crate::FEATURE_PUBLISH_ANSWER_ON_COMPLETION,
        0
    );
    assert_eq!(
        crate::answer_features(
            crate::KNOWN_FEATURES,
            crate::FEATURE_PUBLISH_ANSWER_ON_COMPLETION,
            0
        ),
        (crate::KNOWN_FEATURES, None)
    );
}

/// A bounded subscription is the eighth extended bit, in the second word
/// only, so a client that offered none is never told about it.
#[test]
fn subscribe_end_is_the_eighth_extended_bit() {
    assert_eq!(crate::FEATURE_SUBSCRIBE_END, 0x0000_0080);
    assert_ne!(crate::KNOWN_FEATURES_HI & crate::FEATURE_SUBSCRIBE_END, 0);
    assert_eq!(
        crate::answer_features(crate::KNOWN_FEATURES, crate::FEATURE_SUBSCRIBE_END, 0),
        (crate::KNOWN_FEATURES, None)
    );
}

/// Ack durability is the ninth extended bit, in the second word only, so a
/// client that offered none is never told about it.
#[test]
fn ack_durability_is_the_ninth_extended_bit() {
    assert_eq!(crate::FEATURE_ACK_DURABILITY, 0x0000_0100);
    assert_ne!(crate::KNOWN_FEATURES_HI & crate::FEATURE_ACK_DURABILITY, 0);
    assert_eq!(
        crate::answer_features(crate::KNOWN_FEATURES, crate::FEATURE_ACK_DURABILITY, 0),
        (crate::KNOWN_FEATURES, None)
    );
}

/// Leader-held claims for new groups are the tenth extended bit. They stay
/// out of the client baseline, so a client that predates them is still let in
/// and its new groups keep durable claims.
#[test]
fn leader_claims_is_the_tenth_extended_bit() {
    assert_eq!(crate::FEATURE_LEADER_CLAIMS, 0x0000_0200);
    assert_ne!(crate::KNOWN_FEATURES_HI & crate::FEATURE_LEADER_CLAIMS, 0);
    assert_eq!(
        crate::CLIENT_BASELINE_FEATURES_HI & crate::FEATURE_LEADER_CLAIMS,
        0
    );
    assert_eq!(
        crate::answer_features(crate::KNOWN_FEATURES, crate::FEATURE_LEADER_CLAIMS, 0),
        (crate::KNOWN_FEATURES, None)
    );
}

/// Reporting a drop on an in-memory stream is the eleventh extended bit. It
/// stays out of the client baseline, so a 0.8 client is still let in and
/// keeps a subscription that carries on past a drop.
#[test]
fn subscription_dropped_is_the_eleventh_extended_bit() {
    assert_eq!(crate::FEATURE_SUBSCRIPTION_DROPPED, 0x0000_0400);
    assert_ne!(
        crate::KNOWN_FEATURES_HI & crate::FEATURE_SUBSCRIPTION_DROPPED,
        0
    );
    assert_eq!(
        crate::CLIENT_BASELINE_FEATURES_HI & crate::FEATURE_SUBSCRIPTION_DROPPED,
        0
    );
    assert_eq!(
        crate::BROKER_BASELINE_FEATURES_HI & crate::FEATURE_SUBSCRIPTION_DROPPED,
        0
    );
}
