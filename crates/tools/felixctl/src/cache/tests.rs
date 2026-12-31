use super::*;

fn change(value: Option<&[u8]>) -> CacheChange {
    CacheChange {
        key: "user-1".into(),
        value: value.map(bytes::Bytes::copy_from_slice),
        offset: 12,
        expires_at_millis: 0,
        skipped_before: 0,
        skip_reason: Default::default(),
    }
}

#[test]
fn a_change_prints_as_offset_key_and_value() {
    assert_eq!(
        change_line(false, "sessions", None, &change(Some(b"in"))),
        b"12\tuser-1\tin"
    );
    assert_eq!(
        change_line(false, "sessions", None, &change(None)),
        b"12\tuser-1\t(deleted)"
    );
    assert_eq!(
        change_line(false, "sessions", Some(2), &change(Some(b"in"))),
        b"2:12\tuser-1\tin"
    );
}

#[test]
fn a_change_as_json_names_its_shard_and_offset() {
    let line = change_line(true, "sessions", Some(2), &change(Some(b"in")));
    let value: serde_json::Value = serde_json::from_slice(&line).expect("json");
    assert_eq!(
        value,
        serde_json::json!({
            "cache": "sessions", "shard": 2, "key": "user-1",
            "offset": 12, "deleted": false, "value": "in",
        })
    );
    let line = change_line(true, "sessions", None, &change(None));
    let value: serde_json::Value = serde_json::from_slice(&line).expect("json");
    assert_eq!(value["deleted"], true);
    assert!(value.get("value").is_none());
}

#[test]
fn prefix_resume_offsets_validate_against_shard_count() {
    use std::collections::BTreeMap;

    assert_eq!(
        resolve_prefix_resume("s", 2, &WatchFromArg::Single(0)).expect("zero"),
        BTreeMap::from([(0, 0), (1, 0)])
    );
    assert_eq!(
        resolve_prefix_resume("s", 1, &WatchFromArg::Single(7)).expect("single shard"),
        BTreeMap::from([(0, 7)])
    );
    assert!(resolve_prefix_resume("s", 2, &WatchFromArg::Single(7)).is_err());
    let per_shard = WatchFromArg::Shards(BTreeMap::from([(0, 5), (1, 12)]));
    assert_eq!(
        resolve_prefix_resume("s", 2, &per_shard).expect("per-shard"),
        BTreeMap::from([(0, 5), (1, 12)])
    );
    let out_of_range = WatchFromArg::Shards(BTreeMap::from([(2, 1)]));
    assert!(resolve_prefix_resume("s", 2, &out_of_range).is_err());
}
