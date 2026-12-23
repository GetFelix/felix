use serde_json::json;

use super::*;

fn stream_request(consistency: Option<&str>) -> StreamCreateRequest {
    let mut body = json!({
        "stream": "s", "kind": "Stream", "shards": 1, "retention": {},
        "delivery": "AtLeastOnce", "durable": true
    });
    if let Some(consistency) = consistency {
        body["consistency"] = json!(consistency);
    }
    serde_json::from_value(body).expect("stream request")
}

fn cache_request(consistency: Option<&str>) -> CacheCreateRequest {
    let mut body = json!({"cache": "c", "display_name": "c"});
    if let Some(consistency) = consistency {
        body["consistency"] = json!(consistency);
    }
    serde_json::from_value(body).expect("cache request")
}

#[test]
fn a_new_stream_or_cache_is_quorum_unless_it_says_otherwise() {
    assert_eq!(stream_request(None).consistency, ConsistencyLevel::Quorum);
    assert_eq!(cache_request(None).consistency, ConsistencyLevel::Quorum);
    assert_eq!(
        CacheCreateRequest::default().consistency,
        ConsistencyLevel::Quorum
    );
    assert_eq!(
        stream_request(Some("Leader")).consistency,
        ConsistencyLevel::Leader
    );
    assert_eq!(
        cache_request(Some("Leader")).consistency,
        ConsistencyLevel::Leader
    );
}
