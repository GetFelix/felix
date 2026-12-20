use super::*;
use crate::cluster::tenant_keys::Older;

fn reporter() -> Reporter {
    Reporter {
        client: reqwest::Client::new(),
        base_url: "http://cp".to_string(),
        credential: None,
        node_id: "broker-a".to_string(),
        registration: Box::new(|| Some((3, 1_700))),
        storage_id: Some("a".repeat(32)),
    }
}

fn census(keys_seq: Option<u64>) -> CensusReport {
    CensusReport {
        started_at_millis: 9,
        complete: true,
        incomplete: None,
        keys_seq,
        behind: vec![Behind {
            tenant: "t2".to_string(),
            seq: 4,
        }],
        older: vec![Older {
            kid: "k1".to_string(),
            keyrings: 2,
            offloaded: 1,
        }],
        unsure_tenants: vec!["t3".to_string()],
    }
}

/// The body names the registration, the storage id and the census as the
/// control plane's census call takes them.
#[test]
fn a_census_is_sent_with_its_registration() {
    let body = body(&census(Some(7)), (3, 1_700), &reporter()).expect("a body");
    assert_eq!(
        serde_json::to_value(&body).unwrap(),
        serde_json::json!({
            "incarnation": 3,
            "registered_at_millis": 1_700,
            "storage_id": "a".repeat(32),
            "keys_seq": 7,
            "complete": true,
            "older": [{ "kid": "k1", "keyrings": 2, "offloaded": 1 }],
            "unsure_tenants": ["t3"],
            "behind": [{ "tenant": "t2", "seq": 4 }],
        })
    );
}

/// A census taken before this process applied an answer with a `seq` is
/// not sent: a key copy may come from a restored backup.
#[test]
fn a_census_without_a_keys_seq_is_not_sent() {
    assert!(body(&census(None), (3, 1_700), &reporter()).is_none());
}

/// The census counts offloaded segments by version, so a broker that
/// offloads sends a complete census when it has one.
#[test]
fn a_complete_census_is_sent_complete() {
    let body = body(&census(Some(7)), (3, 1_700), &reporter()).expect("a body");
    assert!(body.complete);
}
