//! The report as it crosses the wire between a broker and `felixctl`.

use crate::log::Index;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use super::*;
use crate::disk_log::CarriedFloor;
use crate::raft_log::LogPoint;

fn copy(path: &str, rotated_by: Option<RotatedBy>, floor: Option<CarriedFloor>) -> CopyRead {
    CopyRead {
        path: PathBuf::from(path),
        copy: Some(7),
        epoch: Some(EpochFile {
            incarnation: 3,
            bases: vec![
                EpochBase {
                    base_last: None,
                    first_index: 1,
                    first_offset: None,
                    lost_end: None,
                },
                EpochBase {
                    base_last: Some(EpochLogId {
                        index: 40,
                        epoch: 1,
                        term: 2,
                    }),
                    first_index: 1_000,
                    first_offset: None,
                    lost_end: None,
                },
            ],
        }),
        last: Some(LogPoint {
            term: 4,
            index: Index::new(1_200),
        }),
        next_offset: None,
        purged: Some(900),
        committed: Some(1_150),
        vote: Some(4),
        reserved: Some(5_000),
        reserved_offset: None,
        floor,
        rotated_by,
        terms: BTreeMap::from([(40, Some(2)), (1_200, Some(4)), (2_000, None)]),
        ends: BTreeMap::new(),
    }
}

fn report() -> BrokerReport<Arc<str>> {
    let floor = CarriedFloor {
        offset: 950,
        floor: 920,
        headers: Bytes::from_static(b"trim-headers"),
    };
    BrokerReport {
        leads: true,
        names: BTreeSet::from([Arc::from("broker-a"), Arc::from("broker-b")]),
        memberships: Some(vec![BTreeSet::from([
            (Arc::from("broker-a"), 7),
            (Arc::from("broker-b"), 9),
        ])]),
        copies: BrokerCopies {
            current: copy("/data/current", None, Some(floor)),
            kept: vec![
                copy("/data/kept-1", Some(RotatedBy::PowerCut { to: 8 }), None),
                copy("/data/kept-2", Some(RotatedBy::Restore), None),
            ],
        },
    }
}

/// **A report survives the wire field for field**: the epoch bases, floor
/// with its headers, both rotation causes, and probed terms (absent entries
/// included) all come back as they were read.
#[test]
fn a_report_round_trips_through_json() {
    let sent = report();
    let wire = WireReport::from(&sent);
    assert_eq!(wire.version, REPORT_VERSION);
    let json = serde_json::to_string(&wire).expect("encode");
    let decoded: WireReport = serde_json::from_str(&json).expect("decode");
    assert_eq!(decoded, wire);

    let received = BrokerReport::<String>::try_from(decoded).expect("same version");
    assert!(received.leads);
    assert_eq!(
        received.names,
        BTreeSet::from(["broker-a".to_string(), "broker-b".to_string()])
    );
    assert_eq!(
        received.memberships,
        Some(vec![BTreeSet::from([
            ("broker-a".to_string(), 7),
            ("broker-b".to_string(), 9),
        ])])
    );
    assert_eq!(received.copies, sent.copies);
}

/// **The rotation cause is spelled in snake case on the wire**, so a reader
/// in another build or language sees `power_cut` and `restore`.
#[test]
fn rotation_causes_have_stable_names() {
    let wire = WireReport::from(&report());
    let json = serde_json::to_value(&wire).expect("encode");
    assert_eq!(
        json["kept"][0]["rotated_by"],
        serde_json::json!({ "power_cut": { "to": 8 } })
    );
    assert_eq!(json["kept"][1]["rotated_by"], serde_json::json!("restore"));
    assert_eq!(json["current"]["rotated_by"], serde_json::Value::Null);
}

/// **A report of another version is refused, naming both versions**, rather
/// than read as this layout.
#[test]
fn a_report_of_another_version_is_refused() {
    let mut wire = WireReport::from(&report());
    wire.version = REPORT_VERSION + 1;
    let err = BrokerReport::<String>::try_from(wire).expect_err("other version");
    assert_eq!(err, VersionMismatch(REPORT_VERSION + 1));
    assert_eq!(
        err.to_string(),
        format!(
            "report version {} is not {REPORT_VERSION}",
            REPORT_VERSION + 1
        )
    );
}

/// **A report from a build that predates memberships, kept copies and probed
/// terms still decodes**, with those read as absent.
#[test]
fn optional_report_fields_default_when_missing() {
    let json = serde_json::json!({
        "version": REPORT_VERSION,
        "leads": false,
        "names": ["broker-a"],
        "current": {
            "path": "/data/current",
            "copy": null,
            "epoch": null,
            "last": null,
            "purged": null,
            "committed": null,
            "vote": null,
            "reserved": null,
            "floor": null,
            "rotated_by": null
        }
    });
    let wire: WireReport = serde_json::from_value(json).expect("decode");
    assert_eq!(wire.memberships, None);
    assert!(wire.kept.is_empty());
    assert!(wire.current.terms.is_empty());
    let report = BrokerReport::<String>::try_from(wire).expect("report");
    assert_eq!(report.copies.current.path, PathBuf::from("/data/current"));
    assert_eq!(report.copies.current.epoch, None);
}

/// A reservation's offset crosses the wire, and a report without one, from
/// a broker that predates it, is the same bytes as before and reads back
/// as none.
#[test]
fn a_reservations_offset_is_carried_and_optional() {
    let mut read = copy("/data/a", None, None);
    let without = serde_json::to_value(WireCopy::from(&read)).expect("json");
    assert!(without.get("reserved_offset").is_none());
    let back: WireCopy = serde_json::from_value(without).expect("old report");
    assert_eq!(CopyRead::from(back).reserved_offset, None);

    read.reserved_offset = Some(5_100);
    let with = serde_json::to_value(WireCopy::from(&read)).expect("json");
    assert_eq!(with["reserved_offset"], 5_100);
    let back: WireCopy = serde_json::from_value(with).expect("report");
    assert_eq!(CopyRead::from(back), read);
}

/// A copy's next offsets cross the wire, and a report without them is the
/// same bytes as before they existed.
#[test]
fn a_copys_next_offsets_are_carried_and_optional() {
    let mut read = copy("/data/a", None, None);
    let without = serde_json::to_value(WireCopy::from(&read)).expect("json");
    assert!(without.get("next_offset").is_none());
    assert!(without.get("ends").is_none());
    let back = CopyRead::from(serde_json::from_value::<WireCopy>(without).expect("old report"));
    assert_eq!((back.next_offset, back.ends.len()), (None, 0));

    read.next_offset = Some(1_100);
    read.ends = BTreeMap::from([(40, 38), (1_200, 1_100)]);
    let with = serde_json::to_value(WireCopy::from(&read)).expect("json");
    assert_eq!(with["next_offset"], 1_100);
    let back: WireCopy = serde_json::from_value(with).expect("report");
    assert_eq!(CopyRead::from(back), read);
}

/// **A report inside an internally tagged enum decodes with its probed
/// indexes.** The control plane forwards reports to its metadata leader that
/// way, and serde decodes such an enum from a buffer that gives map keys
/// back as strings.
#[test]
fn a_report_in_a_tagged_enum_keeps_its_probed_indexes() {
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(tag = "op", rename_all = "snake_case")]
    enum Forwarded {
        Reports { report: WireReport },
    }

    let mut read = copy("/data/a", None, None);
    read.terms = BTreeMap::from([(40, Some(2)), (u64::MAX, None)]);
    read.ends = BTreeMap::from([(40, 38)]);
    let wire = WireReport {
        current: WireCopy::from(&read),
        ..WireReport::from(&report())
    };
    let direct = serde_json::to_vec(&wire).expect("json");
    let bytes = serde_json::to_vec(&Forwarded::Reports {
        report: wire.clone(),
    })
    .expect("json");
    let Forwarded::Reports { report: back } = serde_json::from_slice(&bytes).expect("forwarded");
    assert_eq!(back, wire);
    // The bytes are the ones a report had before.
    assert_eq!(serde_json::to_vec(&back).expect("json"), direct);
    assert!(String::from_utf8_lossy(&direct).contains(r#""terms":{"40":2,"#));

    // Only an index is a key.
    for key in ["+40", "-1", "4 0", "", "18446744073709551616"] {
        let mut value = serde_json::to_value(&wire).expect("json");
        value["current"]["terms"] = serde_json::json!({ key: 2 });
        assert!(
            serde_json::from_value::<WireReport>(value).is_err(),
            "{key:?} was read as an index"
        );
    }
}
