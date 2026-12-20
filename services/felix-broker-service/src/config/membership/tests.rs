use super::{election_features, features_for, is_host_port};

#[test]
fn a_client_advertise_address_is_a_host_and_a_port() {
    for good in [
        "10.0.0.5:5000",
        "broker-1.felix:5000",
        "[::1]:5000",
        "localhost:1",
    ] {
        assert!(is_host_port(good), "{good}");
    }
    for bad in [
        "broker-1.felix",
        ":5000",
        "broker:port",
        "broker:70000",
        "::1:5000",
    ] {
        assert!(!is_host_port(bad), "{bad}");
    }
}

/// **A broker with the fence reports `lease_free_reads`**: no leader of this
/// build serves reads on its lease, so the 0.8 baseline holds.
#[test]
fn a_fenced_broker_reports_lease_free_reads() {
    let lease_free = felix_common::fleet::LEASE_FREE_READS.name();
    assert!(features_for(true).contains(lease_free));
    assert!(!features_for(false).contains(lease_free));
}

/// **What a broker reports by default covers the 0.8 baseline**, so the
/// control plane admits it.
#[test]
fn a_default_broker_reports_the_whole_baseline() {
    let reported = super::cluster_features(true, false);
    assert!(felix_common::fleet::below_baseline(&reported).is_empty());
}

/// Every broker of this build names start holders in its reports and keeps
/// a wiped copy from voting, which the control plane needs before it
/// finalizes `joint_fence`.
#[test]
fn a_broker_reports_what_joint_fences_need() {
    let start_holders = felix_common::fleet::START_HOLDERS.name();
    let non_voting = felix_common::fleet::NON_VOTING.name();
    for fences in [true, false] {
        let reported = features_for(fences);
        assert!(reported.contains(start_holders));
        assert!(reported.contains(non_voting));
    }
}

/// Every broker of this build keeps a retired tenant key version it still
/// needs, so the control plane may retire one only once each reports it.
#[test]
fn a_broker_reports_that_it_keeps_a_retired_version_it_needs() {
    let retire = felix_common::fleet::TENANT_KEY_RETIRE.name();
    for fences in [true, false] {
        assert!(features_for(fences).contains(retire));
    }
}

/// A broker offering `ELECTION` says so, that it fences jointly, and that it
/// stands for election; one that does not reports none of them.
#[test]
fn a_broker_offering_election_reports_it() {
    let added: Vec<String> = election_features().collect();
    assert!(added.contains(&felix_common::fleet::PEER_ELECTION.name().to_string()));
    assert!(added.contains(&felix_common::fleet::JOINT_FENCE.name().to_string()));
    assert!(added.contains(&felix_common::fleet::REPLICA_ELECTION.name().to_string()));
    for fences in [false, true] {
        let reported = features_for(fences);
        assert!(added.iter().all(|feature| !reported.contains(feature)));
    }
}

/// **A broker reports `record_headers`**, with or without the fence: replication
/// and forwarding carry the blocks, so a fleet of these can finalize it.
#[test]
fn a_broker_reports_record_headers() {
    let headers = felix_common::fleet::RECORD_HEADERS.name();
    assert!(features_for(true).contains(headers));
    assert!(features_for(false).contains(headers));
}

/// **A broker with the fence says it fences every change of leader**, which
/// placement needs before it promotes a fenced move's destination; one with
/// the fence off says nothing.
#[test]
fn a_broker_reports_fencing_every_change_only_with_the_fence() {
    let every_change = felix_common::fleet::FENCES_EVERY_CHANGE.name();
    assert!(features_for(true).contains(every_change));
    assert!(!features_for(false).contains(every_change));
}
