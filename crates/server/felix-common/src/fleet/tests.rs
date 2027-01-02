use super::*;

fn set(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| name.to_string()).collect()
}

const ROUTING: FleetFeature = FleetFeature::new("routing");
const FENCE: FleetFeature = FleetFeature::new("fence");

#[test]
fn the_minimum_is_what_every_report_includes() {
    let reports = [
        set(&["a", "b", "c"]),
        set(&["b", "c"]),
        set(&["c", "b", "d"]),
    ];
    assert_eq!(minimum(&reports), set(&["b", "c"]));
}

#[test]
fn a_broker_that_reports_nothing_holds_every_feature_back() {
    // An older broker sends no set at all, which reads as the empty one.
    let reports = [set(&["a", "b"]), set(&[])];
    assert!(minimum(&reports).is_empty());
}

#[test]
fn no_reports_means_no_features() {
    assert!(minimum(std::iter::empty::<&BTreeSet<String>>()).is_empty());
}

#[test]
fn leaving_can_only_raise_the_minimum_and_joining_only_lower_it() {
    let old = set(&["a"]);
    let new = set(&["a", "b"]);
    let with_old = minimum([&new, &new, &old]);
    let without_old = minimum([&new, &new]);
    assert_eq!(with_old, set(&["a"]));
    assert_eq!(without_old, set(&["a", "b"]));
    assert!(with_old.is_subset(&without_old));
}

#[test]
fn missing_names_what_a_joiner_lacks() {
    let required = set(&["a", "b", "c"]);
    assert_eq!(missing(&required, &set(&["b"])), vec!["a", "c"]);
    assert!(missing(&required, &set(&["a", "b", "c", "d"])).is_empty());
}

#[test]
fn a_gate_enables_only_what_the_fleet_has_in_common() {
    let gate = FleetGate::new(["routing", "fence"]);
    assert!(!gate.supports(ROUTING));
    assert_eq!(gate.observe(["routing"]), vec!["routing"]);
    assert!(gate.supports(ROUTING));
    assert!(!gate.supports(FENCE));
}

#[test]
fn a_gate_never_enables_a_feature_this_broker_did_not_report() {
    // Nothing is enabled unless every serving broker reported it, so an
    // answer that includes it is wrong, and trusting it would turn on behaviour
    // this build does not have.
    let gate = FleetGate::new(["routing"]);
    assert!(gate.observe(["fence", "routing"]).contains(&"routing"));
    assert!(!gate.supports(FENCE));
}

#[test]
fn a_lower_heartbeat_answer_does_not_turn_a_feature_off() {
    let gate = FleetGate::new(["routing"]);
    gate.observe(["routing"]);
    assert!(gate.observe(std::iter::empty()).is_empty());
    assert!(gate.supports(ROUTING));
}

#[test]
fn registering_again_starts_from_that_answer() {
    let gate = FleetGate::new(["routing", "fence"]);
    gate.observe(["routing", "fence"]);
    assert_eq!(gate.restart(["fence"]), vec!["routing"]);
    assert!(!gate.supports(ROUTING));
    assert!(gate.supports(FENCE));
}

#[test]
fn this_build_reports_what_it_implements() {
    let gate = FleetGate::for_this_build();
    let names: BTreeSet<String> = IMPLEMENTED.iter().map(|f| f.name().to_string()).collect();
    assert_eq!(gate.reported(), names);
}

#[test]
fn record_headers_is_implemented() {
    assert!(IMPLEMENTED.contains(&RECORD_HEADERS));
    assert!(
        FleetGate::for_this_build()
            .reported()
            .contains("record_headers")
    );
}

#[test]
fn feature_names_are_snake_case() {
    for feature in IMPLEMENTED {
        assert!(
            feature
                .name()
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
            "{feature}"
        );
    }
}

#[test]
fn prerequisites_come_first_and_carry_their_own() {
    for (at, feature) in IMPLEMENTED.iter().enumerate() {
        for needed in prerequisites(feature.name()) {
            let before = IMPLEMENTED.iter().position(|f| f == needed);
            assert!(
                before.is_some_and(|before| before < at),
                "{needed} is listed after {feature}, which needs it"
            );
            for transitive in prerequisites(needed.name()) {
                assert!(
                    prerequisites(feature.name()).contains(transitive),
                    "{feature} needs {needed}, so it also needs {transitive}"
                );
            }
        }
    }
    assert_eq!(prerequisites(MAJORITY_ACK.name()), &[GENERATION_START]);
    assert_eq!(
        prerequisites(LEASE_FREE_READS.name()),
        &[GENERATION_START, MAJORITY_ACK]
    );
}

#[test]
fn a_view_is_adopted_only_after_a_registration_answer() {
    let gate = FleetGate::new([ROUTING.name()]);
    gate.observe([ROUTING.name()]);
    let view = gate.view();
    assert!(view.supports(ROUTING));
    assert!(!view.adopted(), "a heartbeat is not a registration");

    gate.restart([ROUTING.name()]);
    let view = gate.view();
    assert!(view.adopted());
    assert!(view.supports(ROUTING));
    assert!(!view.supports(FENCE));
}

/// Declared so the control plane knows their prerequisites, but no build
/// reports them yet: a finalize finds no broker that has them and is refused.
#[test]
fn election_features_are_declared_and_not_implemented() {
    for feature in [
        JOINT_FENCE,
        REPLICA_ELECTION,
        PEER_ELECTION,
        START_HOLDERS,
        NON_VOTING,
        SHARD_RAFT,
    ] {
        assert!(!IMPLEMENTED.contains(&feature), "{feature}");
        assert!(
            !FleetGate::for_this_build()
                .reported()
                .contains(feature.name())
        );
    }
    assert_eq!(
        prerequisites(JOINT_FENCE.name()),
        &[GENERATION_START, STREAM_INCARNATIONS, CACHE_INCARNATIONS]
    );
    assert_eq!(
        prerequisites(REPLICA_ELECTION.name()),
        &[
            GENERATION_START,
            MAJORITY_ACK,
            LEASE_FREE_READS,
            STREAM_INCARNATIONS,
            CACHE_INCARNATIONS,
            JOINT_FENCE
        ]
    );
}

#[test]
fn a_seeded_gate_knows_what_it_was_seeded_with_and_nothing_else() {
    const TRIM: FleetFeature = FleetFeature::new("trim");
    const CACHES: FleetFeature = FleetFeature::new("caches");
    let reported = [ROUTING.name(), FENCE.name(), TRIM.name()];
    // `caches` is persisted but not reported: a gate only enables what this
    // broker reports.
    let gate = FleetGate::seeded(reported, [ROUTING.name(), CACHES.name()]);
    let view = gate.view();
    assert!(!view.adopted(), "a seed is not a registration");
    assert_eq!(view.decides(ROUTING), Some(true));
    // Not persisted: it may have been finalized since, so it is undecided,
    // though a plain `supports` reads it as off.
    assert_eq!(view.decides(FENCE), None);
    assert!(!view.supports(FENCE));
    // Not reported: the fleet never enables it here.
    assert_eq!(view.decides(CACHES), Some(false));
    assert_eq!(gate.enabled(), vec![ROUTING.name()]);

    // A registration's answer is exact and decides everything.
    gate.restart([FENCE.name()]);
    let view = gate.view();
    assert!(view.adopted());
    assert_eq!(view.decides(FENCE), Some(true));
    assert_eq!(view.decides(ROUTING), Some(false));
    assert_eq!(view.decides(TRIM), Some(false));
}

#[test]
fn an_unseeded_gate_decides_only_once_adopted() {
    let gate = FleetGate::new([ROUTING.name()]);
    assert_eq!(gate.view().decides(ROUTING), None);
    gate.restart(std::iter::empty());
    assert_eq!(gate.view().decides(ROUTING), Some(false));
}

/// There is no upgrade from 0.7, so every version-gated feature a 0.8 build
/// has is baseline. Only the publisher opt-in, the written commit a
/// restored cluster leaves to its operator, and batch entries, which wait
/// for the control plane to plan re-forms in offsets, wait for the fleet.
#[test]
fn the_baseline_is_every_implemented_feature_but_the_publisher_opt_in_written_commit_and_batches() {
    let baseline: BTreeSet<&str> = BASELINE.iter().map(|f| f.name()).collect();
    let implemented: BTreeSet<&str> = IMPLEMENTED.iter().map(|f| f.name()).collect();
    assert_eq!(baseline.len(), BASELINE.len(), "listed twice");
    assert_eq!(
        implemented
            .difference(&baseline)
            .copied()
            .collect::<Vec<_>>(),
        vec![
            ENCRYPTED_STORAGE.name(),
            PUBLISHER_PRINCIPAL.name(),
            RAFT_BATCH_ENTRIES.name(),
            RAFT_CACHE_BATCH_ENTRIES.name(),
            RAFT_WRITTEN_COMMIT.name(),
            STORAGE_QUOTAS.name(),
            STORAGE_REFUSALS.name()
        ],
    );
    assert!(baseline.is_subset(&implemented));
}

#[test]
fn a_gate_has_its_baseline_on_before_any_registration_and_keeps_it() {
    let gate = FleetGate::for_this_build();
    let view = gate.view();
    assert!(!view.adopted());
    for feature in BASELINE {
        assert!(view.supports(*feature), "{feature}");
        assert_eq!(view.decides(*feature), Some(true), "{feature}");
    }
    // The opt-in and the written commit still wait for the fleet: until it
    // answers, a Raft log fsyncs on every commit.
    for feature in [PUBLISHER_PRINCIPAL, RAFT_WRITTEN_COMMIT] {
        assert!(!view.supports(feature), "{feature}");
        assert_eq!(view.decides(feature), None, "{feature}");
    }

    // An answer that leaves them out does not turn them off.
    assert!(gate.restart(std::iter::empty()).is_empty());
    let view = gate.view();
    assert!(view.adopted());
    assert!(BASELINE.iter().all(|feature| view.supports(*feature)));
    assert_eq!(view.decides(PUBLISHER_PRINCIPAL), Some(false));
    assert_eq!(view.decides(RAFT_WRITTEN_COMMIT), Some(false));

    let seeded = FleetGate::seeded(
        IMPLEMENTED.iter().map(|f| f.name()),
        std::iter::empty::<&str>(),
    );
    assert!(BASELINE.iter().all(|feature| seeded.supports(*feature)));
}

#[test]
fn a_gate_enables_only_the_baseline_it_reported() {
    // A debug harness can report less to play another build.
    let gate = FleetGate::new([HEAD_TRIM.name(), ROUTING.name()]);
    assert!(gate.supports(HEAD_TRIM));
    assert!(!gate.supports(RECORD_HEADERS));
    assert!(!gate.supports(ROUTING));
}

#[test]
fn below_baseline_names_what_a_broker_from_before_0_8_lacks() {
    let all: BTreeSet<String> = IMPLEMENTED.iter().map(|f| f.name().to_string()).collect();
    assert!(below_baseline(&all).is_empty());
    let mut older = all.clone();
    older.remove(RAFT_SNAPSHOT_OFFSETS.name());
    older.remove(PUBLISHER_PRINCIPAL.name());
    assert_eq!(below_baseline(&older), vec![RAFT_SNAPSHOT_OFFSETS.name()]);
    assert_eq!(below_baseline(&BTreeSet::new()).len(), BASELINE.len());
}

/// How a broker that seeded its gate but has not registered may read each
/// feature it was not seeded with as off (see [`IMPLEMENTED`]). A feature
/// added without a place here fails this test.
#[test]
fn every_feature_is_safe_to_read_as_off_before_registration() {
    enum Off {
        /// Seeded whenever `replica_election` is, which a pass needs before
        /// it decides on a seeded gate (`Serving::decided`).
        ElectionPrerequisite,
        /// Off refuses, or keeps a format every broker still reads.
        FailsClosed,
        /// Read per shard: `Serving::decided` for `fenced_caches`.
        CheckedPerShard,
        /// Read by the control plane only, or a report marker no gate reads.
        NotRead,
    }
    let class = |feature: FleetFeature| match feature.name() {
        "generation_start"
        | "majority_ack"
        | "lease_free_reads"
        | "joint_fence"
        | "stream_incarnations"
        | "cache_incarnations" => Off::ElectionPrerequisite,
        "head_trim"
        | "raft_head_trim"
        | "raft_record_headers"
        | "raft_atomic_commit"
        | "raft_stream_purge"
        | "raft_consumer_groups"
        // Off, a conditional publish of several records is refused.
        | "raft_conditional_batches"
        // Off, an RF 1 group stays not ready after a crash, as before.
        | "raft_alone_reform"
        // Off, a follower sends such reads to the leader.
        | "raft_follower_read"
        | "atomic_commit"
        | "publisher_principal"
        | "group_cursor_dependencies"
        // Off, a clustered broker refuses records with headers.
        | "record_headers"
        // Off, a Raft log fsyncs before openraft counts an entry.
        | "raft_written_commit"
        // Off, in-memory shards are served by `shards::memory`, as before.
        | "raft_memory_shards"
        // Off, a Raft stream snapshot keeps the layout without an offset.
        | "raft_snapshot_offsets"
        // Off, a broker does not stand or re-send kept sets.
        | "replica_election" => Off::FailsClosed,
        // Off, a re-form plan starts the epoch's offsets at its first index,
        // which every broker derives the same way.
        "raft_reform_offsets" => Off::FailsClosed,
        // Off, a leader proposes a publish as an entry per record, which
        // every build applies.
        "raft_batch_entries" => Off::FailsClosed,
        // Off, a leader writes each cache write as an entry of its own.
        "raft_cache_batch_entries" => Off::FailsClosed,
        // Off, a shard without a keyring opens plaintext, which every build
        // reads; one with a keyring still opens under it.
        "encrypted_storage" => Off::FailsClosed,
        // Off, an owner answers a storage refusal as `Unavailable`, which
        // every build decodes.
        "storage_refusals" => Off::FailsClosed,
        // Read by the control plane, which refuses an abandon or a storage
        // limit until it is finalized.
        "storage_quotas"
        | "raft_abandon"
        | "jump_hash_routing"
        | "peer_election"
        | "start_holders"
        | "non_voting" => Off::NotRead,
        "fenced_caches" => Off::CheckedPerShard,
        other => panic!("classify `{other}` before a broker can read it as off unregistered"),
    };
    // Everything a broker reports, so everything a gate can enable.
    for feature in IMPLEMENTED
        .iter()
        .chain(ELECTION_REPORTED)
        .chain([&START_HOLDERS, &NON_VOTING])
        .copied()
    {
        if matches!(class(feature), Off::ElectionPrerequisite) {
            assert!(
                prerequisites(REPLICA_ELECTION.name()).contains(&feature),
                "{feature} is not a prerequisite of replica_election",
            );
        }
    }
    for feature in prerequisites(REPLICA_ELECTION.name()) {
        assert!(matches!(class(*feature), Off::ElectionPrerequisite));
    }
}

/// A leader proposes batch entries only once snapshots and re-forms work
/// in offsets.
#[test]
fn raft_batch_entries_need_offsets_in_snapshots_and_reforms() {
    assert_eq!(
        prerequisites(RAFT_BATCH_ENTRIES.name()),
        [RAFT_SNAPSHOT_OFFSETS, RAFT_REFORM_OFFSETS]
    );
    assert!(IMPLEMENTED.contains(&RAFT_BATCH_ENTRIES));
    assert!(!BASELINE.contains(&RAFT_BATCH_ENTRIES));
}

/// A leader packs cache writes only once batch entries are finalized.
#[test]
fn raft_cache_batch_entries_need_batch_entries() {
    assert_eq!(
        prerequisites(RAFT_CACHE_BATCH_ENTRIES.name()),
        [
            RAFT_SNAPSHOT_OFFSETS,
            RAFT_REFORM_OFFSETS,
            RAFT_BATCH_ENTRIES
        ]
    );
    assert!(IMPLEMENTED.contains(&RAFT_CACHE_BATCH_ENTRIES));
    assert!(!BASELINE.contains(&RAFT_CACHE_BATCH_ENTRIES));
}

/// Purging a Raft stream shard waits for head trims on both engines.
#[test]
fn raft_stream_purge_needs_head_trims() {
    assert_eq!(
        prerequisites(RAFT_STREAM_PURGE.name()),
        [HEAD_TRIM, RAFT_HEAD_TRIM]
    );
    assert!(IMPLEMENTED.contains(&RAFT_STREAM_PURGE));
}

/// Storage quotas wait for storage refusals and offset-rule snapshot markers.
#[test]
fn storage_quotas_need_storage_refusals_and_snapshot_offsets() {
    assert_eq!(
        prerequisites(STORAGE_QUOTAS.name()),
        [STORAGE_REFUSALS, RAFT_SNAPSHOT_OFFSETS]
    );
    assert!(IMPLEMENTED.contains(&STORAGE_QUOTAS));
    assert!(!BASELINE.contains(&STORAGE_QUOTAS));
}
