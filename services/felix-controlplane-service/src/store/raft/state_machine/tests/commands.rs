//! Individual commands through the apply loop: what each publishes, what
//! it refuses, and how it survives the envelope.
use super::*;
use crate::store::MetadataStore;

/// The heartbeat rule crosses the command layer intact: liveness updates,
/// and the changefeed does not move.
#[tokio::test]
async fn a_heartbeat_command_publishes_no_change() {
    let machine = machine();
    machine
        .dispatch(MetaCommand::RegisterNode {
            node: node("broker-1", 7_001),
        })
        .await
        .expect("register");
    let before = machine.store().node_changes(0).await.expect("changes");

    let response = machine
        .dispatch(MetaCommand::RecordNodeHeartbeat {
            node_id: "broker-1".to_string(),
            incarnation: 1,
            at_millis: 9_999,
        })
        .await
        .expect("heartbeat");
    let MetaResponse::Node { node } = response else {
        panic!("heartbeat answers with the node");
    };
    assert_eq!(node.status.last_heartbeat_at_millis, 9_999);

    let after = machine.store().node_changes(0).await.expect("changes");
    assert_eq!(
        before.next_seq, after.next_seq,
        "a heartbeat that published a change would evict real membership \
         events from the retention window",
    );
}

/// A conditional assignment write that finds another generation answers
/// stale through the byte layer and changes nothing.
#[tokio::test]
async fn a_stale_conditional_assignment_write_is_answered_not_applied() {
    let machine = machine();
    for command in [
        MetaCommand::CreateTenant {
            tenant: tenant("t1"),
        },
        MetaCommand::CreateNamespace {
            namespace: namespace("t1", "ns"),
        },
        MetaCommand::CreateStream {
            needs_identity: false,
            names: false,
            stream: stream("t1", "ns", "orders"),
            incarnations: false,
        },
        MetaCommand::RegisterNode {
            node: node("broker-1", 7_001),
        },
        MetaCommand::RegisterNode {
            node: node("broker-2", 7_002),
        },
    ] {
        machine.dispatch(command).await.expect("setup");
    }
    let first = shard_assignment("t1", "ns", "orders", "broker-1");
    machine
        .dispatch(MetaCommand::PutShardAssignmentIf {
            seq_generation: false,
            assignment: first.clone(),
            expected_generation: None,
        })
        .await
        .expect("create");

    let late = MetaCommand::PutShardAssignmentIf {
        seq_generation: false,
        assignment: shard_assignment("t1", "ns", "orders", "broker-2"),
        expected_generation: None,
    };
    let response = crate::raft::AppStateMachine::apply(&machine, &encode_command(&late)).await;
    assert!(matches!(
        decode_result(&response).expect("decodes"),
        Ok(MetaResponse::StaleAssignment {
            current_generation: Some(0)
        })
    ));
    let stored = machine
        .store()
        .get_shard_assignment(&first.key)
        .await
        .expect("get");
    assert_eq!(stored.leader, "broker-1");
}

/// A command from a newer build is refused loudly and identically on every
/// replica — never skipped, which would fork state.
#[tokio::test]
async fn a_newer_command_version_is_refused_not_skipped() {
    let machine = machine();
    let mut envelope = serde_json::to_value(serde_json::json!({
        "v": COMMAND_VERSION + 1,
        "op": "create_tenant",
        "tenant": {"tenant_id": "t1", "display_name": "One"}
    }))
    .expect("envelope");
    envelope["v"] = serde_json::json!(COMMAND_VERSION + 1);
    let bytes = serde_json::to_vec(&envelope).expect("bytes");

    let response = crate::raft::AppStateMachine::apply(&machine, &bytes).await;
    let result = decode_result(&response).expect("decodes");
    assert!(matches!(result, Err(MetaError::Unsupported(_))));
    assert!(
        machine
            .store()
            .list_tenants()
            .await
            .expect("list")
            .is_empty(),
        "a refused command must change nothing",
    );
}

/// A variant added by a newer build arrives at the current version with an
/// `op` this build has never heard of. It is refused the same way and leaves
/// the snapshot byte-identical, so every member on this build still agrees.
#[tokio::test]
async fn an_unknown_command_variant_is_refused_without_touching_state() {
    let machine = machine();
    let before = crate::raft::AppStateMachine::snapshot(&machine).await;
    let bytes = serde_json::to_vec(&serde_json::json!({
        "v": COMMAND_VERSION,
        "op": "some_future_operation",
        "tenant_id": "t1"
    }))
    .expect("bytes");

    let response = crate::raft::AppStateMachine::apply(&machine, &bytes).await;
    let result = decode_result(&response).expect("decodes");
    assert!(
        matches!(result, Err(MetaError::Unsupported(_))),
        "{result:?}"
    );
    assert_eq!(
        crate::raft::AppStateMachine::snapshot(&machine).await,
        before,
        "a refused command must change nothing"
    );
}

/// The import command is the migration cutover: refused against a store
/// with any history unless the operator explicitly overwrites, and exact
/// when it lands — including the sequence positions broker watches resume
/// from.
#[tokio::test]
async fn an_import_replaces_everything_and_respects_the_guard() {
    // A populated source, exported through the traits, sequence heads carried, windows empty.
    let source = machine();
    run_script(&source).await;
    let claim = |jti: &str| MetaCommand::ClaimJti {
        issuer: "https://idp.invalid".to_string(),
        jti: jti.to_string(),
        until: 2_000,
        now_secs: 1_000,
    };
    source.dispatch(claim("used")).await.expect("claim");
    let exported = crate::store::export::export_state_from(&MetadataStore::standalone(Arc::clone(
        source.store(),
    )))
    .await
    .expect("export");
    let source_head = source
        .store()
        .shard_assignment_changes(0)
        .await
        .expect("changes")
        .next_seq;

    // A fresh store accepts it without ceremony.
    let fresh = machine();
    fresh
        .dispatch(MetaCommand::ImportState {
            fence_keys: false,
            state: Box::new(exported.clone()),
            overwrite: false,
            mark_unplaced: false,
            raise_incarnation: false,
            lose_ordered: false,
        })
        .await
        .expect("import into unused store");
    // The record of used `jti` values comes along, or a token used against
    // the source would exchange again.
    let replay = fresh.dispatch(claim("used")).await.expect("claim");
    assert!(
        matches!(
            replay,
            MetaResponse::JtiClaim {
                claim: crate::auth::jti::JtiClaim::Replayed
            }
        ),
        "{replay:?}"
    );
    assert_eq!(
        serde_json::to_vec(
            &fresh
                .store()
                .stream_snapshot()
                .await
                .expect("snap")
                .items
                .len()
        )
        .expect("len"),
        serde_json::to_vec(
            &source
                .store()
                .stream_snapshot()
                .await
                .expect("snap")
                .items
                .len()
        )
        .expect("len"),
    );

    // A broker checkpointed at the head continues with no resnapshot: an
    // empty page whose next_seq equals its checkpoint is "nothing new".
    let at_head = fresh
        .store()
        .shard_assignment_changes(source_head)
        .await
        .expect("changes");
    assert!(at_head.items.is_empty());
    assert_eq!(at_head.next_seq, source_head);

    // A broker behind the head gets the ordinary eviction signal — empty
    // page, next_seq ahead — and resnapshots exactly once.
    let behind = fresh.store().tenant_changes(0).await.expect("changes");
    assert!(behind.items.is_empty());
    assert!(behind.next_seq > 0, "the head must survive the migration");

    // A store with history refuses the import without overwrite...
    let used = machine();
    used.dispatch(MetaCommand::CreateTenant {
        tenant: tenant("t-existing"),
    })
    .await
    .expect("create");
    let refused = used
        .dispatch(MetaCommand::ImportState {
            fence_keys: false,
            state: Box::new(exported.clone()),
            overwrite: false,
            mark_unplaced: false,
            raise_incarnation: false,
            lose_ordered: false,
        })
        .await;
    assert!(matches!(refused, Err(MetaError::Conflict(_))));

    // ...and replaces everything when the operator says so — the restore
    // ceremony.
    used.dispatch(MetaCommand::ImportState {
        fence_keys: false,
        state: Box::new(exported),
        overwrite: true,
        mark_unplaced: false,
        raise_incarnation: false,
        lose_ordered: false,
    })
    .await
    .expect("overwrite import");
    assert!(
        used.store()
            .tenant_exists("t-existing")
            .await
            .map(|exists| !exists)
            .expect("exists"),
        "an overwrite import leaves nothing of the old state"
    );
}

/// FelixRaftPlacement's CpRewind: every import raises the placement
/// incarnation above the one it replaces and the backup's, so importing the
/// same backup twice, or an older one, never reuses an incarnation.
#[tokio::test]
async fn an_import_raises_the_placement_incarnation_past_both_sides() {
    let machine = machine();
    let backup = crate::store::export::export_state_from(&MetadataStore::standalone(Arc::clone(
        machine.store(),
    )))
    .await
    .expect("export");
    assert_eq!(backup.placement_incarnation, 0);
    let import = |state: &crate::store::export::ExportedState| MetaCommand::ImportState {
        fence_keys: false,
        state: Box::new(state.clone()),
        overwrite: true,
        mark_unplaced: true,
        raise_incarnation: true,
        lose_ordered: true,
    };
    let incarnation = || async { machine.store().placement_incarnation().await.expect("read") };

    machine.dispatch(import(&backup)).await.expect("import");
    assert_eq!(incarnation().await, 1);
    machine
        .dispatch(import(&backup))
        .await
        .expect("import again");
    assert_eq!(incarnation().await, 2);
    let mut newer = backup.clone();
    newer.placement_incarnation = 5;
    machine
        .dispatch(import(&newer))
        .await
        .expect("import newer");
    assert_eq!(incarnation().await, 6);
    // The older backup again: above the current one, not the backup's.
    machine
        .dispatch(import(&backup))
        .await
        .expect("import older");
    assert_eq!(incarnation().await, 7);

    // Unraised, below level 35, the backup's value is kept as it is.
    machine
        .dispatch(MetaCommand::ImportState {
            fence_keys: false,
            state: Box::new(newer),
            overwrite: true,
            mark_unplaced: true,
            raise_incarnation: false,
            lose_ordered: false,
        })
        .await
        .expect("import unraised");
    assert_eq!(incarnation().await, 5);
}

/// FelixRaftPlacement's AllAcked: after a restore nothing goes out until
/// every broker named has acknowledged the new incarnation from its current
/// process, through the applied command.
#[tokio::test]
async fn after_a_restore_the_gate_waits_for_every_broker() {
    let machine = machine();
    for (id, port) in [("broker-a", 7_001), ("broker-b", 7_002)] {
        machine
            .dispatch(MetaCommand::RegisterNode {
                node: node(id, port),
            })
            .await
            .expect("register");
    }
    let backup = crate::store::export::export_state_from(&MetadataStore::standalone(Arc::clone(
        machine.store(),
    )))
    .await
    .expect("export");
    let brokers = ["broker-a".to_string(), "broker-b".to_string()];
    let ack = |node: &str, incarnation, node_incarnation| MetaCommand::RecordPlacementAck {
        node_id: node.to_string(),
        heard: crate::model::PlacementAck {
            incarnation,
            node_incarnation,
        },
    };
    let open = || async {
        machine
            .store()
            .placement_acked_by(&brokers)
            .await
            .expect("gate")
    };
    machine.dispatch(ack("broker-a", 0, 0)).await.expect("ack");
    assert!(open().await, "before a restore 0 is current");

    machine
        .dispatch(MetaCommand::ImportState {
            fence_keys: false,
            state: Box::new(backup),
            overwrite: true,
            mark_unplaced: true,
            raise_incarnation: true,
            lose_ordered: true,
        })
        .await
        .expect("import");
    assert!(!open().await);
    machine.dispatch(ack("broker-a", 1, 0)).await.expect("ack");
    assert!(!open().await, "broker-b has not acknowledged");
    machine.dispatch(ack("broker-b", 1, 0)).await.expect("ack");
    assert!(open().await);

    // broker-b restarts with its root wiped: its predecessor's
    // acknowledgement does not stand for the new process.
    machine
        .dispatch(MetaCommand::RegisterNode {
            node: node("broker-b", 7_002),
        })
        .await
        .expect("register again");
    assert!(!open().await, "held by the process before the registration");
    machine.dispatch(ack("broker-b", 1, 1)).await.expect("ack");
    assert!(open().await);

    // A beat of the earlier process lands late. Proposed while it was
    // current, it must not replace the later process's acknowledgement.
    machine.dispatch(ack("broker-b", 0, 0)).await.expect("ack");
    assert!(open().await, "a late beat of an earlier process was kept");
}

/// Saturating at the top would give every later restore the same
/// incarnation, so an import there is refused and changes nothing.
#[tokio::test]
async fn an_import_at_the_incarnation_limit_is_refused() {
    let machine = machine();
    let mut backup = crate::store::export::export_state_from(&MetadataStore::standalone(
        Arc::clone(machine.store()),
    ))
    .await
    .expect("export");
    backup.placement_incarnation = u64::MAX;
    let result = machine
        .dispatch(MetaCommand::ImportState {
            fence_keys: false,
            state: Box::new(backup),
            overwrite: true,
            mark_unplaced: true,
            raise_incarnation: true,
            lose_ordered: true,
        })
        .await;
    assert!(
        matches!(&result, Err(MetaError::Conflict(message)) if message.contains("at its limit")),
        "{result:?}"
    );
    assert_eq!(
        machine.store().placement_incarnation().await.expect("read"),
        0
    );
}

/// The round trip every command takes: encode → decode is identity, so the
/// leader and its followers apply the same value.
#[tokio::test]
async fn commands_round_trip_through_the_envelope() {
    for command in script() {
        let decoded = decode_command(&encode_command(&command)).expect("round trip");
        assert_eq!(
            serde_json::to_value(&decoded).expect("value"),
            serde_json::to_value(&command).expect("value"),
        );
    }
}

/// A newer build's field on a command this build knows is refused, not
/// dropped: applying the rest would store a different stream than the
/// leader did (a jump-hash stream as modulo, say) with nothing to show it.
#[tokio::test]
async fn a_field_this_build_does_not_know_is_refused_not_dropped() {
    let machine = machine();
    machine
        .dispatch(MetaCommand::CreateTenant {
            tenant: tenant("t1"),
        })
        .await
        .expect("tenant");
    machine
        .dispatch(MetaCommand::CreateNamespace {
            namespace: namespace("t1", "ns"),
        })
        .await
        .expect("namespace");
    let before = crate::raft::AppStateMachine::snapshot(&machine).await;

    let mut envelope: serde_json::Value =
        serde_json::from_slice(&encode_command(&MetaCommand::CreateStream {
            needs_identity: false,
            names: false,
            stream: stream("t1", "ns", "orders"),
            incarnations: false,
        }))
        .expect("json");
    envelope["stream"]["placement_hint"] = serde_json::json!("rack-aware");
    let bytes = serde_json::to_vec(&envelope).expect("bytes");

    let response = crate::raft::AppStateMachine::apply(&machine, &bytes).await;
    let result = decode_result(&response).expect("decodes");
    assert!(
        matches!(&result, Err(MetaError::Unsupported(message)) if message.contains("stream.placement_hint")),
        "{result:?}"
    );
    assert_eq!(
        crate::raft::AppStateMachine::snapshot(&machine).await,
        before,
        "a refused command must change nothing"
    );

    // The same field left empty says nothing this build misses.
    envelope["stream"]["placement_hint"] = serde_json::Value::Null;
    let bytes = serde_json::to_vec(&envelope).expect("bytes");
    let response = crate::raft::AppStateMachine::apply(&machine, &bytes).await;
    decode_result(&response)
        .expect("decodes")
        .expect("an empty unknown field is applied");
}

/// A tenant `t1` with namespace `ns`, a stream and a cache both named
/// `orders`, and an assignment and report for each one's shard.
/// An export is older than the epoch it is restored into, so a broker placed
/// and moved away since would be missing from its record of brokers placed.
/// The import drops every record, and a re-form blocks those groups instead
/// of skipping that broker's disk.
#[tokio::test]
async fn an_import_forgets_the_brokers_placed_in_each_epoch() {
    let source = machine_with_shards().await;
    let assignment = shard_assignment("t1", "ns", "orders", "broker-0");
    source
        .dispatch(MetaCommand::DeleteShardAssignment {
            key: assignment.key.clone(),
        })
        .await
        .expect("unassign");
    source
        .dispatch(MetaCommand::PutShardAssignment {
            seq_generation: false,
            assignment,
            start_placed: true,
            hold_unformed: false,
            keep_counter: false,
            joint_top_up: false,
        })
        .await
        .expect("assign");
    let exported = source.store().export_state().await;
    let placed = |state: &crate::store::export::ExportedState| {
        serde_json::to_value(state).expect("json")["shards"]
            .as_array()
            .expect("shards")
            .iter()
            .filter(|entry| entry[1].get("placed").is_some())
            .count()
    };
    assert_eq!(placed(&exported), 1, "the export carries the record");

    let changed = |state: &crate::store::export::ExportedState| {
        serde_json::to_value(state).expect("json")["shard_changes"]["items"]
            .as_array()
            .expect("changes")
            .iter()
            .filter(|change| change["assignment"].get("placed").is_some())
            .count()
    };
    assert!(changed(&exported) > 0, "the change log carries the record");

    let restored = machine();
    restored
        .dispatch(MetaCommand::ImportState {
            fence_keys: false,
            state: Box::new(exported),
            overwrite: false,
            mark_unplaced: false,
            raise_incarnation: false,
            lose_ordered: false,
        })
        .await
        .expect("import");
    let assignments = restored
        .store()
        .list_shard_assignments()
        .await
        .expect("list");
    assert!(!assignments.is_empty());
    assert!(assignments.iter().all(|a| a.placed.is_none()));
    let after = restored.store().export_state().await;
    assert_eq!(changed(&after), 0, "feed followers read no record either");
}

/// A shard the export shows unassigned may have been placed on other
/// brokers since. Its first assignment after the import starts no record,
/// while a stream created after the import starts one.
#[tokio::test]
async fn a_shard_first_assigned_after_an_import_starts_no_record() {
    let source = machine();
    let setup = [
        MetaCommand::CreateTenant {
            tenant: tenant("t1"),
        },
        MetaCommand::CreateNamespace {
            namespace: namespace("t1", "ns"),
        },
        MetaCommand::CreateStream {
            needs_identity: false,
            names: false,
            stream: stream("t1", "ns", "orders"),
            incarnations: false,
        },
        MetaCommand::CreateCache {
            needs_identity: false,
            names: false,
            cache: cache("t1", "ns", "orders"),
            incarnations: false,
        },
        MetaCommand::RegisterNode {
            node: node("broker-0", 7_000),
        },
    ];
    for command in setup {
        source.dispatch(command).await.expect("setup");
    }
    let exported = source.store().export_state().await;

    let restored = machine();
    restored
        .dispatch(MetaCommand::ImportState {
            fence_keys: false,
            state: Box::new(exported),
            overwrite: false,
            mark_unplaced: true,
            raise_incarnation: false,
            lose_ordered: false,
        })
        .await
        .expect("import");
    restored
        .dispatch(MetaCommand::CreateStream {
            needs_identity: false,
            names: false,
            stream: stream("t1", "ns", "payments"),
            incarnations: false,
        })
        .await
        .expect("create after the import");
    let assign = |name: &str, kind| {
        let mut assignment = shard_assignment("t1", "ns", name, "broker-0");
        assignment.key.kind = kind;
        MetaCommand::PutShardAssignment {
            seq_generation: false,
            assignment,
            start_placed: true,
            hold_unformed: false,
            keep_counter: false,
            joint_top_up: false,
        }
    };
    for (name, kind, started) in [
        ("orders", crate::model::ShardKind::Stream, false),
        ("orders", crate::model::ShardKind::Cache, false),
        ("payments", crate::model::ShardKind::Stream, true),
    ] {
        let MetaResponse::Assignment { assignment } =
            restored.dispatch(assign(name, kind)).await.expect("assign")
        else {
            panic!("an assignment answers with it");
        };
        assert_eq!(assignment.placed.is_some(), started, "{name} {kind:?}");
    }

    // The mark survives a snapshot.
    let snapshot = crate::raft::AppStateMachine::snapshot(&restored).await;
    let installed = machine();
    crate::raft::AppStateMachine::restore(&installed, &snapshot).await;
    let key = shard_assignment("t1", "ns", "orders", "broker-0").key;
    installed
        .dispatch(MetaCommand::DeleteShardAssignment { key })
        .await
        .expect("unassign");
    let MetaResponse::Assignment { assignment } = installed
        .dispatch(assign("orders", crate::model::ShardKind::Stream))
        .await
        .expect("assign")
    else {
        panic!("an assignment answers with it");
    };
    assert!(assignment.placed.is_none());
}

async fn machine_with_shards() -> MetadataStateMachine {
    let machine = machine();
    let setup = [
        MetaCommand::CreateTenant {
            tenant: tenant("t1"),
        },
        MetaCommand::CreateNamespace {
            namespace: namespace("t1", "ns"),
        },
        MetaCommand::CreateStream {
            needs_identity: false,
            names: false,
            stream: stream("t1", "ns", "orders"),
            incarnations: false,
        },
        MetaCommand::CreateCache {
            needs_identity: false,
            names: false,
            cache: cache("t1", "ns", "orders"),
            incarnations: false,
        },
        MetaCommand::RegisterNode {
            node: node("broker-0", 7_000),
        },
    ];
    for command in setup {
        machine.dispatch(command).await.expect("setup");
    }
    for kind in [
        crate::model::ShardKind::Stream,
        crate::model::ShardKind::Cache,
    ] {
        let mut assignment = shard_assignment("t1", "ns", "orders", "broker-0");
        assignment.key.kind = kind;
        machine
            .dispatch(MetaCommand::PutShardAssignment {
                seq_generation: false,
                assignment,
                start_placed: false,
                hold_unformed: false,
                keep_counter: false,
                joint_top_up: false,
            })
            .await
            .expect("assign");
    }
    machine
}

/// How many shard assignments `t1/ns/orders` has left.
async fn shards_left(machine: &MetadataStateMachine) -> usize {
    let store = machine.store();
    let of_it = |key: &crate::model::ShardKey| key.tenant_id == "t1" && key.stream == "orders";
    let assignments = store.list_shard_assignments().await.expect("assignments");
    assignments.iter().filter(|a| of_it(&a.key)).count()
}

/// A delete entry without its level-10 flag applies as a member before that
/// level applies it, so a mixed group stays identical: a namespace or tenant
/// cascade leaves the shards' assignments, and a stream or cache delete takes
/// them. With the flag, every delete takes them.
#[tokio::test]
async fn a_delete_takes_shard_state_only_when_its_entry_says_so() {
    let ns_key = || NamespaceKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
    };
    let deletes = |take: bool| {
        [
            vec![MetaCommand::DeleteTenant {
                names: false,
                unassign: false,
                tenant_id: "t1".to_string(),
                take_shards: take,
                incarnations: false,
                fence: false,
                fence_memory: false,
                retire_keys: false,
            }],
            vec![MetaCommand::DeleteNamespace {
                names: false,
                unassign: false,
                key: ns_key(),
                take_shards: take,
                incarnations: false,
                fence: false,
                fence_memory: false,
            }],
            vec![
                MetaCommand::DeleteStream {
                    names: false,
                    fence: false,
                    fence_memory: false,
                    unassign: false,
                    key: StreamKey {
                        tenant_id: "t1".to_string(),
                        namespace: "ns".to_string(),
                        stream: "orders".to_string(),
                    },
                    take_reports: take,
                    incarnations: false,
                },
                MetaCommand::DeleteCache {
                    names: false,
                    fence: false,
                    unassign: false,
                    key: crate::model::CacheKey {
                        tenant_id: "t1".to_string(),
                        namespace: "ns".to_string(),
                        cache: "orders".to_string(),
                    },
                    take_reports: take,
                    incarnations: false,
                },
            ],
        ]
    };
    let legacy_left = [2, 2, 0];
    for (commands, left) in deletes(false).into_iter().zip(legacy_left) {
        let machine = machine_with_shards().await;
        let what = format!("{commands:?}");
        for command in commands {
            machine.dispatch(command).await.expect("delete");
        }
        assert_eq!(shards_left(&machine).await, left, "{what}");
    }
    for commands in deletes(true) {
        let machine = machine_with_shards().await;
        let what = format!("{commands:?}");
        for command in commands {
            machine.dispatch(command).await.expect("delete");
        }
        assert_eq!(shards_left(&machine).await, 0, "{what}");
    }
}

/// The flag is a field an older build does not know, and such a build
/// refuses an entry carrying one rather than applying the delete without it.
#[tokio::test]
async fn an_unknown_flag_on_a_delete_is_refused() {
    let machine = machine_with_shards().await;
    let before = crate::raft::AppStateMachine::snapshot(&machine).await;
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&encode_command(&MetaCommand::DeleteTenant {
            names: false,
            unassign: false,
            tenant_id: "t1".to_string(),
            take_shards: false,
            incarnations: false,
            fence: false,
            fence_memory: false,
            retire_keys: false,
        }))
        .expect("json");
    envelope["take_everything"] = serde_json::json!(true);
    let bytes = serde_json::to_vec(&envelope).expect("bytes");

    let response = crate::raft::AppStateMachine::apply(&machine, &bytes).await;
    let result = decode_result(&response).expect("decodes");
    assert!(
        matches!(&result, Err(MetaError::Unsupported(message)) if message.contains("take_everything")),
        "{result:?}"
    );
    assert_eq!(
        crate::raft::AppStateMachine::snapshot(&machine).await,
        before,
        "a refused delete must change nothing"
    );
}

/// A consistency change advances the placement token only from an entry
/// with its level-19 flag, so a member before that level, which never
/// does, stays identical to the rest (#1253).
#[tokio::test]
async fn a_consistency_change_fences_placement_only_when_its_entry_says_so() {
    for fence in [false, true] {
        let machine = machine_with_shards().await;
        let before = machine.store().placement_token().await.expect("token");
        machine
            .dispatch(MetaCommand::PatchStream {
                key: StreamKey {
                    tenant_id: "t1".to_string(),
                    namespace: "ns".to_string(),
                    stream: "orders".to_string(),
                },
                patch: crate::model::StreamPatchRequest {
                    retention: None,
                    // The stream starts at `Leader`.
                    consistency: Some(crate::model::ConsistencyLevel::Quorum),
                    delivery: None,
                    durable: None,
                    mount: None,
                },
                fence,
            })
            .await
            .expect("patch");
        let after = machine.store().placement_token().await.expect("token");
        assert_eq!(after, before + u64::from(fence), "fence: {fence}");
    }
}

fn audit_entry(path: &str) -> crate::audit::AuditEntry {
    crate::audit::AuditEntry {
        at_ms: 1,
        member: "1".to_string(),
        listener: "api".to_string(),
        peer: None,
        method: "POST".to_string(),
        route: path.to_string(),
        path: path.to_string(),
        tenant: None,
        subject: None,
        actor: None,
        cert_sha256: None,
        credential: "none".to_string(),
        status: 204,
        refusal: None,
        suppressed: 0,
    }
}

/// An import replaces the store but never the group's audit records, so an
/// operator cannot erase them with an export that has none, or other ones.
/// Applying a record marks level 49 as used, so a member rolled back below it
/// refuses the snapshot rather than dropping the records.
#[tokio::test]
async fn an_import_keeps_the_audit_records() {
    let machine = machine();
    let response = machine
        .apply(&encode_command(&MetaCommand::RecordAudit {
            entries: vec![audit_entry("/v1/kept")],
        }))
        .await;
    assert!(decode_result(&response).expect("result").is_ok());
    assert_eq!(machine.levels_used(), 49);

    let source = machine_with(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    });
    source
        .dispatch(MetaCommand::RecordAudit {
            entries: vec![audit_entry("/v1/forged"), audit_entry("/v1/forged")],
        })
        .await
        .expect("record");
    let exported = crate::store::export::export_state_from(&MetadataStore::standalone(Arc::clone(
        source.store(),
    )))
    .await
    .expect("export");
    machine
        .dispatch(MetaCommand::ImportState {
            fence_keys: false,
            state: Box::new(exported),
            overwrite: true,
            mark_unplaced: false,
            raise_incarnation: false,
            lose_ordered: false,
        })
        .await
        .expect("import");
    let page = machine.store().audit_records(0, 10).await.expect("records");
    assert_eq!(page.last_seq, 1);
    assert_eq!(page.records.len(), 1);
    assert_eq!(page.records[0].entry.route, "/v1/kept");
}

/// **The record of used `jti` values survives a snapshot and restore**
/// (#2844). A member that installs a snapshot refuses the same replays as
/// the member that took it, and keeps the same horizon, so a claim the
/// leader would refuse as behind it is refused there too.
#[tokio::test]
async fn used_jtis_survive_a_snapshot_and_restore() {
    use crate::auth::jti::JtiClaim;
    let claim = |jti: &str, until: i64, now_secs: i64| MetaCommand::ClaimJti {
        issuer: "https://idp.invalid".to_string(),
        jti: jti.to_string(),
        until,
        now_secs,
    };
    let answer = |response: MetaResponse| match response {
        MetaResponse::JtiClaim { claim } => claim,
        other => panic!("a claim answers with its outcome: {other:?}"),
    };
    let original = machine();
    let first = original.dispatch(claim("a", 2_000, 1_000)).await;
    assert_eq!(answer(first.expect("claim")), JtiClaim::Claimed);
    let later = original.dispatch(claim("b", 2_000, 1_200)).await;
    assert_eq!(answer(later.expect("claim")), JtiClaim::Claimed);

    let snapshot = crate::raft::AppStateMachine::snapshot(&original).await;
    let installed = machine();
    crate::raft::AppStateMachine::restore(&installed, &snapshot).await;
    let replay = installed.dispatch(claim("a", 2_000, 1_300)).await;
    assert_eq!(answer(replay.expect("claim")), JtiClaim::Replayed);
    // The horizon came along too: a token whose last second is behind it is
    // refused even though the record holds no entry for it.
    let behind = installed.dispatch(claim("c", 1_100, 1_000)).await;
    assert_eq!(answer(behind.expect("claim")), JtiClaim::Expired);
    let fresh = installed.dispatch(claim("d", 2_000, 1_300)).await;
    assert_eq!(answer(fresh.expect("claim")), JtiClaim::Claimed);
}
