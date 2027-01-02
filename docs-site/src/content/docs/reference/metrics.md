---
title: "Metrics Reference"
description: "Every Prometheus metric Felix registers, by component: name, type, labels and what it tells you."
---

Every Prometheus metric the broker, the control plane, the storage engine, the replication layer and the Rust client register. [Observability](/features/observability/) groups the common ones by the question they answer and shows alert and query examples; this page is the complete list.

Both services serve Prometheus text on their metrics endpoint. Client metrics are recorded in the process that embeds the client, so they appear on whatever exporter that application installs. A script checks this page against the metric names in the source (`scripts/check_metrics_reference.py`, run by `task docs:evidence`), so a metric that is added, renamed or removed without a matching edit here fails CI.

## Conventions

- Names ending in `_total` are counters, `_seconds` and `_ms` series are in those units, and `_ns` series are in nanoseconds.
- **Telemetry build only** means the series is recorded only when the broker or client is built with the `telemetry` feature. The default build records nothing for it.
- A label listed in the Labels column is the whole label set. Series with no labels have `-`.
- `tenant` labels are capped. See the tenant section.


## Broker: publish path

Counted at the QUIC publish handlers and the broker's publish workers. A publish is counted once per request, and a batch is one request.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_publish_requests_total` | counter | `result` | Publish requests by result. A batch is one request. The base rate and error ratio for the publish path. `unacked_failed` counts an unacknowledged publish that was `accepted` into the queue and whose write was then not confirmed, for example because the shard moved while it waited. Such a request is counted under `accepted` as well. |
| `felix_publish_bytes_total` | counter | - | Payload bytes of `ok` and `accepted` publish requests. |
| `felix_publish_latency_ms` | histogram | `mode` | Time from receiving a publish to answering it, in milliseconds. Telemetry build only. |
| `felix_broker_publish_claim_jobs` | histogram | - | Publishes folded into one Raft proposal or one in-memory write. Near 1 means the lanes are not backing up and nothing is being batched. In-memory publishes are batched only once eight are waiting. |
| `felix_broker_publish_worker_restarts_total` | counter | - | Publish executors replaced after a panic. Should stay 0; any increase is a bug worth reporting. |
| `felix_broker_acked_publishes_dropped_total` | counter | `reason` | Publishes the client was told succeeded because they were queued, which then could not be written, by `reason`. This is the loss path of acknowledging on enqueue. |
| `felix_broker_publish_order_stalls_total` | counter | - | Control streams closed because a pipelined publish was never answered in order. Telemetry build only. |
| `felix_broker_publish_window_full_total` | counter | - | Publishes refused because the connection's window of unanswered publishes was full. Telemetry build only. |
| `felix_broker_ack_waiter_timeout_total` | counter | - | Commit-ack waiters that expired before the commit finished; the publish is answered with an error. Telemetry build only. |
| `felix_broker_ack_waiters_exhausted_total` | counter | - | Publishes refused because every commit-ack waiter slot was in use. Telemetry build only. |
| `felix_broker_out_ack_depth` | gauge | - | Acks queued for the connection writer, summed across connections. |
| `felix_broker_out_ack_full_total` | counter | - | Acks that found the connection's outgoing ack queue full. Telemetry build only. |
| `felix_broker_out_ack_timeout_total` | counter | - | Acks that timed out waiting for room in the outgoing ack queue. Telemetry build only. |
| `felix_broker_control_stream_closed_total` | counter | `reason` | Control streams closed because an ack could not be enqueued, by `reason`. Telemetry build only. |
| `felix_broker_control_stream_drain_ms` | histogram | - | Time a control stream spent draining its writer on close, in milliseconds. Telemetry build only. |
| `felix_broker_control_stream_drain_timeout_total` | counter | - | Control-stream drains that hit their deadline and aborted the writer. Telemetry build only. |

## Broker: ingress queue

The queue between the QUIC handlers and the publish workers, with its byte budgets. All of these are recorded only in a telemetry build.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_broker_ingress_queue_depth` | gauge | - | Publish jobs waiting. Refreshed when the depth moves by 16 or more and when it empties. |
| `felix_broker_ingress_queue_full_total` | counter | - | Publishes that found the queue full. |
| `felix_broker_ingress_bytes_full_total` | counter | - | Publishes refused because the broker-wide ingress byte budget was exhausted. |
| `felix_broker_ingress_conn_bytes_full_total` | counter | - | Publishes refused because the connection's ingress byte budget was exhausted. |
| `felix_broker_ingress_dropped_total` | counter | - | Fire-and-forget publishes dropped because a budget or the queue was full. |
| `felix_broker_ingress_rejected_total` | counter | - | Publishes rejected back to the client because a budget or the queue was full. |
| `felix_broker_ingress_waited_total` | counter | - | Publishes that waited for room rather than being refused. |
| `felix_broker_ingress_parked_total` | counter | - | Publishes parked behind a full queue until a slot opened. |
| `felix_broker_ingress_backpressure_cancelled_total` | counter | - | Backpressured publishes cancelled because admission closed. |
| `felix_queue_depth_drift_total` | counter | `queue` | A depth gauge that would have gone negative and was clamped to zero, by `queue`. Should stay 0; a rise means an accounting bug. |

## Broker: subscribe and delivery

Per-subscriber queues, the writer lanes behind them and the replay ring. A rising `felix_sub_queue_dropped_total` is the signal that a subscriber is missing records.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_subscribe_requests_total` | counter | `result` | Subscribe requests by result. Telemetry build only. |
| `felix_sub_queue_enqueued_total` | counter | - | Deliveries placed on subscriber queues. |
| `felix_sub_queue_dequeued_total` | counter | - | Deliveries taken off subscriber queues by the writer. |
| `felix_sub_queue_dropped_total` | counter | - | Records lost to slow subscribers. A subscriber that is not keeping up loses records instead of slowing the publisher; delivered events carry offsets so the gap is visible. |
| `felix_subscribe_dropped_total` | counter | - | Records dropped from subscriber queues, including frames the connection writer sheds over a subscriber's bound; moves with `felix_sub_queue_dropped_total`. Also counted in the subscriber's own dropped total. |
| `felix_sub_queue_byte_dropped_total` | counter | `bound` | Of the dropped records, those the byte bound turned away, by which `bound` was hit. |
| `felix_sub_queue_drop_old_emulated_total` | counter | - | Drops under a `DropOld` policy, which the broker implements as `DropNew`. |
| `felix_sub_queue_len` | gauge | - | Deliveries waiting across subscriber queues. |
| `felix_sub_queue_bytes` | gauge | - | Payload bytes waiting in subscriber queues. |
| `felix_sub_egress_bytes` | gauge | - | Payload bytes in the writer lanes, not yet written. Compare with `FELIX_SUB_EGRESS_MAX_BYTES`. |
| `felix_sub_lane_queue_len` | gauge | `lane` | Commands waiting in each writer lane. |
| `felix_sub_conn_queue_depth` | histogram | - | Commands waiting for a connection's writer, sampled per flush. |
| `felix_sub_active_connections` | gauge | - | Connections with at least one subscriber. |
| `felix_sub_connection_subscribers` | gauge | - | Subscribers across all connections. |
| `felix_sub_shared_batch_handles_total` | counter | - | Deliveries that shared one encoded batch between subscribers. |
| `felix_subscriber_disconnect_total` | counter | - | Subscribers disconnected by the writer, for example after a failed write. |
| `felix_subscription_lagged_total` | counter | - | `SubscriptionLagged` frames sent: a subscription lost records and was told where to resume. |
| `felix_subscription_dropped_total` | counter | - | `SubscriptionDropped` frames sent: an in-memory stream subscription lost records and was ended. |
| `felix_broker_subscribe_conn_limit_rejected_total` | counter | - | Subscribes refused because the connection was at its subscription limit. Telemetry build only. |
| `felix_replay_ring_bytes` | gauge | - | Payload bytes held by every stream shard's replay ring. |

## Broker: connections and QUIC

Connection admission and protocol failures on the client listener.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_quic_connections_refused_total` | counter | `reason` | Client connections refused on arrival, by `reason`. |
| `felix_quic_handshake_failures_total` | counter | - | Client handshakes that failed. |
| `felix_quic_auth_timeout_total` | counter | - | Connections closed for not authenticating in time. |
| `felix_quic_credential_expired_total` | counter | - | Client connections closed because their client certificate passed `notAfter`. |
| `felix_quic_protocol_violation_total` | counter | `stream` | Streams closed for violating the protocol, by stream kind. Telemetry build only. |

## Broker: caches, queues and groups

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_cache_watch_lagged_total` | counter | - | Cache watches that fell behind and were marked lagged. The count includes watches that exceeded their byte bound. |
| `felix_cache_watch_queue_bytes` | gauge | - | Key and value bytes queued for cache watchers. |
| `felix_group_polls_capped_total` | counter | - | Group polls held short by `FELIX_GROUP_MAX_IN_FLIGHT`. Rising means a group has as many records in flight as it is allowed. |

## Broker: tenants

Per-tenant usage. The `tenant` label is capped; once the cap is reached further tenants share an overflow label.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_tenant_published_messages_total` | counter | `tenant` | Messages a tenant published through this broker. |
| `felix_tenant_published_bytes_total` | counter | `tenant` | Payload bytes of those messages. |
| `felix_tenant_delivered_messages_total` | counter | `tenant` | Messages this broker handed to a tenant's subscribers. |
| `felix_tenant_delivered_bytes_total` | counter | `tenant` | Payload bytes of those messages. |
| `felix_tenant_publish_throttled_total` | counter | `tenant`, `action` | Publishes held back by the tenant's quota. `action` is `refused`, `dropped` or `delayed`. |
| `felix_tenant_publish_queue_full_total` | counter | `tenant`, `action` | Publishes the publish queue had no room for. `action` is `refused` or `dropped`. |
| `felix_tenant_storage_refused_total` | counter | `tenant_id`, `scope` | Requests this broker refused for want of storage. `scope` is `disk` for a disk below its reserve, `tenant` or `namespace` for a storage limit. No broker sets a storage limit yet. |
| `felix_storage_usage_answer_age_seconds` | gauge | - | Seconds since this broker last received a storage-usage answer from the control plane. |
| `felix_tenant_metrics_overflow_total` | counter | - | Recordings that went to the overflow label because the tenant cap was reached. |

## Broker: lifecycle, credentials and revocation

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_ready_state` | gauge | - | `1` while the process is serving, `0` once it is draining. |
| `felix_inflight_requests` | gauge | - | Requests currently being served. |
| `felix_drain_duration_ms` | gauge | - | How long the last drain took, in milliseconds. |
| `felix_drain_forced_total` | counter | `subsystem` | Subsystems cancelled because the drain deadline expired. |
| `felix_broker_shutdown_handoffs_total` | counter | `outcome` | Shutdown handoffs by `outcome`: `completed`, `timed_out`, `interrupted` or `skipped`. |
| `felix_broker_shutdown_handoff_shards_total` | counter | - | Shards handed off during shutdown. |
| `felix_broker_shutdown_handoff_duration_ms` | gauge | - | How long the last handoff took, whatever its outcome. |
| `felix_broker_credential_expires_in_seconds` | gauge | - | Seconds until the node credential expires, or `-1` when it does not say. Alert on this; a broker with failing refreshes still looks healthy until the credential expires. |
| `felix_broker_credential_refreshes_total` | counter | `outcome` | Node-credential refreshes, `ok` or `unavailable`. |
| `felix_broker_credential_rotations_total` | counter | `outcome` | Node credentials adopted from a rotated token file, `ok` or `rejected`. |
| `felix_broker_principal_revocations_total` | counter | - | Principal revocations this broker applied. |
| `felix_broker_controlplane_group_mismatch_total` | counter | - | Catalog snapshots refused because they came from another control-plane metadata group than the one this broker's data directory was written under. The broker stops; see [troubleshooting](/reference/troubleshooting/#the-data-directory-belongs-to-another-control-plane). |
| `felix_revocation_feed_last_success_seconds` | gauge | - | Unix time of the last poll that reached the control plane's revocation feed. A stale value means revocations are not arriving. |
| `felix_revocation_feed_poll_errors_total` | counter | - | Revocation feed polls that failed. |
| `felix_jwks_renew_errors_total` | counter | - | Background renewals of a tenant's JWKS that failed. The broker keeps verifying with the keys it has. |
| `felix_tenant_keys_refresh_errors_total` | counter | - | Refreshes of the tenant encryption keys from the control plane that failed, including one after which a key still does not open under the root key. It rises with every refresh until the key opens. The broker keeps the keys it has. |
| `felix_tenant_keys_dropped_by_snapshot_total` | counter | - | Tenants with encryption keys that an answer from the control plane left out. The broker keeps their keys and treats them as encrypting. |
| `felix_tenant_keys_dropped_unopened_total` | counter | - | Tenants the control plane no longer lists whose kept key did not open under the root keys held, so were left out and their shards refused, each counted once until it opens. The broker tries them again after 30 seconds, then less often, up to every 5 minutes. After a root rotation this is a deleted tenant whose key was not moved before the earlier root was removed. |
| `felix_tenant_keys_unresolved_tenants` | gauge | - | Tenants whose shards are refused because the broker does not yet know whether they encrypt. Non-zero while the control plane is unreachable after a restart. That includes a tenant with keys in the broker's copy that needs a new keyring: one is made only once the control plane has answered for the tenant in the running process, so a tenant the control plane no longer lists stays counted while its new shards are refused. `GET /encryption/tenant-keys` on the metrics listener gives the same count and whether the last refresh reached the control plane. |
| `felix_tenant_keys_tenants_without_root_key` | gauge | - | Tenants with an encryption key that a durable broker without a root key refuses, so it does not write them in the clear. Only such a broker reports it. Above 0 means the broker is misconfigured: set `FELIX_ENCRYPTION_ROOT_KEY_FILE` or `FELIX_ENCRYPTION_TRANSIT_ADDR` and restart it. Worth an alert. `GET /encryption/tenant-keys` reports it as `tenants_without_root_key`. |
| `felix_tenant_keys_keyrings_on_older_keys` | gauge | - | Open shards whose keyrings are still wrapped to a tenant key older than their tenant's current one. The broker rewraps open keyrings and recounts after every refresh pass and when a shard opens on an older key it cannot rewrap, so after a tenant key rotation this returns to 0; a value that stays above 0 means a rewrap is failing (the broker logs which shard). It counts open shards only: closed shards, `.kept/` copies, staged Raft snapshots and offloaded copies are not counted, so 0 is not a signal that an older tenant key can be destroyed. While `felix_tenant_keys_copy_unwritten` is 1, 0 says nothing: the new key is not in use yet, so no keyring counts as being on an older one. `GET /encryption/tenant-keys` reports it as `keyrings_on_older_keys`. |
| `felix_tenant_keys_census_keyrings_on_older_keys` | gauge | - | Shard directories whose keyring the last census found wrapped to a tenant key version that is not its tenant's current one here. The census reads every `keyring` file under the data directory, open or closed, in `.kept/` or in a copy being built (not `.deleted/` or `.discarded/`), at start, after each rewrap pass that follows a key change, and every 10 minutes. While `felix_tenant_keys_copy_unwritten` is 1, 0 says nothing here either. `GET /encryption/tenant-keys` shows the last census by version as `census.older`. |
| `felix_tenant_keys_census_offloaded_on_older_keys` | gauge | - | Shard directories with offloaded segments that the last census found uploaded under a tenant key version that is not their tenant's current one here. Each offload manifest entry names the version the shard's keyring was wrapped to at upload, and the census reads every manifest under the data directory. A version stays counted until those entries are removed, which today only a truncation or a reset does. `GET /encryption/tenant-keys` shows the count by version as `offloaded` in `census.older`, and tenants whose entries predate the version field as `census.unsure_tenants`. |
| `felix_tenant_keys_census_age_seconds` | gauge | - | Seconds since the last complete census of the keyrings in the data directory, or since the broker started taking them when none has completed. A census is incomplete when a keyring or offload manifest does not decode or cannot be read, when a shard with offload entries that name no version has a tenant the broker cannot tell, or when keyrings kept changing while it ran; the broker logs why and tries again at the next one. A value that keeps rising means every census is failing. |
| `felix_tenant_keys_census_refused_total` | counter | - | Census reports the control plane refused (409, or 404 before the node's record exists). A cluster member that encrypts sends its last census to `PUT /v1/nodes/{node_id}/tenant-key-census` when it changes and after each registration, once it has applied a key answer that carries a `seq`. A control plane below metadata level 67 refuses every one, and one restored from a backup refuses a census counted against keys from before the restore; the broker sends it again a minute later. A count that keeps rising on a fleet at level 67 means the control plane will not take this broker's census, and the broker holds back every tenant key retire as `never_reported`. |
| `felix_tenant_keys_rewrap_at_rest_failed_total` | counter | - | Keyrings of closed shards or `.kept/` copies that a rewrap pass at rest could not move to their tenant's current key. The broker walks the data directory for them after a tenant key changes and after a census counts keyrings on an older key that a walk can rewrap, rewrapping at most 64 a second; each failure is logged with its directory and tried again at the next such pass. A keyring of a tenant whose current key the broker does not hold is skipped, not counted here. |
| `felix_tenant_keys_rewrap_at_rest_skipped` | gauge | - | Keyrings on an older tenant key version that the last rewrap pass at rest left alone because no pass can move them: a tenant whose current key or older version this broker does not hold, a copy being built, a path through a symbolic link, or a `.kept/` copy whose shard cannot be named. Such keyrings are rewrapped when their shard opens, or stay until they are removed; the census still counts them, so they block retiring their version. |
| `felix_tenant_keys_copy_unwritten` | gauge | - | 1 while the broker cannot write its copy of the tenant keys in the data directory, 0 otherwise. A full or read-only disk is the usual cause, and the broker logs the error at most once a minute. Until the copy is written, the broker uses no new key: rotated tenants stay on their older key, a tenant that just got its first key gets no new shards on this broker and has its existing plaintext shards refused if they open again, and no tenant key version superseded meanwhile can be retired anywhere in the cluster. Worth an alert. The broker writes the copy again when the control plane next answers, so it needs both a writable disk and a reachable control plane. A broker that is starting and gets an answer that changes the copy stops if it cannot write it. |
| `felix_tenant_keys_retired_still_held` | gauge | - | Tenant key versions the control plane retired that the last complete census still found keyrings or offloaded segments under. The broker keeps such a version, rewraps those keyrings off it and logs each directory, and drops it once a census finds none. Above 0 means a retire went through while something here still needed the version, for example a data directory restored from a backup while the broker was stopped; worth an alert. |
| `felix_tenant_keys_retired_dropped_total` | counter | - | Retired tenant key versions the broker dropped from memory and from its copy of the tenant keys, each after a complete census of its own, started after it saw the retire, found nothing under it. |
| `felix_jwks_oldest_age_seconds` | gauge | - | Seconds since the oldest tenant JWKS the broker holds was fetched. Normally under about 615. A retired key can verify for this long, and keys older than 86400 are not used. |
| `felix_lease_tokens_issued_total` | counter | - | Lease tokens this broker minted as a lease key's owner. |
| `felix_lease_token_refusals_total` | counter | `reason` | Lease token mints refused, by `reason`: `lease_token`, `delegated`, `no_template` or `invalid_key` (nothing written), `expired` or `signing` (the write stands). |
| `felix_broker_stream_incarnation_refused_total` | counter | - | Stream registrations refused because they came from an older catalog than the one the broker holds. |
| `felix_broker_cache_incarnation_refused_total` | counter | - | Cache registrations refused for the same reason. |
| `felix_broker_durable_stream_skipped_total` | counter | - | Durable streams skipped because the broker has no durable storage configured. |
| `felix_broker_durable_stream_failed_total` | counter | - | Durable streams whose storage failed to open while registering. |

## Broker: cluster membership, leases and shards

How a broker joins the cluster, holds its lease and follows shard assignments.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_broker_membership_live` | gauge | - | `1` while the control plane considers this broker placeable. |
| `felix_broker_membership_registrations_total` | counter | `outcome` | Registration attempts: `registered`, `rejected` or `unavailable`. |
| `felix_broker_heartbeats_total` | counter | - | Heartbeats the control plane accepted. |
| `felix_broker_heartbeat_failures_total` | counter | `kind` | Heartbeats that did not land: `rejected` or `unavailable`. |
| `felix_broker_heartbeat_age_seconds` | gauge | - | Seconds since the last accepted heartbeat. Alert when it nears the control plane's expiry timeout. |
| `felix_restored_directory_total` | counter | - | Data directories found older than the node's last registration once the control plane answered, after a start from the control-plane view (`FELIX_START_WITHOUT_CONTROLPLANE`). The broker stopped for each. Any increase is a restore that kept its `storage-id`. |
| `felix_broker_open_file_limit` | gauge | - | The open-file limit the broker runs with, after it raised its soft limit to the hard limit at start. Each held shard keeps up to six files open, and the sealed-segment cache (`FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS`, 1,024 by default) up to that many more. See [Open files](/deployment/production/#open-files). |
| `felix_broker_lease_held` | gauge | - | `1` while this broker may serve the shards it leads. |
| `felix_broker_lease_expiries_total` | counter | - | Times the lease lapsed. Each is a window in which this broker's shards were unavailable here and not yet reassigned. |
| `felix_broker_lease_refusals_total` | counter | `boundary` | Requests refused because the lease was invalid. `boundary` is `admission`, `commit` or `ack` for writes and `read` for reads. A non-zero `commit` count means requests were outliving the lease. |
| `felix_broker_node_catalog_nodes` | gauge | - | Nodes in the address book this broker can forward to. Zero while assignments are known means every remote shard resolves to owner unavailable. |
| `felix_broker_node_catalog_refresh_failures_total` | counter | - | Node-catalog refreshes that failed. The previous catalog is kept, so routes go stale rather than disappear. |
| `felix_broker_fleet_feature_enabled` | gauge | `feature` | `1` for each fleet feature this broker has enabled, `0` for one it reported that no operator has finalized yet. |
| `felix_broker_shard_assignments` | gauge | - | Assignments held after the last snapshot. |
| `felix_broker_shard_open_failures_total` | counter | - | Local logs that could not be opened. Rises again on every retry. Non-zero means a shard the cluster believes is placed here is not being served; `felix_broker_raft_shards_open_failed` says whether one still is not. |
| `felix_broker_shard_open_file_limit_total` | counter | - | Shard opens put off because the broker was out of file descriptors. Each shard is opened again on the next assignment pass. See [Open files](/deployment/production/#open-files). |
| `felix_broker_shard_watch_checkpoint` | gauge | - | Checkpoint the assignment watch has reached. Compare with the control plane's `next_seq` to see lag. |
| `felix_broker_shard_watch_snapshots_total` | counter | - | Assignment snapshots taken. Rises at start and on every forced resync. |
| `felix_broker_shard_watch_resyncs_total` | counter | `reason` | Forced resyncs: `gap_in_history` or `sequence_reset`. |
| `felix_broker_shard_watch_failures_total` | counter | - | Watch polls that failed outright. |
| `felix_broker_shard_watch_withheld_rereads_total` | counter | - | Snapshots a Raft broker took to read again a target the control plane withheld from a shard it holds none for, or the voters of a move to a leader outside the shard's set. Rising for long means a registered broker has not acknowledged the placement incarnation, or a move is not finishing. |
| `felix_broker_shard_changes_applied_total` | counter | - | Assignment changes applied. |
| `felix_broker_shard_changes_stale_total` | counter | - | Changes ignored for carrying a generation at or below the one held. Routine in small numbers; it is what makes duplicate delivery harmless. |

## Broker: forwarding and peer transport

Broker-to-broker traffic: publishes forwarded to a shard's owner and the peer connections that carry them and replication.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_broker_forwards_total` | counter | `outcome` | Publishes this broker forwarded to an owner, by outcome. |
| `felix_broker_forward_retries_total` | counter | - | Forward attempts after the first: a redirect followed or a retryable refusal retried. Rising steadily means the routing view is churning. |
| `felix_broker_peer_connections` | gauge | - | Live peer connections. |
| `felix_broker_peer_streams` | gauge | - | Multiplexed request streams open across all peers. |
| `felix_broker_peer_connect_attempts_total` | counter | `outcome` | Connection attempts: `connected`, `unreachable` or `handshake`. |
| `felix_broker_peer_connection_losses_total` | counter | `reason` | Connections that dropped after being established. |
| `felix_broker_peer_reconnects_total` | counter | - | Redials after a loss. |
| `felix_broker_peer_lanes_replaced_total` | counter | - | Request streams replaced because the peer stopped answering on them. |
| `felix_broker_peer_requests_total` | counter | `outcome` | Requests sent to peers. |
| `felix_broker_peer_requests_shed_total` | counter | - | Requests refused before sending because the peer was at its in-flight limit. Nothing was attempted. |
| `felix_broker_peer_request_seconds` | histogram | `outcome` | Round-trip latency of a request to a peer. |
| `felix_broker_peer_served_total` | counter | `outcome` | Requests this broker served for a peer. |
| `felix_broker_raft_shards_short_placement` | gauge | - | Raft shards on this broker that no group forms for because placement names fewer brokers than the stream's replication factor. The broker also warns once per shard and placement generation, naming the shard, the replication factor and the brokers placed. A value that stays above zero means too few brokers are registered for the stream: register more, or create the stream with a lower replication factor. |
| `felix_broker_raft_shards_off_placement` | gauge | - | Raft shards open on this broker whose group's voters are not the brokers placement names for the shard. The group's leader moves it to the target the control plane sends, so this drops back to zero once the group converges. A value that stays above zero is a member swap that is not finishing: a member of the group is down, or the new copy has not caught up. |
| `felix_broker_raft_shards_led` | gauge | - | Raft shards whose current term this broker leads and serves writes for. Refreshed every shard feed pass, so it can trail a leader change by a couple of seconds. |
| `felix_broker_raft_shards_led_off_placement` | gauge | - | Raft shards this broker leads whose placement names another broker as leader. The leader hands such a shard over once the named broker is caught up, so this stays above zero while a hand-over is held back (that broker is behind or down, another voter is, or the transfer is backing off), or for good when the named broker holds no voter of the group, as after a move placement staged but Raft did not carry out. |
| `felix_broker_raft_shards_open_failed` | gauge | - | Raft shards placed on this broker whose copy it could not open the last time it tried, because the log is damaged or the disk takes no writes. It is in no majority until an open succeeds. A damaged copy is tried again after 1 second, then less often, up to once a minute, or ten times as long as the failed open took if that is longer, up to ten minutes. A broker restart clears the wait. A copy that placement has moved to another broker is not counted. `felixctl inspect shard` shows such a copy as `failed` with the error. |
| `felix_broker_raft_shards_stopped_on_storage_error` | gauge | - | Raft shards whose copy on this broker was stopped by a storage error, such as a failed fsync, and has not heard a leader since. The other copies serve the shard, and this broker reopens its copy under a new copy id. `shard_inspect` on this broker shows the term and the error; a client refused for the shard is not told the error. A value that stays above zero is a copy that cannot catch up: with one replica, or when every copy stopped, the shard needs a re-form. Check the disk either way. |
| `felix_broker_raft_shards_cold_read_damaged` | gauge | - | Open Raft shards on this broker whose leader hit a damaged frame in a cold sealed segment while trying to catch up a replica. Rather than stopping the leader in a crash loop, the leader keeps serving the healthy tail (or transfers leadership to another healthy voter when one exists) while failing only the affected replica's catch-up. `shard_inspect` shows the affected replica as `halted` with the corruption error. |
| `felix_broker_raft_append_ended_behind_ack_total` | counter | `answer` (`refused`, `error`) | Streams of appends from a Raft leader to a follower that ended on a refusal or an error coming after an acknowledgement in the same stream. The leader sends the rest again from what was acknowledged, one round trip later. A follower takes a leader's appends in the order sent, so this stays near zero; a steady rate means appends are lost or reordered between the brokers. |
| `felix_broker_raft_retention_trims_refused_total` | counter | - | Retention passes on a Raft shard's leader that could not hide what the stream's retention drops: the trim was refused, for example before the fleet finalizes `raft_head_trim` or on a stream holding atomic commits, or it failed. The leader logs a warning when the reason changes. |
| `felix_broker_raft_root_held` | gauge | - | `1` while the broker holds its data root because neither the run witness nor the control plane has a copy of its root sequence, so no Raft member on the broker opens, and `0` once the broker starts opening its root otherwise. The log says why once. Anything that stays at `1` needs an operator: see [the root sequence](https://github.com/GetFelix/felix/blob/main/docs/per-shard-raft.md). |
| `felix_broker_peer_inbound_rejected_total` | counter | `reason` | Inbound peer connections refused: `alpn` or `handshake`. |

## Replication

The per-shard Raft groups: elections, membership, snapshots and how a leader replicates to its followers. See [Durable storage](/architecture/durable-storage/) for how the log underneath behaves.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_broker_raft_peer_refusals_total` | counter | `reason` | Sends of Raft messages this broker refused to a peer, by `reason`; a refused batch of heartbeats counts once. `layout`: the peer's handshake states Raft layouts this build does not write, as when two builds on different layouts meet in an upgrade. Raft sees that peer as unreachable, and the broker logs a warning naming both ranges about once a minute per peer. A value that keeps rising means a group's voters run builds that cannot talk; finish the upgrade or roll back. |
| `felix_broker_raft_ticker_restarts_total` | counter | - | Times the per-shard Raft ticker ended on a panic and was started again. Any increase is a bug: no Raft group on the broker heartbeats or notices a timeout while the ticker is down. |
| `felix_broker_raft_elections_in_flight` | gauge | - | Raft members on this broker let stand whose election is not over. Starts at `FELIX_SHARD_RAFT_ELECTIONS_AT_ONCE` and may reach four times that while elections win and vote saves keep up. |
| `felix_broker_raft_elections_waiting` | gauge | - | Raft members on this broker whose wait for a leader ran out and that wait for a place to stand. Many for long means the groups here lost their leaders together and the disk is slow to take the votes. |
| `felix_broker_raft_dropped_ticks_total` | counter | - | Timer checks the per-shard Raft ticker dropped because a group had not taken the previous one by the next interval, across every group on the broker. A dropped check loses nothing, since the next one does the same work; a rising count means some group is too busy to look at its timers. |
| `felix_broker_raft_tail_cache_bytes` | gauge | - | Record bytes the Raft logs on the broker hold in memory so replication and apply read the newest entries without the segments, across the shard groups (the metadata group's log is not counted). Bounded, softly, by `RuntimeConfig::tail_cache_bytes` (256 MiB by default). With several runtimes in one process, the last to report wins. A read the cache cannot serve goes to the segments, so a value at the cap costs reads, not correctness. |
| `felix_broker_raft_membership_converging` | gauge | - | Per-shard Raft groups this broker leads whose membership is on the way to the control plane's target: a step is being written, or the leader is waiting for one to commit or for a new member to catch up. |
| `felix_broker_raft_membership_stuck` | gauge | - | Per-shard Raft groups this broker leads where no membership step has gone through after repeated tries, or where a step was refused outright. The group keeps serving with the membership it has. A value that stays above zero means a target cannot be reached. |
| `felix_broker_raft_membership_steps_total` | counter | `step` | Membership steps this broker wrote as a group's leader: `add_learner`, `change`, `stamp`, `leave_joint`, `transfer`, or `placed_transfer` for a hand-over to placement's leader. |
| `felix_broker_raft_placed_transfers_total` | counter | `outcome`, `why` | Hand-overs to the leader placement names, by `outcome`: `landed` (this broker stopped leading), `failed` (it still led after the term ended, so it backs off), or `held`, counted once per reason, with `why` one of `unsettled`, `lagging`, `degraded`, `budget`, `unheard` (no majority answered the leader just before the transfer). |
| `felix_broker_raft_snapshot_unsendable_total` | counter | - | Snapshot sends a Raft group's leader refused to start, one per attempt, because the snapshot was over the 1 GiB a member takes. Counts stream and cache groups. A member behind its leader's purge cannot catch up while this grows, and openraft tries again after its backoff, so one stuck member adds one per retry. A warning names the group and the member, once a minute per member. A cache group stays under the cap unless it is already past its state bound. |
| `felix_broker_raft_backup_holds_ended_total` | counter | `reason` | Cache shards that snapshotted while a backup was holding their snapshots back. `reason` is `shard_bytes` (the shard's log gained 1 GiB during the hold), `broker_bytes` (the broker's held logs gained 5 GiB together, and this shard's the most) or `time` (twenty minutes of deferring, under repeated requests). A copy of that shard under way at the time may not restore: run `restore-point --check` on it. |
| `felix_broker_raft_held_base_refusals_total` | counter | `reason` | Gap snapshots a learner of a re-formed stream group refused although it held the records below the gap it pulled. `reason` is `held_above_floor` (its log starts above the snapshot's floor), `floor_past_base`, `not_gap_end` (the snapshot is not the one at the gap's end, or the learner's epoch file names an older base) or `unreadable`. Any increase means the learner is not catching up: it logs why every 30 seconds, and drops the base and pulls it again up to four times per re-form, waiting longer each time. |
| `felix_broker_raft_snapshots_installed_total` | counter | `kind` | Snapshots a Raft member on this broker was sent by its group's leader and installed, by `kind`: `cache` or `stream`. A member that builds its own snapshot does not count one. A cache member installs one when it is further behind than the entries its leader keeps under its last snapshot (`FELIX_SHARD_RAFT_CACHE_LOG_KEEP`). |
| `felix_broker_raft_conditional_backstop_blanks_total` | counter | - | Conditional publishes, commits and trims that a shard leader stored as a blank because they reached the append off their expected offset. The leader sends each one with a precondition that should make this impossible, so any increase is a bug, and the broker logs an error with the index. The write is still refused: nothing off its offset is kept. |
| `felix_broker_raft_membership_refusals_total` | counter | `kind` | Membership steps that were not written: `transient` (tried again), `permanent` (reported stuck) or `broken` (a safety check failed, which is a bug). |
| `felix_broker_raft_fault_withheld_total` | counter | - | Appends to a member that were cut short or not sent because they carried a voter change the test fault hook withholds. Counts only in debug and `fault-injection` builds with `FELIX_RAFT_WITHHOLD_FILE` set. A release broker never records it. |
| `felix_broker_raft_fault_change_delivered_total` | counter | - | Appends to a member that carried a voter change a withhold line names, sent whole and acknowledged past it, so the member now holds the change. Counts only when the test fault hook is active, like `felix_broker_raft_fault_withheld_total`. |

## Storage

The durable log. Every series is process-wide, not per stream. Read `felix_storage_sync_duration_seconds` for the cost of the fsync policy and `felix_storage_sync_batch_appends` for group-commit fan-in. See [Durable storage](/architecture/durable-storage/).

A broker keeps every shard's log as Raft frames. These count appends, flushes
and group commit like the older record log, which only the storage library
opens. Each replica counts what it writes to its own disk, so a shard with three
copies is counted three times across the cluster.

Some series still come from the record log alone. On a broker's `/metrics` you
will not see `felix_storage_append_duration_seconds`, `felix_storage_read_*`,
`felix_storage_recovery_*`, `felix_storage_replica_state_*`,
`felix_storage_retention_*`, `felix_storage_offload_*`,
`felix_storage_segment_roll_*`, `felix_storage_segment_count`,
`felix_storage_unsynced_bytes`, `felix_storage_open_sealed_segments`,
`felix_storage_index_write_failures_total` or
`felix_storage_producer_state_rebuilt_total`. For a shard's retention use
`felix_broker_raft_retention_trims_refused_total`.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_storage_append_records_total` | counter | - | Records written to the log. A batch counts each of its records. |
| `felix_storage_append_bytes_total` | counter | - | Encoded bytes written, record and frame headers included. |
| `felix_storage_append_batch_records` | histogram | - | Records per log write. Batch size is the main lever on syscall cost. |
| `felix_storage_append_duration_seconds` | histogram | - | End-to-end time for an append, including any durability wait. |
| `felix_storage_sync_total` | counter | - | Device flushes performed. |
| `felix_storage_sync_duration_seconds` | histogram | - | Time inside a single flush. |
| `felix_storage_sync_batch_appends` | histogram | - | Records made durable by one `OnCommit` flush: the group-commit fan-in. Near 1 under concurrent load means appends are serializing on the device. |
| `felix_storage_sync_failures_total` | counter | - | Flushes that failed. Any non-zero value means acknowledged durability is in doubt. |
| `felix_storage_unsynced_bytes` | gauge | - | Bytes written but not yet flushed: what a crash would lose right now. |
| `felix_storage_disk_free_bytes` | gauge | `root` | Bytes free on the volume of the durable root, read once a second. |
| `felix_storage_disk_low` | gauge | `root` | 1 while less than 5% of the volume or 5 GiB is free, whichever is smaller, or while the broker refuses new data below `FELIX_DISK_RESERVE_BYTES`. 0 otherwise. |
| `felix_storage_full_total` | counter | - | Writes and file creations refused because the device or quota was full. |
| `felix_storage_index_write_failures_total` | counter | - | Sparse index writes that failed. Non-fatal, the index is rebuilt on open, but a persistent rise makes every restart pay a rebuild scan. |
| `felix_storage_replica_state_writes_total` | counter | - | Replica-state files written: a raised accepted generation, a commit offset or a retention hold. |
| `felix_storage_replica_state_write_duration_seconds` | histogram | - | Time to write a replica-state file. |
| `felix_storage_segment_roll_total` | counter | - | Segment rollovers. |
| `felix_storage_segment_roll_background_total` | counter | - | Rollovers started in the background, off the append path. |
| `felix_storage_segment_roll_failed_total` | counter | - | Background rollovers that failed and degraded the log. |
| `felix_storage_segment_roll_discarded_total` | counter | - | Prepared segments discarded because the tail moved on before the swap. |
| `felix_storage_segment_reserve_failed_total` | counter | - | Extensions of an active segment's block reservation that failed. Appends carry on and allocate as they write. |
| `felix_storage_segment_count` | gauge | - | Segments currently on disk for a shard. |
| `felix_storage_plaintext_segments` | gauge | - | Segments still in the clear under the shards open with an encryption keyring: written before their tenant had a key. Nothing new is written in the clear once a shard has a keyring, so this falls as retention removes them. Measured in the background as a shard opens and after its keys are pruned. |
| `felix_storage_raft_kept_copies` | gauge | - | Shard directories a Raft rotation moved aside that are still on disk, summed over data roots. Measured in the background after a rotation, a reclaim or a stream delete. |
| `felix_storage_raft_kept_copy_bytes` | gauge | - | Bytes those directories hold. |
| `felix_storage_raft_log_mark_age_seconds` | gauge | - | Seconds since the batched Raft log marks of a data root were last written up to the flushed logs. About the batch interval (1 s) when healthy. From five intervals the root's Raft shards' appends wait until the marks are written again. |
| `felix_storage_raft_log_slow_calls_total` | counter | `call` | Calls openraft made into a Raft log on the member's core that took longer than a heartbeat: `append`, `purge`, `truncate_after`, `save_vote`, `save_committed` or `get_log_state`. While one runs the member sends no heartbeat and takes no write. Each is also logged as a warning, at most every ten seconds per log. |
| `felix_storage_raft_log_seal_ceiling_total` | counter | - | Raft log appends that filled a segment to its ceiling while the seal of the segment before it was still pending. The appends write on past the ceiling without waiting. |
| `felix_storage_raft_log_admit_wait_seconds` | histogram | - | How long a Raft leader held a drain of writes before proposing it: up to 2.5 s from when a write was queued, while a segment's worth of its log was unsynced or for a seal its log has written past the ceiling for, or, in a group with other voters, while more than half its log's ceiling overshoot was unsynced and would take over 500 ms to sync at the measured rate. A paced drain waits its bytes over the measured sync rate, after the drain before it. |
| `felix_storage_raft_log_ceiling_passed_total` | counter | - | Seals a Raft log's appends wrote on past the ceiling for while the seal was still pending. Later appends for the same seal go past without counting. A steady rise means the disk is not keeping up with the writes. |
| `felix_storage_raft_log_roll_fallback_total` | counter | - | Raft log segment rolls that found no spare segment ready and created the file under the log's lock. |
| `felix_storage_open_sealed_segments` | gauge | - | Sealed segments whose index is in memory, across every log. At most `FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS`. |
| `felix_storage_retention_segments_deleted_total` | counter | - | Sealed segments deleted by retention. |
| `felix_storage_retention_bytes_reclaimed_total` | counter | - | Bytes reclaimed by retention. |
| `felix_storage_retention_base_offset` | gauge | - | Oldest offset still readable. Rises only when retention deletes a segment. |
| `felix_storage_retention_failures_total` | counter | - | Retention passes that failed. The next pass retries, but a persistent rise means the log grows unbounded. |
| `felix_storage_offload_segments_total` | counter | - | Sealed segments copied to the object store, verified and recorded. |
| `felix_storage_offload_bytes_total` | counter | - | Bytes copied to the object store. |
| `felix_storage_offload_failures_total` | counter | - | Segment offloads that failed. The segment stays local and retention cannot delete it until a later pass succeeds. |
| `felix_storage_offload_failing_logs` | gauge | - | Offloaded logs whose last pass failed. Non-zero means local disk is growing past retention. |
| `felix_storage_offload_held_bytes` | gauge | - | Bytes retention would delete but keeps because they have no recorded copy yet. |
| `felix_storage_read_records_total` | counter | - | Records returned by range reads. |
| `felix_storage_read_bytes_total` | counter | - | Payload bytes returned by range reads. |
| `felix_storage_read_duration_seconds` | histogram | - | Time to serve a range read. |
| `felix_storage_recovery_duration_seconds` | histogram | - | Time spent validating segments at startup. |
| `felix_storage_recovery_truncated_bytes` | counter | - | Bytes discarded from a torn tail during recovery. |
| `felix_storage_recovery_abandoned_rolls_total` | counter | - | Empty segments removed at startup because a rollover never installed them. |
| `felix_storage_recovery_index_rebuilds_total` | counter | - | Indexes rebuilt because they were missing or stale. |
| `felix_storage_producer_state_rebuilt_total` | counter | - | Opens or truncations that rebuilt producer state from sealed segments because the snapshot was missing or out of date. |

## Kafka gateway

Served by the Kafka-compatible listener. See [Kafka compatibility](/features/kafka/).

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_kafka_connections` | gauge | - | Open Kafka connections. |
| `felix_kafka_connections_total` | counter | - | Kafka connections accepted. |
| `felix_kafka_requests_total` | counter | `api`, `error` | Kafka requests by API and error. |
| `felix_kafka_refused_total` | counter | `reason` | Connections or requests refused, by `reason`. |
| `felix_kafka_produce_records_total` | counter | - | Records produced. |
| `felix_kafka_produce_bytes_total` | counter | - | Bytes produced. |
| `felix_kafka_produce_duplicate_records_total` | counter | - | Produced records recognized as duplicates of an earlier retry. |
| `felix_kafka_produce_dropped_total` | counter | `field` | Produced keys and headers not stored, by `field` (`key` or `headers`): the listener has not opted in with `FELIX_KAFKA_RECORD_HEADERS`, or the broker does not accept record headers yet. |
| `felix_kafka_produce_errors_total` | counter | `error` | Produce failures by error. |
| `felix_kafka_produce_refused_total` | counter | `reason` | Refused produce partitions whose Kafka error does not say why, by `reason`: `record_headers_not_finalized` is a key or header for a per-shard Raft partition before the cluster finalizes `raft_record_headers` (answered `INVALID_RECORD`). |
| `felix_kafka_fetch_records_total` | counter | - | Records returned to fetches. |
| `felix_kafka_fetch_bytes_total` | counter | - | Bytes returned to fetches. |
| `felix_kafka_fetch_waits_total` | counter | `outcome` | Fetches that waited for data, by how the wait ended. |
| `felix_kafka_fetch_wait_seconds` | histogram | - | How long fetches waited for data. |

## MQTT listener

Served by the MQTT listener, when `FELIX_MQTT_LISTEN` is set. See [MQTT](/features/mqtt/).

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_mqtt_connections` | gauge | - | Open MQTT connections. |
| `felix_mqtt_connections_total` | counter | - | MQTT connections that reached the connection loop. |
| `felix_mqtt_refused_total` | counter | `reason` | Connections or requests the listener turned away, by `reason`. The reasons are listed in [observability](/features/observability/). |
| `felix_mqtt_published_total` | counter | `qos` | Messages written to a mounted stream, by `qos` (`0` or `1`). |
| `felix_mqtt_delivered_total` | counter | `qos` | Messages sent to MQTT subscribers, by `qos` (`0` or `1`). |
| `felix_mqtt_dropped_total` | counter | `reason` | Messages a subscriber did not get: `queue_full` (QoS 0, its queue was full), `expired`, `retention` (the log no longer held it), or `client_max_packet_size` (larger than the 5.0 client's `Maximum Packet Size`, discarded as if delivered). |
| `felix_mqtt_readers` | gauge | - | Subscription reader tasks running, against `FELIX_MQTT_MAX_READERS`. |

## Control plane: placement

Shard placement and moves, run by the instance holding the placement lease.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_placement_lease_held` | gauge | - | `1` while this instance holds the placement lease. Across instances the sum is 1, or 0 for up to a lease period after the holder stops without releasing it. |
| `felix_placement_lease_takeovers_total` | counter | - | Times this instance took the placement lease. |
| `felix_placement_writes_fenced_total` | counter | - | Passes and operator requests not written because another placement write landed after they read the store. The next pass re-plans. |
| `felix_shard_assignment_write_conflicts_total` | counter | - | Placement writes that lost a compare-and-set against a concurrent write. |
| `felix_shard_assignment_changes_total` | counter | `op` | Shard assignment changes published to the changefeed, by `op`. |
| `felix_shards_placed_total` | counter | - | Shards assigned a leader. |
| `felix_shards_unplaceable` | gauge | - | Shards with no eligible leader right now. Non-zero means capacity or liveness needs attention. |
| `felix_shards_without_majority` | gauge | - | Durable shards whose group has no majority of its voters on serving brokers, so they take no writes. Placement keeps such a shard where it is, so `felix_shards_unplaceable` does not count it. Set by the instance that runs placement; the control-plane log names the shards. |
| `felix_shards_under_replicated` | gauge | - | Shards with fewer copies on serving brokers than their replication factor. |
| `felix_shards_zone_unspread` | gauge | - | Shards whose copies share a zone although live brokers in other zones could hold them. |
| `felix_shard_replicas_missing` | gauge | - | Copies that under-replicated shards are missing between them. |
| `felix_shard_moves_waiting` | gauge | - | Moves that could not advance in the last pass. |
| `felix_shards_on_internal_nodes` | gauge | - | Shards with a copy on an internal node and no live node to move it to, as of the last placement pass. |
| `felix_shard_moves_timed_out_total` | counter | - | Operator moves of a Raft shard's leader within its set that did not land in time and were given up. |
| `felix_shard_move_steps_total` | counter | `step` | Move steps written, by step. |
| `felix_shard_reconcile_failures_total` | counter | - | Passes that could not read the catalog at all. |

## Control plane: nodes and catalog

Broker membership and the stream, cache and tenant catalog.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_node_count` | gauge | `lifecycle`, `region` | Registered brokers, by lifecycle and region. |
| `felix_node_registrations_total` | counter | `outcome` | Registration attempts: `new`, `restart` or `rejected`. |
| `felix_node_transitions_total` | counter | `from`, `to` | Lifecycle moves. `live -> down` is the failure signal. |
| `felix_node_expiry_total` | counter | - | Nodes moved to `down` by the expiry sweep. |
| `felix_node_expiry_failures_total` | counter | - | Expiry sweeps that failed outright. Non-zero means liveness is stale. |
| `felix_node_changes_total` | counter | `op` | Membership changes published to the changefeed, by `op`. |
| `felix_streams_total` | gauge | - | Streams in the catalog. |
| `felix_stream_changes_total` | counter | `op` | Stream catalog changes, by `op`. |
| `felix_stream_delete_fences_completed_total` | counter | | Stream deletes whose deleted Raft groups a majority of every voter set reported stopped. |
| `felix_caches_total` | gauge | - | Caches in the catalog. |
| `felix_cache_changes_total` | counter | `op` | Cache catalog changes, by `op`. |
| `felix_tenant_storage_used_bytes` | gauge | `tenant_id` | Reported durable storage used by each tenant across replicas. |
| `felix_tenant_storage_limit_bytes` | gauge | `tenant_id` | Effective durable storage limit in bytes for each limited tenant. |

## Control plane: authentication

Token issue, refresh and revocation on the control plane.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_controlplane_auth_rejected_total` | counter | `reason` | Credential refusals, by `reason` from a closed set. |
| `felix_tenant_key_retires_total` | counter | `outcome` | Tenant key version retires (`DELETE /v1/tenants/{t}/encryption-keys/{kid}`), by `outcome`: `retired`, `already_retired` for a retried call, or `refused` when the retirement check blocked it, at the request or as the command applied. |
| `felix_audit_records_dropped_total` | counter | `reason` | [Audit records](/security/audit-log/) not committed: `rate_limited`, `busy`, `store`, `level_pending`, `closed`. |
| `felix_bootstrap_attempts_total` | counter | `outcome`, `reason` | Tenant bootstrap attempts. Bootstrap is presented once per tenant by an operator, so anything but the normal outcomes is a misconfigured deploy or someone probing. |
| `felix_delegated_tokens_issued_total` | counter | - | Delegated tokens minted. |
| `felix_refresh_tokens_issued_total` | counter | `via` | Refresh tokens issued, by how (`via`). |
| `felix_refresh_tokens_revoked_total` | counter | - | Refresh tokens revoked. |
| `felix_refresh_token_replays_total` | counter | - | Refresh tokens presented after being rotated away, outside the grace window. A leaked token is the usual cause. |
| `felix_refresh_token_grace_reuses_total` | counter | - | Refresh tokens reused inside the grace window, as after a lost response. |
| `felix_refresh_token_bad_secret_total` | counter | - | Refresh attempts with a wrong secret. |
| `felix_principal_revocations_total` | counter | - | Principals revoked through the admin API. |

## Control plane: metadata Raft

Present when the control plane runs its metadata Raft group.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_meta_raft_is_leader` | gauge | - | `1` on the member that is currently leader. |
| `felix_meta_raft_floor_blocked` | gauge | - | `1` while this member, after losing its volume, is blocked because more members lost theirs than the group survives, and the block has outlasted `FELIX_RAFT_FLOOR_REPORT_AFTER_MS`. It clears when a withheld member catches up or an operator waives the lost members. |
| `felix_meta_raft_leader_known` | gauge | - | `1` while this member knows who the leader is. |
| `felix_meta_raft_term` | gauge | - | Current Raft term. A term that keeps climbing means elections are not settling. A term of 2^62 or more is shown with 2^62 taken off. |
| `felix_meta_raft_last_log_index` | gauge | - | Index of the last log entry. |
| `felix_meta_raft_last_applied_index` | gauge | - | Index of the last entry applied. A gap to the last log index is apply lag. |
| `felix_meta_raft_snapshot_index` | gauge | - | Index of the last snapshot. |
| `felix_meta_raft_snapshot_bytes` | gauge | - | Size of the last snapshot this member built, in bytes. A follower refuses a snapshot over `FELIX_RAFT_SNAPSHOT_MAX_BYTES`, so alert well before this reaches it; the member logs an error once it passes half. |
| `felix_meta_raft_member_below_floor` | gauge | `member` | `1` while replication to a Raft `member` is held back because its log is below the group's join floor, as after a wiped volume. Clears when the member catches up. |
| `felix_meta_raft_forwarded_proposals_total` | counter | - | Proposals a follower forwarded to the leader. Informational; forwarding is correct, one hop more. |
| `felix_meta_raft_deduplicated_proposals_total` | counter | - | Proposals answered from the applied record because a retry carried an id already applied. |
| `felix_meta_raft_write_timeouts_total` | counter | - | Proposals that ran out their whole budget, which means no leader or no quorum. Alert on this. |
| `felix_meta_raft_peer_rejected_total` | counter | `reason` | Raft peer requests refused, by `reason`: `cluster_id`, `token`, `target` for a request meant for another member, `incarnation` for one meant for another incarnation of this member, sent by an incarnation other than the one recorded for its sender, or naming no sender once incarnations are recorded, or `command` for a proposal a peer may not send (an import, or audit records under another member's name). |
| `felix_meta_raft_peer_token_accepted_total` | counter | `token` | Raft peer requests accepted, by which configured token they carried: `current`, `next` or `previous`. When `previous` stops growing during a rotation, nothing sends the old token. |
| `felix_meta_raft_unsupported_commands_total` | counter | - | Commands this member's build does not understand. In a mixed-version group the member's state now differs from a newer leader's. |

## Clients

Recorded in the process using the Rust client (and the bindings built on it), not on the broker. Metrics marked as telemetry only are recorded only in a client built with the `telemetry` feature.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_client_sub_queue_enqueued_total` | counter | - | Frames placed on the client's subscribe queue. |
| `felix_client_sub_queue_dequeued_total` | counter | - | Frames taken off the client's subscribe queue. |
| `felix_client_sub_queue_dropped_total` | counter | - | Frames dropped because the client's subscribe queue was full. The application is not keeping up. |
| `felix_client_sub_queue_len` | gauge | - | Frames waiting in the client's subscribe queue. |
| `felix_client_sub_dispatch_enqueued_total` | counter | - | Events placed on the dispatch queue to application callbacks. |
| `felix_client_sub_dispatch_dropped_total` | counter | - | Events dropped because the dispatch queue was full. |
| `felix_client_publish_forwarded_total` | counter | `owner` | Publishes the broker had to relay to another broker, by `owner`. Telemetry only. A relayed publish costs roughly half the throughput per core; route to the owner instead. |
| `felix_client_publish_cancelled_after_enqueue_total` | counter | - | Publishes whose caller went away after the publish was queued. Telemetry only. |
| `felix_client_cache_conn_ops` | gauge | `conn` | Cache operations in flight on a connection. Telemetry only. |
| `felix_client_cache_conn_ops_total` | counter | `conn` | Cache operations sent on a connection. Telemetry only. |
| `felix_client_event_conn_subscriptions` | gauge | `conn` | Subscriptions on a connection. Telemetry only. |
| `felix_client_event_conn_subscriptions_total` | counter | `conn` | Subscriptions opened on a connection. Telemetry only. |

## Per-stage latency histograms (telemetry builds)

Stage timings for performance work, recorded in nanoseconds only when the broker or client is built with the `telemetry` feature. They answer where a request spent its time, not whether it is healthy. See [Per-stage telemetry](/features/observability/#per-stage-telemetry). The names without a `felix_` prefix are the same kind of series. Series labelled `connection_id` have one series per subscriber connection and are meant for a short test run, not for a long-lived production scrape.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_broker_decode_ns` | histogram | - | Frame decode on the broker. |
| `felix_broker_ingress_enqueue_ns` | histogram | - | Placing a publish on the ingress queue. |
| `felix_broker_quic_write_ns` | histogram | - | Writing a response to the QUIC stream. |
| `felix_broker_sub_prefix_build_ns` | histogram | - | Building the per-subscriber frame prefix. |
| `felix_broker_sub_queue_wait_ns` | histogram | - | Waiting to enqueue to a subscriber connection's writer. |
| `felix_client_encode_ns` | histogram | - | Encoding a publish on the client. |
| `felix_client_write_ns` | histogram | - | Writing a publish to the connection. |
| `broker_publish_lookup_ns` | histogram | - | Stream lookup on a publish. |
| `broker_publish_send_ns` | histogram | - | Handing a publish to the stream. |
| `broker_publish_append_ns` | histogram | - | Appending a publish to an in-memory stream. |
| `broker_publish_durable_append_ns` | histogram | - | Appending a publish to the durable log. |
| `broker_publish_fanout_total_ns` | histogram | - | Fanning a publish out to subscribers. |
| `broker_sub_lane_enqueue_ns` | histogram | `lane` | Enqueueing to a subscriber writer lane. |
| `broker_sub_lane_enqueue_block_ns` | histogram | `lane` | Time blocked enqueueing to a full lane. |
| `broker_sub_lane_enqueued_total` | counter | `lane` | Commands enqueued to a lane. |
| `broker_sub_lane_queue_wait_ns` | histogram | `connection_id` | Time a command waited in a lane. |
| `broker_sub_conn_enqueue_wait_ns` | histogram | `connection_id` | Waiting to enqueue to a connection. |
| `broker_sub_conn_write_calls_total` | counter | `connection_id` | Write calls on a subscriber connection. |
| `broker_sub_conn_writes_per_flush` | histogram | `connection_id` | Writes coalesced per flush. |
| `broker_sub_conn_write_ns` | histogram | `connection_id` | Time to write to a subscriber connection. |
| `broker_sub_conn_write_await_ns` | histogram | `connection_id` | Same measurement as `broker_sub_conn_write_ns`, recorded under a second name. |
| `broker_sub_conn_write_errors_total` | counter | `connection_id` | Subscriber writes that failed and removed a subscriber. |
| `broker_sub_conn_bytes_written_total` | counter | `connection_id` | Bytes written to a subscriber connection. |
| `broker_sub_conn_avg_bytes_per_write` | histogram | `connection_id` | Bytes per write call on a subscriber connection. |
| `broker_sub_lane_dequeue_to_write_start_ns` | histogram | `connection_id` | Time from a command leaving a lane to its write starting. |
| `broker_sub_lane_queue_len_highwater` | counter | `lane` | Increments each time a lane's queue length passes its previous high-water mark, so the total is the high-water mark. |
| `broker_sub_time_to_first_dequeue_ns` | histogram | `connection_id` | Time from a connection's first enqueue to its first dequeue. |
| `broker_sub_stream_mode_fallback_total` | counter | `mode` | Subscribes that asked for the `hashed_pool` stream mode, which is not enabled yet, and got a stream per subscriber instead. |
| `broker_sub_write_blocked_ns` | histogram | - | Time a subscriber write was blocked. |
| `client_pub_enqueue_wait_ns` | histogram | - | Waiting to enqueue a publish. |
| `client_send_await_ns` | histogram | - | Awaiting a send to complete. |
| `client_ack_read_wait_ns` | histogram | - | Waiting to read an ack. |
| `client_ack_decode_ns` | histogram | - | Decoding an ack. |
| `client_sub_read_await_ns` | histogram | - | Awaiting a read on a subscription. |
| `client_sub_consumer_gap_ns` | histogram | - | Gap between consumer polls. |
| `client_sub_poll_gap_ns` | histogram | - | Gap between pipeline polls. |
| `client_sub_queue_wait_ns` | histogram | - | Time a frame waited in the subscribe queue. |
| `client_sub_time_in_queue_ns` | histogram | - | Same measurement as `client_sub_queue_wait_ns`, under its older name. |
| `sub_decode_ns` | histogram | - | Decoding a delivered frame on the client. |
| `sub_dispatch_ns` | histogram | - | Dispatching an event to the application. |
| `client_e2e_latency_ns` | histogram | - | Publish-to-delivery latency, when the benchmark timestamp is embedded. |

## Lock-wait histograms

Recorded in nanoseconds by the broker regardless of the telemetry feature, to catch contention on the hot path.

| Metric | Type | Labels | Measures |
| --- | --- | --- | --- |
| `felix_perf_log_lock_wait_ns` | histogram | - | Time spent waiting for a stream's log lock. |
| `felix_perf_topics_read_lock_wait_ns` | histogram | - | Time spent waiting for the stream table's read lock. |
