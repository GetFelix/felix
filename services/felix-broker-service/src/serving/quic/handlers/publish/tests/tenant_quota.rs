//! A tenant's publish quota at admission: what each enqueue policy does with a
//! publish over it, and that nothing over it reaches the worker queue.

use super::*;
use crate::config::{LimitsConfig, TenantQuota};
use crate::serving::limits::TenantRates;
use crate::serving::quic::client_error::{ClientError, TENANT_QUOTA_REASON};
use crate::serving::quic::handlers::publish::ingress::enqueue_tenant_publish;

/// One message per second for every tenant, burst of one.
fn one_per_second(ctx: &mut PublishContext) {
    ctx.tenant_rates = Arc::new(TenantRates::new(&LimitsConfig {
        tenant_publish_default: TenantQuota {
            bytes_per_sec: 0,
            msgs_per_sec: 1,
        },
        tenant_publish_burst_ms: 1_000,
        ..LimitsConfig::default()
    }));
}

#[tokio::test]
async fn an_acked_publish_over_quota_is_refused_with_a_retry_hint_and_not_queued() {
    let (mut ctx, mut rx, _tx) = make_publish_context(8);
    one_per_second(&mut ctx);

    // The first takes the bucket to zero, the second into debt.
    for _ in 0..2 {
        assert!(
            enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Fail, None)
                .await
                .expect("within quota")
        );
    }
    let err = enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Fail, None)
        .await
        .expect_err("over quota");
    let refusal = ClientError::not_enqueued(&err);
    assert_eq!(refusal.code(), &felix_wire::ErrorCode::Overloaded);
    assert_eq!(refusal.retry(), felix_wire::RetryClass::RetryAfter);
    let detail = refusal.detail().expect("detail");
    assert_eq!(detail.reason.as_deref(), Some(TENANT_QUOTA_REASON));
    let wait = detail.retry_after_ms.expect("a wait");
    assert!((1..=1_000).contains(&wait), "retry after {wait} ms");

    // The same for a commit-acked publish.
    let err = enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Wait, None)
        .await
        .expect_err("over quota");
    assert_eq!(
        ClientError::not_enqueued(&err)
            .detail()
            .and_then(|d| d.reason.clone())
            .as_deref(),
        Some(TENANT_QUOTA_REASON)
    );

    let mut queued = 0;
    while rx.try_recv().is_ok() {
        queued += 1;
    }
    assert_eq!(queued, 2, "only what the quota admitted reached a worker");

    // Another tenant has its own bucket.
    assert!(
        enqueue_tenant_publish(&ctx, "t2", make_job(), EnqueuePolicy::Fail, None)
            .await
            .expect("t2 is not throttled by t1")
    );
}

#[tokio::test]
async fn a_fire_and_forget_publish_over_quota_is_shed() {
    let (mut ctx, _rx, _tx) = make_publish_context(8);
    one_per_second(&mut ctx);
    for _ in 0..2 {
        enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Drop, None)
            .await
            .expect("within quota");
    }
    let accepted = enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Drop, None)
        .await
        .expect("dropping is not an error");
    assert!(!accepted, "shed like any other overload");
}

#[tokio::test]
async fn a_backpressured_publish_over_quota_waits_for_it() {
    let (mut ctx, mut rx, _tx) = make_publish_context(8);
    one_per_second(&mut ctx);
    for _ in 0..2 {
        enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Backpressure, None)
            .await
            .expect("within quota");
    }
    let started = Instant::now();
    let accepted = tokio::time::timeout(
        Duration::from_secs(5),
        enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Backpressure, None),
    )
    .await
    .expect("admitted once the quota refills")
    .expect("enqueued");
    assert!(accepted);
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "waited for the bucket, after {:?}",
        started.elapsed()
    );
    let mut queued = 0;
    while rx.try_recv().is_ok() {
        queued += 1;
    }
    assert_eq!(queued, 3, "nothing was dropped");
}

#[tokio::test]
async fn a_backpressured_wait_ends_when_the_connection_does() {
    let (mut ctx, _rx, _tx) = make_publish_context(8);
    one_per_second(&mut ctx);
    for _ in 0..2 {
        enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Backpressure, None)
            .await
            .expect("within quota");
    }
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let waiting = tokio::spawn({
        let ctx = ctx.clone();
        async move {
            enqueue_tenant_publish(
                &ctx,
                "t1",
                make_job(),
                EnqueuePolicy::Backpressure,
                Some(cancel_rx),
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    cancel_tx.send(true).expect("cancel");
    let result = tokio::time::timeout(Duration::from_millis(500), waiting)
        .await
        .expect("cancelled promptly")
        .expect("join");
    assert!(result.is_err(), "a cancelled wait enqueues nothing");
}

#[tokio::test]
async fn with_no_quota_every_publish_is_admitted() {
    let (ctx, _rx, _tx) = make_publish_context(64);
    for _ in 0..50 {
        assert!(
            enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Fail, None)
                .await
                .expect("unlimited")
        );
    }
}

/// A standalone durable broker with stream `match` under tenants `t1` and
/// `t2`, each shard a Raft group of one, led before this returns. Its
/// committed tail, the same for both, is where a conditional write lands next.
async fn durable_broker(
    dir: &std::path::Path,
    stop: &tokio_util::sync::CancellationToken,
) -> (Arc<Broker>, crate::node::StandaloneEngine, u64) {
    let config = felix_storage::log::LogConfig {
        fsync_mode: felix_storage::log::FsyncMode::None,
        preallocate_segments: false,
        ..Default::default()
    };
    let broker = Arc::new(
        Broker::new(Box::new(
            felix_storage::LogCache::open(dir.join("caches"), config.clone()).expect("cache"),
        ))
        .with_durable_storage(
            felix_broker::DurableStorage::open(dir.join("streams"), config).expect("storage"),
        ),
    );
    let groups = crate::node::start_standalone_engine(
        &broker,
        None,
        None,
        stop,
        &tokio_util::task::TaskTracker::new(),
    )
    .expect("standalone engine");
    let mut tails = Vec::new();
    for tenant in ["t1", "t2"] {
        broker.register_tenant(tenant).await.expect("tenant");
        broker
            .register_namespace(tenant, "ns")
            .await
            .expect("namespace");
        broker
            .register_stream(
                tenant,
                "ns",
                "match",
                felix_broker::StreamMetadata {
                    durable: true,
                    replication_factor: Some(1),
                    ..Default::default()
                },
            )
            .await
            .expect("stream");
        tails.push(committed_tail(&groups.engine, tenant).await);
    }
    assert_eq!(tails[0], tails[1], "two fresh groups start alike");
    (broker, groups, tails[0])
}

/// `tenant`'s `match` shard once its group leads and has committed what its
/// term opened with.
async fn committed_tail(engine: &crate::shards::routing::StreamEngine, tenant: &str) -> u64 {
    let key = crate::shards::ShardKey {
        tenant_id: tenant.to_string(),
        namespace: "ns".to_string(),
        stream: "match".to_string(),
        shard: 0,
        kind: crate::shards::ShardKind::Stream,
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if engine.raft_term(&key).is_some()
            && let felix_broker::ReadBound::Committed(tail) = engine.committed_bound(&key)
        {
            return tail;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{tenant}'s group never led: term {:?}, bound {:?}",
            engine.raft_term(&key),
            engine.committed_bound(&key),
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn publish_if(
    broker: &Broker,
    ctx: &PublishContext,
    tenant: &str,
    expected: u64,
) -> Result<u64, crate::serving::commit_ops::NotWritten> {
    crate::serving::commit_ops::publish_at(
        broker,
        ctx,
        tenant,
        "ns",
        "match",
        None,
        None,
        vec![Bytes::from_static(b"tick")],
        expected,
        None,
    )
    .await
}

/// `publish_if` is not queued, but it draws on the same bucket as a publish
/// and is refused over it the same way, before anything is written. Another
/// tenant is not throttled by it.
#[tokio::test]
async fn a_conditional_publish_over_quota_is_refused_like_a_publish() {
    let dir = tempfile::tempdir().expect("dir");
    let stop = tokio_util::sync::CancellationToken::new();
    let (broker, groups, tail) = durable_broker(dir.path(), &stop).await;
    let (mut ctx, _rx, _tx) = make_publish_context(8);
    ctx.engine = Arc::clone(&groups.engine);
    one_per_second(&mut ctx);

    // The first takes the bucket to zero, the second into debt.
    for expected in tail..tail + 2 {
        assert_eq!(
            publish_if(&broker, &ctx, "t1", expected)
                .await
                .expect("within quota"),
            expected
        );
    }
    let refusal = match publish_if(&broker, &ctx, "t1", tail + 2).await {
        Err(crate::serving::commit_ops::NotWritten::Refused(refusal)) => refusal,
        other => panic!("expected a quota refusal, got {other:?}"),
    };
    assert_eq!(refusal.code(), &felix_wire::ErrorCode::Overloaded);
    assert_eq!(refusal.retry(), felix_wire::RetryClass::RetryAfter);
    let detail = refusal.detail().expect("detail");
    assert_eq!(detail.reason.as_deref(), Some(TENANT_QUOTA_REASON));
    assert!(detail.retry_after_ms.is_some());

    // The same bucket refuses a queued publish too.
    let err = enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Fail, None)
        .await
        .expect_err("over quota");
    assert_eq!(
        ClientError::not_enqueued(&err)
            .detail()
            .and_then(|d| d.reason.clone())
            .as_deref(),
        Some(TENANT_QUOTA_REASON)
    );

    // Refused before the claim: nothing past the two it took was proposed.
    let handle = broker
        .resolve_stream_handle("t1", "ns", "match", 0)
        .await
        .expect("handle");
    assert_eq!(
        handle
            .log()
            .expect("log")
            .tail_offset()
            .await
            .expect("tail"),
        tail + 2
    );

    assert_eq!(
        publish_if(&broker, &ctx, "t2", tail)
            .await
            .expect("t2 is not throttled by t1"),
        tail
    );
    stop.cancel();
    groups.shutdown().await;
}

async fn commit(
    broker: &Broker,
    ctx: &PublishContext,
    tenant: &str,
    value: &'static [u8],
) -> Result<u64, crate::serving::commit_ops::NotWritten> {
    let change = felix_wire::StateChange::Put {
        key: "k".to_string(),
        value: Bytes::from_static(value),
    };
    crate::serving::commit_ops::commit(
        broker,
        ctx,
        tenant,
        "ns",
        "match",
        b"entity",
        Some(0),
        Bytes::from_static(b"tick"),
        vec![change],
        None,
        None,
    )
    .await
}

async fn tail_of(broker: &Broker, tenant: &str) -> u64 {
    let handle = broker
        .resolve_stream_handle(tenant, "ns", "match", 0)
        .await
        .expect("handle");
    let log = handle.log().expect("log");
    log.tail_offset().await.expect("tail")
}

fn overloaded(result: Result<u64, crate::serving::commit_ops::NotWritten>) -> ClientError {
    match result {
        Err(crate::serving::commit_ops::NotWritten::Refused(refusal)) => {
            assert_eq!(refusal.code(), &felix_wire::ErrorCode::Overloaded);
            assert_eq!(refusal.retry(), felix_wire::RetryClass::RetryAfter);
            refusal
        }
        other => panic!("expected an overloaded refusal, got {other:?}"),
    }
}

/// **An atomic commit draws on the same bucket as a publish**, one message
/// each, and over it is refused the same way with nothing written.
#[tokio::test]
async fn a_commit_over_quota_is_refused_like_a_publish() {
    let dir = tempfile::tempdir().expect("dir");
    let stop = tokio_util::sync::CancellationToken::new();
    let (broker, groups, tail) = durable_broker(dir.path(), &stop).await;
    let (mut ctx, _rx, _tx) = make_publish_context(8);
    ctx.engine = Arc::clone(&groups.engine);
    one_per_second(&mut ctx);

    // The first takes the bucket to zero, the second into debt.
    for expected in tail..tail + 2 {
        let offset = commit(&broker, &ctx, "t1", b"v").await;
        assert_eq!(offset.expect("within quota"), expected);
    }
    let refusal = overloaded(commit(&broker, &ctx, "t1", b"v").await);
    let detail = refusal.detail().expect("detail");
    assert_eq!(detail.reason.as_deref(), Some(TENANT_QUOTA_REASON));
    assert!(detail.retry_after_ms.is_some());
    assert_eq!(tail_of(&broker, "t1").await, tail + 2, "it was written");

    // The same bucket refuses a queued publish too, and only this tenant's.
    enqueue_tenant_publish(&ctx, "t1", make_job(), EnqueuePolicy::Fail, None)
        .await
        .expect_err("over quota");
    let offset = commit(&broker, &ctx, "t2", b"v").await;
    assert_eq!(offset.expect("t2 is not throttled by t1"), tail);
    stop.cancel();
    groups.shutdown().await;
}

/// **A commit's state updates count toward the byte quota**, not only its
/// event: a tenant cannot write past its rate in state.
#[tokio::test]
async fn a_commits_state_updates_count_toward_the_byte_quota() {
    let dir = tempfile::tempdir().expect("dir");
    let stop = tokio_util::sync::CancellationToken::new();
    let (broker, groups, tail) = durable_broker(dir.path(), &stop).await;
    let (mut ctx, _rx, _tx) = make_publish_context(8);
    ctx.engine = Arc::clone(&groups.engine);
    ctx.tenant_rates = Arc::new(TenantRates::new(&LimitsConfig {
        tenant_publish_default: TenantQuota {
            bytes_per_sec: 100,
            msgs_per_sec: 0,
        },
        tenant_publish_burst_ms: 1_000,
        ..LimitsConfig::default()
    }));

    let offset = commit(&broker, &ctx, "t1", &[7; 400]).await;
    assert_eq!(offset.expect("within quota"), tail);
    let refusal = overloaded(commit(&broker, &ctx, "t1", b"v").await);
    let detail = refusal.detail().expect("detail");
    assert_eq!(detail.reason.as_deref(), Some(TENANT_QUOTA_REASON));
    assert_eq!(tail_of(&broker, "t1").await, tail + 1);
    stop.cancel();
    groups.shutdown().await;
}

/// **A commit with no room in an ingress budget is refused with nothing
/// written**, whichever budget is full, and its own bytes are given back once
/// it is answered.
#[tokio::test]
async fn a_commit_over_an_ingress_budget_is_refused_and_writes_nothing() {
    let dir = tempfile::tempdir().expect("dir");
    let stop = tokio_util::sync::CancellationToken::new();
    let (broker, groups, tail) = durable_broker(dir.path(), &stop).await;
    let (mut ctx, _rx, _tx) = make_publish_context(8);
    ctx.engine = Arc::clone(&groups.engine);
    ctx.admission = Arc::new(PublishAdmission::new(64));
    ctx.conn_admission = Arc::new(PublishAdmission::new(64));

    for budget in [&ctx.admission, &ctx.conn_admission] {
        // Room for the event, but not for the state update with it.
        let held = budget.acquire(56).await.expect("room");
        overloaded(commit(&broker, &ctx, "t1", &[7; 32]).await);
        assert_eq!(tail_of(&broker, "t1").await, tail, "it was written");
        drop(held);
        assert_eq!(ctx.admission.available(), 64, "the refusal kept its bytes");
        assert_eq!(ctx.conn_admission.available(), 64);
    }
    let offset = commit(&broker, &ctx, "t1", &[7; 32]).await;
    assert_eq!(offset.expect("room again"), tail);
    assert_eq!(ctx.admission.available(), 64, "the commit kept its bytes");
    assert_eq!(ctx.conn_admission.available(), 64);
    stop.cancel();
    groups.shutdown().await;
}

/// **A low disk refuses a durable publish before it is queued.** A client
/// acknowledged when its publish is queued hears the refusal; one that asked
/// for no answer has its publish dropped, and its stream stays open. One acked
/// at commit is refused where it is written, so it is queued as before.
#[tokio::test]
async fn a_low_disk_refuses_a_publish_nobody_would_answer_later() {
    let dir = tempfile::tempdir().expect("dir");
    let stop = tokio_util::sync::CancellationToken::new();
    let (broker, groups, _) = durable_broker(dir.path(), &stop).await;
    let (mut ctx, mut rx, _tx) = make_publish_context(8);
    ctx.engine = Arc::clone(&groups.engine);
    let handle = broker
        .resolve_stream_handle("t1", "ns", "match", 0)
        .await
        .expect("handle");
    let job = |acked_on_enqueue| PublishJob {
        target: PublishTarget::Resolved {
            handle: handle.clone(),
            shard: None,
            generation: 0,
        },
        acked_on_enqueue,
        ..make_job()
    };
    broker
        .storage_guard()
        .set_disk_room(felix_broker::DiskRoom::Low);

    let err = enqueue_tenant_publish(&ctx, "t1", job(true), EnqueuePolicy::Fail, None)
        .await
        .expect_err("refused");
    let refusal = ClientError::not_enqueued(&err);
    assert_eq!(refusal.code(), &felix_wire::ErrorCode::Overloaded);
    assert_eq!(refusal.retry(), felix_wire::RetryClass::RetryAfter);
    let detail = refusal.detail().expect("detail");
    assert_eq!(detail.reason.as_deref(), Some("disk_low"));
    assert!(
        !enqueue_tenant_publish(&ctx, "t1", job(false), EnqueuePolicy::Drop, None)
            .await
            .expect("dropping is not an error")
    );
    assert!(rx.try_recv().is_err(), "a refused publish was queued");

    let (response, _answer) = tokio::sync::oneshot::channel();
    let answered = PublishJob {
        response: Some(PublishReply::Channel(response)),
        ..job(false)
    };
    assert!(
        enqueue_tenant_publish(&ctx, "t1", answered, EnqueuePolicy::Wait, None)
            .await
            .expect("queued")
    );
    stop.cancel();
    groups.shutdown().await;
}

/// **The publish byte rate limit charges encoded frame bytes, not payload
/// bytes**, so a flood of 1-byte records cannot multiply disk writes by 65x.
#[tokio::test]
async fn small_publishes_are_charged_encoded_frame_bytes() {
    let (mut ctx, _rx, _tx) = make_publish_context(8);
    // 100 bytes/sec with 1 s burst = 100 bytes capacity.
    // A single 1-byte publish encodes to 44 (frame) + 20 (record) + 1 = 65 bytes.
    ctx.tenant_rates = Arc::new(TenantRates::new(&LimitsConfig {
        tenant_publish_default: TenantQuota {
            bytes_per_sec: 100,
            msgs_per_sec: 0,
        },
        tenant_publish_burst_ms: 1_000,
        ..LimitsConfig::default()
    }));
    let one_byte = || PublishJob {
        payloads: vec![Bytes::from_static(b"x")],
        ..make_job()
    };

    // First 1-byte publish takes 65 bytes (35 bytes left).
    assert!(
        enqueue_tenant_publish(&ctx, "t1", one_byte(), EnqueuePolicy::Fail, None)
            .await
            .expect("first fits")
    );
    // Second 1-byte publish takes 65 bytes (goes -30 bytes into debt, still admitted).
    assert!(
        enqueue_tenant_publish(&ctx, "t1", one_byte(), EnqueuePolicy::Fail, None)
            .await
            .expect("second admitted into debt")
    );
    // Third 1-byte publish sees debt and is refused! Under payload-only
    // charging, 100 1-byte publishes would have passed.
    let err = enqueue_tenant_publish(&ctx, "t1", one_byte(), EnqueuePolicy::Fail, None)
        .await
        .expect_err("third must be rate-limited by encoded bytes");
    let refusal = ClientError::not_enqueued(&err);
    assert_eq!(refusal.code(), &felix_wire::ErrorCode::Overloaded);
    assert_eq!(
        refusal.detail().and_then(|d| d.reason.as_deref()),
        Some(TENANT_QUOTA_REASON)
    );
}
