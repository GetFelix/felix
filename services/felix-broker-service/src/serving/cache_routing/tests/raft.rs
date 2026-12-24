//! A cache shard a Raft group runs answers every cache operation as a memory
//! group does on a broker without a disk, and counters as a counter store
//! would.

use std::time::Duration;

use felix_storage::CacheCondition;

use super::*;
use crate::serving::forward::{CacheRequest, ForwardCredential};
use crate::shards::raft::tests as fixture;
use crate::shards::routing::EngineShards;

const TIMEOUT: Duration = Duration::from_secs(10);

/// A broker without a disk, its caches run as memory groups, with `CACHE`
/// registered. Stop the token to stop its feed.
pub(super) async fn diskless() -> (
    std::sync::Arc<felix_broker::Broker>,
    crate::node::StandaloneEngine,
    tokio_util::sync::CancellationToken,
) {
    let broker = std::sync::Arc::new(felix_broker::Broker::new(Box::new(
        crate::node::storage::MemoryGroupCaches,
    )));
    broker.register_tenant(TENANT).await.expect("tenant");
    broker
        .register_namespace(TENANT, NAMESPACE)
        .await
        .expect("namespace");
    let metadata = felix_broker::CacheMetadata {
        incarnation: fixture::INCARNATION,
        ..Default::default()
    };
    broker
        .register_cache(TENANT, NAMESPACE, CACHE, metadata)
        .await
        .expect("cache");
    let stop = tokio_util::sync::CancellationToken::new();
    let started = crate::node::start_memory_only_engine(
        &broker,
        &stop,
        &tokio_util::task::TaskTracker::new(),
    )
    .expect("engine");
    (broker, started, stop)
}

/// The script's cache lines, without the counter lines a broker without a
/// disk refuses.
fn cache_lines(said: &[String]) -> Vec<String> {
    said.iter()
        .filter(|line| !line.starts_with("add:") && !line.starts_with("sum:"))
        .cloned()
        .collect()
}

/// Versions differ between the engines; the order they were first seen in
/// does not.
#[derive(Default)]
struct Versions(Vec<u64>);

impl Versions {
    fn name(&mut self, version: Option<u64>) -> String {
        let Some(version) = version else {
            return "none".to_string();
        };
        let at = match self.0.iter().position(|seen| *seen == version) {
            Some(at) => at,
            None => {
                self.0.push(version);
                self.0.len() - 1
            }
        };
        format!("v{at}")
    }

    fn get(&self, name: usize) -> u64 {
        self.0[name]
    }
}

/// Run one script of operations and write down what each answered.
async fn script(
    broker: &felix_broker::Broker,
    engine: &StreamEngine,
    ingress: Option<&IngressRouter>,
) -> Vec<String> {
    let mut versions = Versions::default();
    let mut said = Vec::new();
    let cache = |request: CacheRequest| async move {
        apply_cache_request(
            (engine, TIMEOUT),
            ingress,
            None,
            &ForwardCredential::from(""),
            TENANT,
            NAMESPACE,
            CACHE,
            "k",
            request,
            None,
        )
        .await
        .expect("served")
    };
    let counter = |key: &'static str, request: CacheRequest| async move {
        apply_counter_op(
            broker,
            (engine, TIMEOUT),
            ingress,
            None,
            &ForwardCredential::from(""),
            TENANT,
            NAMESPACE,
            CACHE,
            key,
            request,
        )
        .await
        .map_err(|err| format!("{err:#}"))
    };
    let put_if = |value: &'static [u8], condition| CacheRequest::PutIf {
        value: Bytes::from_static(value),
        ttl_ms: 0,
        condition,
    };
    let mut note = |what: &str, answer: CacheAnswer, versions: &mut Versions| {
        let outcome = answer
            .outcome
            .map(|outcome| format!("{} {}", outcome.applied, versions.name(outcome.version)));
        said.push(format!("{what}: {:?} {outcome:?}", answer.value));
    };

    note("get", cache(CacheRequest::Get).await, &mut versions);
    note(
        "put",
        cache(put_request(Bytes::from_static(b"one"), None)).await,
        &mut versions,
    );
    note("get", cache(CacheRequest::Get).await, &mut versions);
    note(
        "versioned",
        cache(CacheRequest::GetVersioned).await,
        &mut versions,
    );
    let first = versions.get(0);
    let second = put_if(b"two", CacheCondition::Version(first));
    note("put if v0", cache(second).await, &mut versions);
    let stale = put_if(b"three", CacheCondition::Version(first));
    note("put if v0 again", cache(stale).await, &mut versions);
    let present = put_if(b"four", CacheCondition::Absent);
    note("put if absent", cache(present).await, &mut versions);
    let stale = CacheRequest::DeleteIf { version: first };
    note("delete if v0", cache(stale).await, &mut versions);
    let current = CacheRequest::DeleteIf {
        version: versions.get(1),
    };
    note("delete if v1", cache(current).await, &mut versions);
    let absent = put_if(b"five", CacheCondition::Absent);
    note("put if absent", cache(absent).await, &mut versions);
    note("delete", cache(CacheRequest::Delete).await, &mut versions);
    note("delete", cache(CacheRequest::Delete).await, &mut versions);
    note(
        "versioned",
        cache(CacheRequest::GetVersioned).await,
        &mut versions,
    );

    let add = |delta| CacheRequest::CounterAdd { delta };
    said.push(format!("add: {:?}", counter("hits", add(5)).await));
    said.push(format!("add: {:?}", counter("hits", add(-2)).await));
    said.push(format!(
        "sum: {:?}",
        counter("hits", CacheRequest::CounterGet).await
    ));
    said.push(format!(
        "sum: {:?}",
        counter("misses", CacheRequest::CounterGet).await
    ));
    said
}

/// **Every cache operation answers on a Raft cache shard as it does on a
/// memory group**: values, applied flags, which version a refusal names and
/// the value a plain delete removed. Counters add up, and a broker without a
/// disk refuses them for good.
#[tokio::test]
async fn a_raft_cache_shard_answers_as_a_memory_group_does() {
    let (memory, started, memory_stop) = diskless().await;
    let on_memory = script(&memory, &started.engine, None).await;
    assert!(
        started.engine.serves_in_memory(&cache_key(0)),
        "the cache did not run as a memory group"
    );

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    let shards = fixture::shards(&broker);
    let key = cache_key(0);
    let assigned = fixture::assigned(key.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&key).is_some()).await;
    let engine = fixture::engine(&shards);
    let ingress = fixture::ingress(&shards);
    let on_raft = script(&broker, &engine, Some(&ingress)).await;

    assert_eq!(cache_lines(&on_raft), cache_lines(&on_memory));
    let counter = |line: &&String| line.starts_with("add:") || line.starts_with("sum:");
    assert!(
        on_raft
            .iter()
            .filter(counter)
            .all(|line| !line.contains("Err")),
        "{on_raft:?}"
    );
    assert!(
        on_memory
            .iter()
            .filter(counter)
            .all(|line| line.contains("no durable storage for counters")),
        "{on_memory:?}"
    );
    memory_stop.cancel();
    started.shutdown().await;
    assert!(
        engine.on_raft(&key),
        "the cache shard did not run on its Raft group"
    );
    // The hybrid's store never opened the shard: its directory is the
    // member's, and the counters live in the member's log.
    assert!(
        broker
            .cache()
            .get(TENANT, NAMESPACE, CACHE, 0, "k")
            .await
            .is_err(),
        "the hybrid store opened a Raft member's directory"
    );
    let counters = broker.counters().expect("counters");
    assert_eq!(
        counters
            .get(TENANT, NAMESPACE, CACHE, 0, "hits")
            .await
            .ok()
            .flatten(),
        None,
        "a counter add reached the hybrid's counter store"
    );
}

/// **A cache operation routed at a term this broker no longer serves is
/// refused as not ready, with nothing written.**
#[tokio::test]
async fn a_raft_cache_write_at_another_term_is_refused() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    let shards = fixture::shards(&broker);
    let key = cache_key(0);
    let assigned = fixture::assigned(key.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&key).is_some()).await;
    let engine = fixture::engine(&shards);
    let term = shards.leading(&key).expect("led");

    let refused = apply_cache_local(
        (&engine, TIMEOUT),
        TENANT,
        NAMESPACE,
        CACHE,
        "k",
        put_request(Bytes::from_static(b"stale"), None),
        None,
        0,
        term + 1,
    )
    .await
    .expect_err("written at a term it was not routed at");
    let client = ClientError::from_anyhow(&refused);
    assert_eq!(client.retry(), felix_wire::RetryClass::Retry, "{client:?}");

    let ingress = fixture::ingress(&shards);
    let found = apply_cache_request(
        (&engine, TIMEOUT),
        Some(&ingress),
        None,
        &ForwardCredential::from(""),
        TENANT,
        NAMESPACE,
        CACHE,
        "k",
        CacheRequest::Get,
        None,
    )
    .await
    .expect("read");
    assert_eq!(found.value, None, "the refused put was written");
}

/// **A plain delete on a Raft cache shard ends while other clients keep
/// writing its key**, instead of reading and being outrun until it times out.
#[tokio::test]
async fn a_plain_delete_is_not_starved_by_writes_to_its_key() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    let shards = fixture::shards(&broker);
    let key = cache_key(0);
    let assigned = fixture::assigned(key.clone(), fixture::INCARNATION);
    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&key).is_some()).await;
    let engine = fixture::engine(&shards);
    let raft = engine.raft(&key).expect("on raft").clone();

    let put = || felix_replication::raft::CacheOp::Put {
        key: "k".to_owned(),
        value: Bytes::from_static(b"v"),
        ttl: None,
        condition: felix_replication::raft::CacheCondition::None,
    };
    raft.write_cache(put(), None, TIMEOUT).await.expect("put");

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let (raft, stop) = (raft.clone(), std::sync::Arc::clone(&stop));
            tokio::spawn(async move {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let op = felix_replication::raft::CacheOp::Put {
                        key: "k".to_owned(),
                        value: Bytes::from_static(b"v"),
                        ttl: None,
                        condition: felix_replication::raft::CacheCondition::None,
                    };
                    raft.write_cache(op, None, TIMEOUT).await.expect("put");
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    let removed =
        crate::serving::cache_routing::raft::delete_within(&raft, "k", 0, Duration::from_secs(2))
            .await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for writer in writers {
        writer.await.expect("writer");
    }
    assert!(removed.is_ok(), "a plain delete was starved: {removed:?}");
}

/// **A cache shard whose counters the hybrid holds is not opened on Raft**:
/// an empty group would answer those sums as never added.
#[tokio::test]
async fn a_cache_shard_with_hybrid_counters_is_refused() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    broker
        .counters()
        .expect("counters")
        .add(TENANT, NAMESPACE, CACHE, 0, "hits", 3)
        .await
        .expect("a hybrid counter add");
    let shards = fixture::shards(&broker);
    let key = cache_key(0);
    let assigned = fixture::assigned(key.clone(), fixture::INCARNATION);
    shards.take(&mut fixture::assignments([assigned])).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        shards.leading(&key).is_none() && !fixture::engine(&shards).on_raft(&key),
        "a cache shard with hybrid counters opened on Raft"
    );
}

/// **A standalone broker answers every cache operation as a broker without a
/// disk does**, routed at the term its group of one leads with no ingress
/// router, and a value put with a TTL stops being read once it lapses. The
/// cache store never opens the Raft cache.
#[tokio::test]
async fn a_standalone_raft_cache_answers_as_a_memory_group_does() {
    use crate::shards::raft::standalone::tests::standalone;

    let (memory, started, memory_stop) = diskless().await;
    let on_memory = script(&memory, &started.engine, None).await;
    memory_stop.cancel();
    started.shutdown().await;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    let (shards, engine, stop) = standalone(&broker);
    let key = cache_key(0);
    fixture::until("the term is served", || shards.leading(&key).is_some()).await;
    let on_raft = script(&broker, &engine, None).await;
    assert_eq!(cache_lines(&on_raft), cache_lines(&on_memory));
    assert!(engine.on_raft(&key), "the cache did not run on its group");

    apply_cache_request(
        (&engine, TIMEOUT),
        None,
        None,
        &ForwardCredential::from(""),
        TENANT,
        NAMESPACE,
        CACHE,
        "ttl",
        put_request(Bytes::from_static(b"v"), Some(Duration::from_millis(200))),
        None,
    )
    .await
    .expect("put");
    tokio::time::sleep(Duration::from_millis(400)).await;
    let read = apply_cache_request(
        (&engine, TIMEOUT),
        None,
        None,
        &ForwardCredential::from(""),
        TENANT,
        NAMESPACE,
        CACHE,
        "ttl",
        CacheRequest::Get,
        None,
    )
    .await
    .expect("read");
    assert_eq!(read.value, None, "an expired entry was read");
    assert!(
        broker.cache().open_shards().is_empty(),
        "the hybrid store opened a Raft cache"
    );
    stop.cancel();
    EngineShards::shutdown(&*shards).await;
}

/// **A cache put or counter add for a shard with no Raft member open here
/// yet is refused as not ready**, as at startup or before placement reaches
/// this broker, and the hybrid stores never open a directory for it: what
/// they wrote would be served by nothing, and the directory would keep the
/// group from ever claiming the shard.
#[tokio::test]
async fn a_cache_write_before_its_member_opens_is_refused() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    let shards = fixture::shards(&broker);
    let engine = fixture::engine(&shards);

    let put = apply_cache_local(
        (&engine, TIMEOUT),
        TENANT,
        NAMESPACE,
        CACHE,
        "k",
        put_request(Bytes::from_static(b"early"), None),
        None,
        0,
        0,
    )
    .await
    .expect_err("a put went to the hybrid's store");
    let client = ClientError::from_anyhow(&put);
    assert_eq!(client.retry(), felix_wire::RetryClass::Retry, "{client:?}");

    let add = apply_counter_op(
        &broker,
        (&engine, TIMEOUT),
        None,
        None,
        &ForwardCredential::from(""),
        TENANT,
        NAMESPACE,
        CACHE,
        "hits",
        CacheRequest::CounterAdd { delta: 1 },
    )
    .await
    .expect_err("a counter add went to the hybrid's store");
    let client = ClientError::from_anyhow(&add);
    assert_eq!(client.retry(), felix_wire::RetryClass::Retry, "{client:?}");

    let cache = broker.cache().as_log_cache().expect("a log cache");
    assert!(
        !cache.on_disk(TENANT, NAMESPACE, CACHE, 0),
        "the hybrid cache store made the shard's directory"
    );
    let counters = broker.counters().expect("counters");
    assert!(
        counters
            .dirs_on_disk(TENANT, NAMESPACE, CACHE)
            .await
            .expect("listed")
            .is_empty(),
        "the hybrid counter store made a directory"
    );
}

/// **A Raft cache member that does not lead refuses every cache and counter
/// operation, reads included, and serves them once it does.** Another broker
/// may lead the shard, with writes this one never saw, so a read answered here
/// would be stale. A Raft shard needs no broker lease; the group's leadership
/// is the check.
#[tokio::test]
async fn a_raft_cache_member_that_does_not_lead_refuses_reads_and_writes() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    let shards = fixture::shards(&broker);
    let key = cache_key(0);
    let assigned = fixture::assigned(key.clone(), fixture::INCARNATION);
    // Opened but never formed: no leader, so nothing is served.
    shards
        .take(&mut fixture::assignments([assigned.clone()]))
        .await;
    let engine = fixture::engine(&shards);
    let ingress = fixture::ingress(&shards);
    // A refusal must come quickly; the leader's commits later in the test get
    // the usual bound, since a slow runner's sync can outlast 300 ms.
    let short = Duration::from_millis(300);
    let credential = ForwardCredential::from("");
    let cache = |request: CacheRequest, wait: Duration| {
        apply_cache_request(
            (&engine, wait),
            Some(&ingress),
            None,
            &credential,
            TENANT,
            NAMESPACE,
            CACHE,
            "k",
            request,
            None,
        )
    };
    let counter = |request: CacheRequest, wait: Duration| {
        apply_counter_op(
            &broker,
            (&engine, wait),
            Some(&ingress),
            None,
            &credential,
            TENANT,
            NAMESPACE,
            CACHE,
            "hits",
            request,
        )
    };

    for (what, refused) in [
        (
            "put",
            cache(put_request(Bytes::from_static(b"refused"), None), short)
                .await
                .err(),
        ),
        ("delete", cache(CacheRequest::Delete, short).await.err()),
        ("get", cache(CacheRequest::Get, short).await.err()),
        (
            "counter add",
            counter(CacheRequest::CounterAdd { delta: 7 }, short)
                .await
                .err(),
        ),
        (
            "counter get",
            counter(CacheRequest::CounterGet, short).await.err(),
        ),
    ] {
        let refused = refused.unwrap_or_else(|| panic!("a {what} was served without a leader"));
        let client = ClientError::from_anyhow(&refused);
        assert_eq!(
            client.code(),
            &felix_wire::ErrorCode::ShardUnavailable,
            "{what}: {client:?}"
        );
        assert_eq!(
            client.detail().and_then(|detail| detail.reason.as_deref()),
            Some(felix_wire::shard_unavailable_reason::NOT_READY),
            "{what}: {client:?}"
        );
        assert_eq!(
            client.retry(),
            felix_wire::RetryClass::Retry,
            "{what}: {client:?}"
        );
    }

    fixture::take_formed(&shards, assigned).await;
    fixture::until("the term is served", || shards.leading(&key).is_some()).await;
    let before = cache(CacheRequest::Get, TIMEOUT)
        .await
        .expect("a get on the leader");
    assert_eq!(before.value, None, "a refused put landed");
    let put = cache(put_request(Bytes::from_static(b"v"), None), TIMEOUT).await;
    put.expect("a put on the leader");
    let got = cache(CacheRequest::Get, TIMEOUT)
        .await
        .expect("a get on the leader");
    assert_eq!(got.value, Some(Bytes::from_static(b"v")));
    let added = counter(CacheRequest::CounterAdd { delta: 5 }, TIMEOUT).await;
    assert_eq!(
        added.expect("a counter add on the leader"),
        Some(5),
        "a refused add landed"
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A low disk refuses a cache's puts and a counter's adds, and nothing
/// else.** A delete passes, being how a cache frees space, and a read writes
/// nothing. A memory group keeps nothing on the disk, so it is not asked.
#[tokio::test]
async fn a_low_disk_refuses_puts_and_adds_but_not_deletes() {
    use crate::shards::raft::standalone::tests::standalone;

    let (memory, started, memory_stop) = diskless().await;
    let low = felix_broker::DiskRoom::Low;
    memory.storage_guard().set_disk_room(low);
    apply_cache_request(
        (&started.engine, TIMEOUT),
        None,
        None,
        &ForwardCredential::from(""),
        TENANT,
        NAMESPACE,
        CACHE,
        "a",
        put_request(Bytes::from_static(b"v"), None),
        None,
    )
    .await
    .expect("a memory group's put");
    memory_stop.cancel();
    started.shutdown().await;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = fixture::cache_broker(root.path(), CACHE).await;
    let (shards, engine, stop) = standalone(&broker);
    let key = cache_key(0);
    fixture::until("the term is served", || shards.leading(&key).is_some()).await;
    let cache = |name: &'static str, request: CacheRequest| {
        let engine = &engine;
        async move {
            apply_cache_request(
                (engine, TIMEOUT),
                None,
                None,
                &ForwardCredential::from(""),
                TENANT,
                NAMESPACE,
                CACHE,
                name,
                request,
                None,
            )
            .await
        }
    };
    let counter = |request: CacheRequest| {
        let (broker, engine) = (&broker, &engine);
        async move {
            apply_counter_op(
                broker,
                (engine, TIMEOUT),
                None,
                None,
                &ForwardCredential::from(""),
                TENANT,
                NAMESPACE,
                CACHE,
                "hits",
                request,
            )
            .await
        }
    };
    let put = || put_request(Bytes::from_static(b"v"), None);
    for name in ["a", "b"] {
        cache(name, put()).await.expect("put");
    }
    counter(CacheRequest::CounterAdd { delta: 2 })
        .await
        .expect("add");
    broker.storage_guard().set_disk_room(low);

    let claim = CacheRequest::PutIf {
        value: Bytes::from_static(b"v"),
        ttl_ms: 0,
        condition: CacheCondition::Absent,
    };
    let refused = [
        cache("c", put()).await.map(drop),
        cache("c", claim).await.map(drop),
        counter(CacheRequest::CounterAdd { delta: 1 })
            .await
            .map(drop),
    ];
    for answered in refused {
        let err = crate::serving::quic::client_error::ClientError::from_anyhow(
            &answered.expect_err("refused"),
        );
        assert_eq!(err.code(), &felix_wire::ErrorCode::Overloaded);
        let detail = err.detail().expect("a detail");
        assert_eq!(detail.reason.as_deref(), Some("disk_low"));
    }
    let read = cache("c", CacheRequest::Get).await.expect("get");
    assert_eq!(read.value, None, "a refused put landed");
    let sum = counter(CacheRequest::CounterGet).await.expect("sum");
    assert_eq!(sum, Some(2), "a refused add landed");

    let removed = cache("a", CacheRequest::Delete).await.expect("delete");
    assert_eq!(removed.value, Some(Bytes::from_static(b"v")));
    let held = cache("b", CacheRequest::GetVersioned).await.expect("get");
    let version = held.outcome.and_then(|o| o.version).expect("a version");
    cache("b", CacheRequest::DeleteIf { version })
        .await
        .expect("a delete at a version");
    stop.cancel();
    EngineShards::shutdown(&*shards).await;
}
