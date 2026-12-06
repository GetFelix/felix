//! Writes that reach a broker while their shard moves are held until the
//! cut-over and then sent where it went, within the window and the cap.
use std::time::{Duration, Instant};

use super::*;
use crate::shards::routing::hold::MoveHold;

/// One broker's routing state, driven the way the feed drives it.
struct Broker {
    ingress: Arc<IngressRouter>,
    assignments: HashMap<ShardKey, ShardAssignment>,
    nodes: HashMap<String, NodeRef>,
}

impl Broker {
    fn new(node_id: &str, hold: MoveHold) -> Self {
        let router = Arc::new(ShardRouter::new(
            node_id,
            "us-west-2",
            RegionRouter::new("us-west-2".to_string()),
        ));
        let ingress = Arc::new(IngressRouter::new(router).with_move_hold(hold));
        Self {
            ingress,
            assignments: HashMap::default(),
            nodes: catalog(),
        }
    }

    /// Take `assignment` without publishing a view: the moment between the
    /// control plane deciding and the feed publishing.
    fn observe(&mut self, assignment: ShardAssignment) {
        self.assignments.insert(assignment.key.clone(), assignment);
    }

    /// Publish the routes, as the feed does.
    fn publish(&self) {
        self.ingress.publish(
            routing_table_from(&self.assignments, &self.nodes),
            &self.nodes,
        );
    }

    fn apply(&mut self, assignment: ShardAssignment) {
        self.observe(assignment);
        self.publish();
    }
}

fn draining(shard: u32, leader: &str, generation: u64, successor: &str) -> ShardAssignment {
    ShardAssignment {
        state: "draining".to_string(),
        successor: Some(successor.to_string()),
        replicas: vec![successor.to_string()],
        ..assignment(shard, leader, generation)
    }
}

fn hold(window_ms: u64, max_held: usize) -> MoveHold {
    MoveHold::new(Duration::from_millis(window_ms), max_held)
}

fn forward_to_b(generation: u64) -> Dispatch {
    Dispatch::Forward {
        node_id: "broker-b".to_string(),
        advertise_addr: SocketAddr::from(([10, 0, 0, 4], 7002)),
        generation,
        incarnation: 0,
    }
}

/// Spawn a write's dispatch and give it time to finish if it is not held.
async fn dispatch_in_background(ingress: &Arc<IngressRouter>) -> tokio::task::JoinHandle<Dispatch> {
    let ingress = Arc::clone(ingress);
    let task = tokio::spawn(async move { ingress.dispatch_write(&key(0)).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    task
}

/// The old leader, fenced for a move, says why it will not take a write.
#[tokio::test]
async fn a_fenced_leader_says_the_shard_is_moving() {
    let mut a = Broker::new("broker-a", MoveHold::disabled());
    a.apply(assignment(0, "broker-a", 1));
    a.apply(draining(0, "broker-a", 2, "broker-b"));

    assert_eq!(
        a.ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::Moving)
    );
    assert_eq!(Reason::Moving.wire_name(), "moving");
}

/// The case the hold exists for: a publish to the old leader between the
/// fence and the cut-over waits, then goes to the new owner.
#[tokio::test]
async fn a_write_to_the_fenced_leader_follows_the_cut_over() {
    let mut a = Broker::new("broker-a", hold(5_000, 16));
    a.apply(assignment(0, "broker-a", 1));
    a.apply(draining(0, "broker-a", 2, "broker-b"));

    let write = dispatch_in_background(&a.ingress).await;
    assert!(!write.is_finished(), "a write to a moving shard is held");
    assert_eq!(a.ingress.move_hold().held(), 1);

    a.apply(assignment(0, "broker-b", 3));
    let dispatch = write.await.expect("dispatch");
    assert_eq!(dispatch, forward_to_b(3));
    assert_eq!(a.ingress.move_hold().held(), 0);
}

/// Any other broker that routes to the fenced leader waits as well, instead
/// of forwarding to a broker that will not take the write.
#[tokio::test]
async fn a_write_routed_to_a_fenced_leader_elsewhere_waits_for_the_cut_over() {
    let mut a = Broker::new("broker-a", hold(5_000, 16));
    a.apply(assignment(0, "broker-b", 1));
    a.apply(draining(0, "broker-b", 2, "broker-a"));

    let write = dispatch_in_background(&a.ingress).await;
    assert!(
        !write.is_finished(),
        "a write toward a moving shard is held"
    );

    // The shard moves here, and the write is served here.
    a.apply(assignment(0, "broker-a", 3));
    // No engine has taken it yet, so the answer is the retryable one.
    let dispatch = write.await.expect("dispatch");
    assert_eq!(dispatch, Dispatch::Unavailable(Reason::NotReady));
}

/// A drain moves the shard off a broker the catalog no longer counts as live,
/// so the fenced leader reads as unavailable rather than as somewhere to
/// forward. That is still a move, and the write waits for it.
#[tokio::test]
async fn a_write_to_a_draining_node_waits_for_the_cut_over() {
    let mut a = Broker::new("broker-a", hold(5_000, 16));
    a.apply(assignment(0, "broker-b", 1));
    a.nodes
        .insert("broker-b".to_string(), node("broker-b", 7002, false));
    a.apply(draining(0, "broker-b", 2, "broker-a"));
    assert!(matches!(
        a.ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::OwnerUnavailable(_))
    ));

    let write = dispatch_in_background(&a.ingress).await;
    assert!(
        !write.is_finished(),
        "a write toward a drained node is held"
    );

    a.apply(assignment(0, "broker-a", 3));
    // No engine has taken it yet, so the answer is the retryable one.
    let dispatch = write.await.expect("dispatch");
    assert_eq!(dispatch, Dispatch::Unavailable(Reason::NotReady));
}

/// A move that does not cut over within the window is refused as moving, so
/// the client retries rather than waits without bound.
#[tokio::test]
async fn a_move_that_outlasts_the_window_is_refused_as_moving() {
    let mut a = Broker::new("broker-a", hold(100, 16));
    a.apply(assignment(0, "broker-a", 1));
    a.apply(draining(0, "broker-a", 2, "broker-b"));

    let started = Instant::now();
    let dispatch = a.ingress.dispatch_write(&key(0)).await;
    assert_eq!(dispatch, Dispatch::Unavailable(Reason::Moving));
    assert!(
        started.elapsed() >= Duration::from_millis(100),
        "refused only once the window ran out",
    );
    assert_eq!(a.ingress.move_hold().held(), 0);
}

/// Each held write keeps its payload, so only so many wait; the rest are
/// refused at once.
#[tokio::test]
async fn writes_beyond_the_cap_are_refused_at_once() {
    let mut a = Broker::new("broker-a", hold(5_000, 1));
    a.apply(assignment(0, "broker-a", 1));
    a.apply(draining(0, "broker-a", 2, "broker-b"));

    let first = dispatch_in_background(&a.ingress).await;
    assert!(!first.is_finished());

    let started = Instant::now();
    let second = a.ingress.dispatch_write(&key(0)).await;
    assert_eq!(second, Dispatch::Unavailable(Reason::Moving));
    assert!(started.elapsed() < Duration::from_secs(1), "not held");

    a.apply(assignment(0, "broker-b", 3));
    assert_eq!(first.await.expect("dispatch"), forward_to_b(3));
}

/// With holding off, a write to a moving shard is refused at once, as moving.
#[tokio::test]
async fn with_holding_off_a_moving_shard_is_refused_at_once() {
    let mut a = Broker::new("broker-a", MoveHold::disabled());
    a.apply(assignment(0, "broker-a", 1));
    a.apply(draining(0, "broker-a", 2, "broker-b"));

    let dispatch = a.ingress.dispatch_write(&key(0)).await;
    assert_eq!(dispatch, Dispatch::Unavailable(Reason::Moving));
}

/// The owner's side: a forward from a broker whose routes are newer than this
/// one's waits for this broker to catch up.
#[tokio::test]
async fn settling_waits_for_routes_to_reach_the_requested_generation() {
    let mut b = Broker::new("broker-b", hold(5_000, 16));
    b.apply(draining(0, "broker-a", 2, "broker-b"));

    let ingress = Arc::clone(&b.ingress);
    let settle = tokio::spawn(async move { ingress.settle(&key(0), 3, None).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!settle.is_finished(), "behind the requester, so it waits");

    b.apply(assignment(0, "broker-b", 3));
    tokio::time::timeout(Duration::from_secs(1), settle)
        .await
        .expect("settles once the routes catch up")
        .expect("settle");
    assert_eq!(
        b.ingress.dispatch(&key(0)),
        Dispatch::Unavailable(Reason::NotReady)
    );
}

/// Nothing is held when nothing is moving.
#[tokio::test]
async fn a_shard_that_is_not_moving_is_dispatched_at_once() {
    let mut a = Broker::new("broker-a", hold(5_000, 16));
    a.apply(assignment(0, "broker-a", 1));

    let started = Instant::now();
    let dispatch = a.ingress.dispatch_write(&key(0)).await;
    assert_eq!(dispatch, Dispatch::Unavailable(Reason::NotReady));
    a.ingress.settle(&key(0), 1, None).await;
    assert!(started.elapsed() < Duration::from_millis(100));
}

/// A forward that names an incarnation settles on it: routes behind it are
/// waited for, and routes for a newer one settle at once at any generation,
/// for the ownership check to refuse.
#[tokio::test]
async fn settling_follows_the_incarnation_a_forward_names() {
    let at = |generation, incarnation| ShardAssignment {
        incarnation,
        ..assignment(0, "broker-b", generation)
    };
    let mut b = Broker::new("broker-b", hold(5_000, 16));
    b.apply(at(3, 5));

    let started = Instant::now();
    b.ingress.settle(&key(0), 9, Some(4)).await;
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "the deleted incarnation's generation was waited for",
    );

    let ingress = Arc::clone(&b.ingress);
    let settle = tokio::spawn(async move { ingress.settle(&key(0), 1, Some(6)).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!settle.is_finished(), "behind the requester's incarnation");

    b.apply(at(1, 6));
    tokio::time::timeout(Duration::from_secs(1), settle)
        .await
        .expect("settles once the routes reach the incarnation")
        .expect("settle");
}
