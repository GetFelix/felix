//! Where the Raft control endpoints run with the QUIC I/O runtime pool on.
//!
//! Its own binary: the pool is per process and is built on the first
//! endpoint, so it has to be switched on before anything binds.

use std::sync::Arc;
use std::time::Duration;

use felix_replication::peer::{
    ControlEndpoint, PeerPool, PeerServer, PeerTransportConfig, UnavailableHandler,
};
use tokio_util::sync::CancellationToken;

/// **The control listener and the pool's control endpoint run on the
/// control runtime even with the I/O runtime pool on.** In the pool they
/// would share a thread with the other endpoints, and the pool is sized for
/// the listeners it serves, not these (#3808). An endpoint's driver is a
/// task on the runtime it runs on, so each one bound there adds one to that
/// runtime's live tasks.
#[test]
fn control_endpoints_stay_off_the_io_runtime_pool() -> anyhow::Result<()> {
    // SAFETY: set before any thread or endpoint exists in this binary.
    unsafe { std::env::set_var("FELIX_IO_RUNTIME_THREADS", "2") };
    let broker = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let control = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let tasks = |runtime: &tokio::runtime::Runtime| runtime.metrics().num_alive_tasks();
    let config = PeerTransportConfig {
        bind: "127.0.0.1:0".parse()?,
        ..Default::default()
    };
    let _on = broker.enter();

    let before = tasks(&control);
    let server = PeerServer::bind(
        "broker-b".to_string(),
        &config,
        Arc::new(UnavailableHandler),
    )?;
    assert_eq!(
        tasks(&broker),
        0,
        "the first listener's driver is on the broker runtime: the pool is off"
    );
    let server = server.with_control_listener(control.handle().clone())?;
    assert_eq!(tasks(&control), before + 1, "control listener");

    let pool = PeerPool::new_with_control(
        "broker-a".to_string(),
        config,
        CancellationToken::new(),
        None,
        Some(ControlEndpoint {
            runtime: control.handle().clone(),
            progress_within: Duration::from_millis(800),
        }),
    )?;
    assert_eq!(tasks(&control), before + 2, "pool's control endpoint");

    drop(server);
    drop(_on);
    broker.block_on(pool.shutdown());
    broker.shutdown_background();
    control.shutdown_background();
    Ok(())
}
