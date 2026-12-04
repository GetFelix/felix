//! A frame over the broker's limit is refused with a typed error that names
//! the limit, and the connection goes on serving.

use super::*;
use felix_client::{BrokerError, CommitOp};
use felix_wire::{ErrorCode, RetryClass, limit_reason};

const LIMIT: usize = 64 * 1024;
/// One the broker's receive window takes whole, and one it does not: the
/// broker stops reading that one, so the client's write fails before it
/// reads the refusal.
const OVERSIZED: [usize; 2] = [4 * LIMIT, 32 * 1024 * 1024];

async fn serve_with_small_frames(
    dir: &std::path::Path,
) -> Result<(
    std::net::SocketAddr,
    ClientConfig,
    tokio::task::JoinHandle<Result<()>>,
)> {
    let (_broker, addr, cert, auth, _config, task) =
        serve_durable_orders_with(dir, |config| config.max_frame_bytes = LIMIT).await?;
    Ok((addr, build_client_config(cert, &auth)?, task))
}

fn assert_too_large(err: &anyhow::Error) {
    let typed = err
        .downcast_ref::<BrokerError>()
        .unwrap_or_else(|| panic!("not a BrokerError: {err:#}"));
    assert_eq!(typed.code, ErrorCode::LimitExceeded);
    assert_eq!(typed.retry, RetryClass::Fatal);
    assert_eq!(typed.reason(), Some(limit_reason::FRAME_TOO_LARGE));
    assert_eq!(typed.limit_bytes(), Some(LIMIT as u64));
}

/// **A request frame over the limit is a typed `limit_exceeded`.** A commit
/// goes out as one JSON frame on a stream of its own.
#[tokio::test]
#[serial]
async fn an_oversized_commit_is_refused_with_the_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (addr, config, task) = serve_with_small_frames(dir.path()).await?;
    let client = Connection::connect(addr, "localhost", config).await?;

    for size in OVERSIZED {
        let refused = client
            .commit(
                "t1",
                "default",
                b"entity",
                vec![CommitOp::publish("orders", vec![7u8; size])],
            )
            .await
            .expect_err("over the limit");
        assert_too_large(&refused);
        assert!(
            !felix_client::outcome_unknown(&refused),
            "nothing was written, and the error says so"
        );
    }

    // Only that stream ended.
    client
        .commit(
            "t1",
            "default",
            b"entity",
            vec![CommitOp::publish("orders", b"small".to_vec())],
        )
        .await?;
    task.abort();
    Ok(())
}

/// **So is a publish batch over the limit**, which goes out as a binary frame
/// on the publish stream. The refusal ends that stream, and the client's next
/// publish opens another.
#[tokio::test]
#[serial]
async fn an_oversized_publish_is_refused_with_the_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (addr, config, task) = serve_with_small_frames(dir.path()).await?;
    let client = felix_client::Client::connect(&[addr], "localhost", config).await?;

    for size in OVERSIZED {
        let refused = client
            .publish(
                "t1",
                "default",
                "orders",
                vec![7u8; size],
                AckMode::PerMessage,
            )
            .await
            .expect_err("over the limit");
        assert_too_large(&refused);

        client
            .publish(
                "t1",
                "default",
                "orders",
                b"small".to_vec(),
                AckMode::PerMessage,
            )
            .await?;
    }
    task.abort();
    Ok(())
}
