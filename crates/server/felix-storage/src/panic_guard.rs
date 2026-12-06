//! Turns a panic inside a Raft callback into an error.
//!
//! openraft runs the state machine and log callbacks on tasks whose join
//! handles it drops, so a panic there is never seen and the core waits
//! forever on an answer that cannot come. Returned as an error, it fails
//! the member and openraft stops it. The member is not restarted.

use std::future::Future;
use std::io;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;

/// Runs `work`, answering a panic as an [`io::Error`] that carries `what`
/// and the panic message. No allocation unless it panics.
pub async fn guard<T>(what: &str, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    match AssertUnwindSafe(work).catch_unwind().await {
        Ok(result) => result,
        Err(payload) => Err(panicked(what, payload.as_ref())),
    }
}

fn panicked(what: &str, payload: &(dyn std::any::Any + Send)) -> io::Error {
    let message = payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic with no message".to_owned());
    tracing::error!(what, %message, "a Raft callback panicked; failing the member");
    io::Error::other(format!("{what} panicked: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_panic_in_a_future_is_an_error() {
        let err = guard::<()>("apply", async { panic!("boom") })
            .await
            .expect_err("error");
        assert_eq!(err.to_string(), "apply panicked: boom");
    }

    #[tokio::test]
    async fn a_value_passes_through() {
        assert_eq!(guard("apply", async { Ok(3) }).await.expect("ok"), 3);
    }
}
