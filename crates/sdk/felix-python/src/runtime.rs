//! The Tokio runtime the bindings block on.
//!
//! One runtime for the process, not one per client: a Felix client owns
//! connection pools and background tasks, and giving each its own runtime
//! would multiply the I/O threads for no benefit. Created on first use so
//! importing the module costs nothing.
//!
//! Every call into it is wrapped in `Python::detach`, which releases
//! the GIL for the duration. Without that a blocking publish would stall every
//! other Python thread in the process, which is exactly the behaviour that
//! makes people distrust native extensions.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;
use std::time::Duration;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use tokio::runtime::{Handle, Runtime};

/// How long a call on the main thread waits before it looks for a signal.
const SIGNAL_TICK: Duration = Duration::from_millis(50);

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

pub(crate) fn runtime() -> PyResult<&'static Runtime> {
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let built = Runtime::new().map_err(|err| {
        PyRuntimeError::new_err(format!("could not start the Felix runtime: {err}"))
    })?;
    // A racing thread may have installed one already; theirs is as good as ours.
    let _ = RUNTIME.set(built);
    RUNTIME
        .get()
        .ok_or_else(|| PyRuntimeError::new_err("the Felix runtime vanished after being set"))
}

/// Run a future to completion with the GIL released.
///
/// On the main thread a signal handler that raises, as Ctrl+C's does, ends the
/// wait and drops the future. A future that must not be dropped half way goes
/// through [`finish_if_dropped`].
pub(crate) fn block_on<F, T>(py: Python<'_>, future: F) -> PyResult<T>
where
    F: Future<Output = PyResult<T>> + Send,
    T: Send,
{
    let runtime = runtime()?;
    // Only the main thread runs signal handlers. The others never take the GIL
    // back mid-wait, which also keeps daemon threads out of the interpreter
    // while it shuts down.
    if !on_main_thread(py)? {
        return py.detach(|| runtime.block_on(future));
    }
    // Declared first, so it outlives the future it has to drop.
    let _entered;
    let mut future = std::pin::pin!(future);
    loop {
        let waiting = future.as_mut();
        // A future that is ready on its first poll never arms the timer.
        let waited = py.detach(|| {
            runtime.block_on(async { tokio::time::timeout(SIGNAL_TICK, waiting).await })
        });
        if let Ok(output) = waited {
            return output;
        }
        if let Err(raised) = py.check_signals() {
            _entered = runtime.enter();
            return Err(raised);
        }
    }
}

/// Whether this is the thread Python runs signal handlers on. Asked once per thread.
fn on_main_thread(py: Python<'_>) -> PyResult<bool> {
    thread_local!(static MAIN: Cell<Option<bool>> = const { Cell::new(None) });
    if let Some(main) = MAIN.get() {
        return Ok(main);
    }
    let threading = py.import("threading")?;
    let main = threading
        .call_method0("current_thread")?
        .is(&threading.call_method0("main_thread")?);
    MAIN.set(Some(main));
    Ok(main)
}

/// `future`, except that dropping it unfinished (an interrupted call, a
/// cancelled asyncio task) leaves it running on the runtime, and `unclaimed`
/// gets the output nobody is waiting for.
pub(crate) async fn finish_if_dropped<F, C, R>(future: F, unclaimed: C) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send,
    C: FnOnce(F::Output) -> R + Send + 'static,
    R: Future<Output = ()> + Send + 'static,
{
    let mut guard = Unfinished {
        runtime: Handle::current(),
        work: Some((Box::pin(future), unclaimed)),
    };
    let (future, _) = guard.work.as_mut().expect("set above");
    let output = future.await;
    guard.work = None;
    output
}

struct Unfinished<F, C, R>
where
    F: Future + Send + 'static,
    F::Output: Send,
    C: FnOnce(F::Output) -> R + Send + 'static,
    R: Future<Output = ()> + Send + 'static,
{
    runtime: Handle,
    work: Option<(Pin<Box<F>>, C)>,
}

impl<F, C, R> Drop for Unfinished<F, C, R>
where
    F: Future + Send + 'static,
    F::Output: Send,
    C: FnOnce(F::Output) -> R + Send + 'static,
    R: Future<Output = ()> + Send + 'static,
{
    fn drop(&mut self) {
        if let Some((future, unclaimed)) = self.work.take() {
            self.runtime
                .spawn(async move { unclaimed(future.await).await });
        }
    }
}

#[cfg(test)]
mod tests;
