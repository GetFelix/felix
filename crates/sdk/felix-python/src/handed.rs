//! A producer call that is queued but not yet answered.
//!
//! `hand_off_*` returns once the call is queued for the producer's task, so a
//! caller can issue calls in order without waiting for each answer.
//! Concurrent `publish_batch` calls do not promise that order. Dropping a
//! `Handed` does not stop the call: it is sent either way.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use tokio::sync::Mutex;

use crate::errors::to_py_err;
use crate::runtime::block_on;

type Answer = Pin<Box<dyn Future<Output = anyhow::Result<Option<u64>>> + Send>>;

/// The queued call's answer, taken by the one read that gets it. A read that is
/// interrupted or cancelled leaves it for the next.
pub(crate) struct Slot {
    answer: Mutex<Option<Answer>>,
}

impl Slot {
    pub(crate) fn new(handed: felix_client::Handed) -> Arc<Self> {
        Arc::new(Self {
            answer: Mutex::new(Some(Box::pin(handed.offset()))),
        })
    }

    async fn offset(self: Arc<Self>) -> PyResult<Option<u64>> {
        let mut held = self.answer.lock().await;
        let answer = held.as_mut().ok_or_else(|| {
            PyRuntimeError::new_err(
                "this call's answer was already read; offset() and done() work once between them",
            )
        })?;
        let outcome = answer.await;
        *held = None;
        outcome.map_err(to_py_err)
    }

    // `Handed::done` is `Handed::offset` without the offset.
    async fn done(self: Arc<Self>) -> PyResult<()> {
        self.offset().await.map(drop)
    }
}

/// A call handed to the producer and not yet answered. `offset()` returns the
/// first record's log offset (`None` when the leader reported none) and
/// `done()` only waits for success; either raises what the call raised. One
/// of them works, once.
#[pyclass(module = "felix", name = "Handed")]
pub struct Handed {
    slot: Arc<Slot>,
}

impl Handed {
    pub(crate) fn new(slot: Arc<Slot>) -> Self {
        Self { slot }
    }
}

#[pymethods]
impl Handed {
    fn offset(&self, py: Python<'_>) -> PyResult<Option<u64>> {
        let slot = Arc::clone(&self.slot);
        block_on(py, slot.offset())
    }

    fn done(&self, py: Python<'_>) -> PyResult<()> {
        let slot = Arc::clone(&self.slot);
        block_on(py, slot.done())
    }

    fn __repr__(&self) -> String {
        "Handed(...)".to_string()
    }
}

/// The asyncio form of [`Handed`]: `await handed.offset()` or `await handed.done()`.
#[pyclass(module = "felix", name = "AsyncHanded")]
pub struct AsyncHanded {
    slot: Arc<Slot>,
}

impl AsyncHanded {
    pub(crate) fn new(slot: Arc<Slot>) -> Self {
        Self { slot }
    }
}

#[pymethods]
impl AsyncHanded {
    fn offset<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let slot = Arc::clone(&self.slot);
        pyo3_async_runtimes::tokio::future_into_py(py, slot.offset())
    }

    fn done<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let slot = Arc::clone(&self.slot);
        pyo3_async_runtimes::tokio::future_into_py(py, slot.done())
    }

    fn __repr__(&self) -> String {
        "AsyncHanded(...)".to_string()
    }
}
