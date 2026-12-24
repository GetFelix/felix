//! An item a read had already taken when a signal handler raised.
//!
//! The exception takes the place of the read's return value, so without this
//! the item would be consumed and the caller would never see it.

use std::sync::{Mutex, MutexGuard};

use pyo3::prelude::*;

pub(crate) struct Kept<T>(Mutex<Option<T>>);

impl<T> Kept<T> {
    pub(crate) fn new() -> Self {
        Self(Mutex::new(None))
    }

    /// The kept item, or else what `read` returns. If a signal handler raises
    /// before it can be passed on, the item is kept for the next call.
    pub(crate) fn or_read(
        &self,
        py: Python<'_>,
        read: impl FnOnce() -> PyResult<Option<T>>,
    ) -> PyResult<Option<T>> {
        let kept = self.slot().take();
        let item = match kept {
            Some(item) => Some(item),
            None => read()?,
        };
        if let Err(raised) = py.check_signals() {
            *self.slot() = item;
            return Err(raised);
        }
        Ok(item)
    }

    /// What `look` makes of the kept item, if there is one.
    pub(crate) fn peek<R>(&self, look: impl FnOnce(&T) -> R) -> Option<R> {
        self.slot().as_ref().map(look)
    }

    pub(crate) fn clear(&self) {
        self.slot().take();
    }

    fn slot(&self) -> MutexGuard<'_, Option<T>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}
