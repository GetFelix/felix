//! A value that is made once, on first use, for everybody who asks meanwhile.
//!
//! Whoever asks first starts a task that makes it, so giving up on the wait
//! does not stop the work. The rest wait, and are let go **together**, once the
//! first has seen the outcome. Publishes made one after another wait here for
//! their writer. Let go one by one while newcomers take the value freely, the
//! first would still be queued when a later one found it ready, and be passed
//! by it.
//!
//! A first caller that nobody polls any more holds the rest up for no longer
//! than twice [`GRACE`]. They then go one at a time in the order they came,
//! each handing the turn on, and newcomers join the back.

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;

use crate::cluster::until;

/// How long the first caller has to take a value that is there.
const GRACE: Duration = Duration::from_secs(1);

pub(crate) struct Once<T> {
    value: OnceLock<T>,
    /// One permit, held while the value is being made. Closed once the value
    /// may be used, which wakes everybody waiting for the permit at once.
    turn: Arc<Semaphore>,
    line: Mutex<Line>,
}

#[derive(Default)]
struct Line {
    /// The maker's permit, from the start of the work until it is given up.
    held: Option<OwnedSemaphorePermit>,
    /// When a waiting caller last handed the turn on.
    moved: Option<Instant>,
}

/// Why [`Once::get_or_make`] has no value.
pub(crate) enum Unmade<T: Send + Sync + 'static> {
    Failed(anyhow::Error),
    /// The work ended well without setting a value: there will be none.
    Refused,
    /// The deadline passed. Holds the work, if this caller started it.
    Late(Option<Making<T>>),
}

/// The task that makes a value.
pub(crate) struct Making<T: Send + Sync + 'static>(JoinHandle<Result<Turn<T>>>);

/// Ends the turn when dropped: by whoever started the work once there is a
/// value, or by its task if it failed or nobody is left to take the value.
struct Turn<T> {
    once: Arc<Once<T>>,
}

impl<T> Drop for Turn<T> {
    fn drop(&mut self) {
        // Gone if the others stopped waiting for this turn to end.
        let held = self.once.line().held.take();
        // Without a value the permit goes to the next caller, who tries again.
        if held.is_some() && self.once.value.get().is_some() {
            self.once.turn.close();
        }
    }
}

impl<T> Default for Once<T> {
    fn default() -> Self {
        Self {
            value: OnceLock::new(),
            turn: Arc::new(Semaphore::new(1)),
            line: Mutex::default(),
        }
    }
}

impl<T> Once<T> {
    pub(crate) fn made(value: T) -> Self {
        let made = Self::default();
        made.set(value);
        made.turn.close();
        made
    }

    /// The value, unless somebody who asked for it earlier may still be
    /// waiting.
    pub(crate) fn get(&self) -> Option<&T> {
        self.value.get().filter(|_| self.turn.is_closed())
    }

    /// The value as soon as it is there, for a caller that sends nothing.
    pub(crate) fn peek(&self) -> Option<&T> {
        self.value.get()
    }

    /// For the work given to [`Self::get_or_make`] to say what it made.
    pub(crate) fn set(&self, value: T) {
        let _ = self.value.set(value);
    }

    /// The turn to make the value, or `None` once it is there.
    async fn next_turn(&self) -> Option<OwnedSemaphorePermit> {
        let mut turn = pin!(Arc::clone(&self.turn).acquire_owned());
        let mut was_there = false;
        loop {
            match tokio::time::timeout(GRACE, turn.as_mut()).await {
                Ok(Ok(permit)) if self.value.get().is_none() => return Some(permit),
                Ok(Ok(permit)) => {
                    self.hand_on(permit);
                    return None;
                }
                Ok(Err(_)) => return None,
                // There for all of the last `GRACE`, and still not taken.
                Err(_) if was_there => self.pass_the_stalled(),
                Err(_) => was_there = self.value.get().is_some(),
            }
        }
    }

    fn line(&self) -> MutexGuard<'_, Line> {
        self.line.lock().expect("once line poisoned")
    }

    /// Give the turn to whoever is next, and close once nobody is.
    fn hand_on(&self, permit: OwnedSemaphorePermit) {
        self.line().moved = Some(Instant::now());
        drop(permit);
        // A dropped permit goes straight to a waiter if there is one.
        if self.turn.available_permits() > 0 {
            self.turn.close();
        }
    }

    /// The value is there and somebody is not taking it.
    fn pass_the_stalled(&self) {
        let mut line = self.line();
        if let Some(permit) = line.held.take() {
            drop(line);
            self.hand_on(permit);
        } else if line.moved.is_none_or(|at| at.elapsed() >= GRACE) {
            // A second caller nobody polls. Its place in line can't be
            // skipped, so let everybody go.
            self.turn.close();
        }
    }
}

impl<T: Clone + Send + Sync + 'static> Once<T> {
    /// The value, made by `make` if there is none and nobody is making it.
    ///
    /// A failure is the outcome of the one caller that started the work. The
    /// next one waiting starts it again.
    pub(crate) async fn get_or_make<F>(
        self: &Arc<Self>,
        deadline: Option<Instant>,
        make: impl FnOnce(Arc<Self>) -> F,
    ) -> Result<T, Unmade<T>>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        if let Some(value) = self.get() {
            return Ok(value.clone());
        }
        let turn = pin!(self.next_turn());
        match until(deadline, turn).await {
            None => return Err(Unmade::Late(None)),
            // The value is there.
            Some(None) => {}
            Some(Some(permit)) => {
                self.line().held = Some(permit);
                let turn = Turn {
                    once: Arc::clone(self),
                };
                let work = make(Arc::clone(self));
                let mut making = tokio::spawn(async move { work.await.map(|()| turn) });
                let Some(joined) = until(deadline, &mut making).await else {
                    return Err(Unmade::Late(Some(Making(making))));
                };
                outcome(joined).map_err(Unmade::Failed)?;
            }
        }
        self.peek().cloned().ok_or(Unmade::Refused)
    }
}

impl<T: Send + Sync + 'static> Making<T> {
    /// Wait for the work and say how it went.
    pub(crate) async fn outcome(self) -> Result<()> {
        outcome(self.0.await)
    }
}

/// How the work went. Lets the others go.
fn outcome<T>(joined: Result<Result<Turn<T>>, JoinError>) -> Result<()> {
    match joined {
        Ok(made) => made.map(drop),
        Err(stopped) => match stopped.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(stopped) => Err(stopped.into()),
        },
    }
}

#[cfg(test)]
mod tests;
