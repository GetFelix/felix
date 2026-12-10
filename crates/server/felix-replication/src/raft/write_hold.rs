//! A test hold on one shard's writes: its publish task stops before it hands
//! the next batch to openraft, so the shard cannot commit while every other
//! shard does. Built only with `testing`; nothing is held until a test asks.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use tokio::sync::watch;

use crate::ShardKey;

static HOLDS: LazyLock<Mutex<HashMap<ShardKey, Arc<watch::Sender<bool>>>>> =
    LazyLock::new(Mutex::default);

/// Holds `shard`'s writes until it is dropped. Batches already handed to
/// openraft are not recalled; later ones wait in the shard's queue.
pub struct WriteHold {
    shard: ShardKey,
    held: Arc<watch::Sender<bool>>,
}

/// Hold every write of `shard` on this process, whichever group serves it.
pub fn hold_writes(shard: &ShardKey) -> WriteHold {
    let held = Arc::new(watch::channel(true).0);
    HOLDS.lock().insert(shard.clone(), Arc::clone(&held));
    WriteHold {
        shard: shard.clone(),
        held,
    }
}

impl Drop for WriteHold {
    fn drop(&mut self) {
        let mut holds = HOLDS.lock();
        if holds
            .get(&self.shard)
            .is_some_and(|held| Arc::ptr_eq(held, &self.held))
        {
            holds.remove(&self.shard);
        }
        self.held.send_replace(false);
    }
}

/// Returns once `shard` is not held.
pub(super) async fn until_released(shard: &ShardKey) {
    let held = HOLDS.lock().get(shard).map(|held| held.subscribe());
    if let Some(mut held) = held {
        let _ = held.wait_for(|held| !*held).await;
    }
}
