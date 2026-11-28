//! A follower's appends from one leader, handed to openraft in the order the
//! leader sent them.
//!
//! openraft's `append_entries` takes one append and answers once its entries
//! are flushed, and the listener runs each message in a task of its own, so
//! two appends sent in order could reach openraft the other way round, and the
//! later one be refused. Here each append joins openraft's own pipelined
//! `stream_append` at once and its answer comes later: the caller hands the
//! appends over in turn (`peer/order.rs`), and openraft takes them in that
//! order while their flushes overlap.

use std::collections::VecDeque;
use std::sync::Arc;

use futures::StreamExt;
use futures::channel::mpsc;
use openraft::Raft;
use openraft::raft::{AppendEntriesRequest, AppendResult};
use openraft::type_config::alias::VoteOf;
use tokio::sync::oneshot;

use crate::raft::machine::Machine;
use crate::raft::types::ShardTypes;

type Append = AppendEntriesRequest<ShardTypes>;
/// openraft's answer, or why there is none.
pub(crate) type Fed = Result<AppendResult<ShardTypes>, Unfed>;

#[derive(Debug)]
pub(crate) enum Unfed {
    /// openraft stopped.
    Stopped(String),
    /// openraft's stream ended before it took the append.
    Ended,
}

/// The appends of the current leader, in one openraft stream.
#[derive(Default)]
pub(crate) struct Feed {
    lane: parking_lot::Mutex<Option<Lane>>,
}

struct Lane {
    vote: VoteOf<ShardTypes>,
    tx: mpsc::UnboundedSender<Append>,
    /// One per append handed over and not yet answered, in order. `None`
    /// once openraft's stream has ended.
    waiting: Arc<parking_lot::Mutex<Option<VecDeque<oneshot::Sender<Fed>>>>>,
}

impl Feed {
    /// Hands `rpc` to openraft now, behind every append handed over before
    /// it under the same vote. The answer comes when openraft gives it.
    ///
    /// openraft's stream ends at its first answer that is not an
    /// acknowledgement. Appends handed over after it get no answer from
    /// openraft and are answered with an error, which a leader takes as a
    /// lost message; the next append opens a new stream.
    pub(crate) fn append(
        &self,
        raft: &Raft<ShardTypes, Machine>,
        rpc: Append,
    ) -> impl Future<Output = Fed> + Send + 'static {
        let (tx, rx) = oneshot::channel();
        {
            let mut lane = self.lane.lock();
            let open = lane
                .as_ref()
                .is_some_and(|lane| lane.vote == rpc.vote && lane.waiting.lock().is_some());
            if !open {
                *lane = Some(Lane::open(raft, rpc.vote.clone()));
            }
            let lane = lane.as_ref().expect("opened above");
            // Under the lane's lock, so the waiters keep the appends' order.
            let mut waiting = lane.waiting.lock();
            if let Some(waiting) = waiting.as_mut()
                && lane.tx.unbounded_send(rpc).is_ok()
            {
                waiting.push_back(tx);
            }
        }
        async move { rx.await.unwrap_or(Err(Unfed::Ended)) }
    }
}

impl Lane {
    fn open(raft: &Raft<ShardTypes, Machine>, vote: VoteOf<ShardTypes>) -> Self {
        let (tx, rx) = mpsc::unbounded();
        let waiting: Arc<parking_lot::Mutex<Option<VecDeque<oneshot::Sender<Fed>>>>> =
            Arc::new(parking_lot::Mutex::new(Some(VecDeque::new())));
        let answers = raft.stream_append(rx);
        let answering = Arc::clone(&waiting);
        tokio::spawn(async move {
            futures::pin_mut!(answers);
            while let Some(answer) = answers.next().await {
                let waiter = answering.lock().as_mut().and_then(VecDeque::pop_front);
                if let Some(waiter) = waiter {
                    let _ = waiter.send(answer.map_err(|fatal| Unfed::Stopped(fatal.to_string())));
                }
            }
            // Dropping the rest answers them with the error above.
            answering.lock().take();
        });
        Self { vote, tx, waiting }
    }
}
