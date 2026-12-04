use super::Task;
use crate::DiskLog;

/// Every Raft log keeps this task for its life, so its size is per-member
/// memory.
#[test]
fn the_flush_task_stays_small() {
    fn size<R>(_: impl Fn(Task<DiskLog>) -> R) -> usize {
        std::mem::size_of::<R>()
    }
    let run = size(Task::run);
    eprintln!("flush queue task: {run} B");
    assert!(run <= 2048, "the flush task is {run} B");
}
