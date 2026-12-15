use std::sync::{Arc, Mutex, OnceLock, Weak};

use super::Leadership;
use crate::engine::{TermHook, TermStart};
use crate::{ShardKey, ShardKind};

fn shard() -> Arc<ShardKey> {
    Arc::new(ShardKey {
        tenant_id: "t".into(),
        namespace: "ns".into(),
        stream: "orders".into(),
        shard: 2,
        kind: ShardKind::Stream,
    })
}

/// What the hook was told, in order, with the term the member served when
/// it was told.
#[derive(Default)]
struct Hook {
    calls: Mutex<Vec<(&'static str, u64, Option<u64>)>>,
    leadership: OnceLock<Weak<Leadership>>,
}

impl Hook {
    fn served(&self) -> Option<u64> {
        let leadership = self.leadership.get()?.upgrade()?;
        leadership.lead().served()
    }

    fn calls(&self) -> Vec<(&'static str, u64, Option<u64>)> {
        self.calls.lock().expect("lock").clone()
    }
}

impl TermHook for Hook {
    fn term_starting(&self, _key: &ShardKey, term: u64) -> TermStart {
        self.calls
            .lock()
            .expect("lock")
            .push(("starting", term, self.served()));
        Box::pin(async { true })
    }

    fn term_ended(&self, _key: &ShardKey, term: u64) {
        self.calls
            .lock()
            .expect("lock")
            .push(("ended", term, self.served()));
    }
}

fn hooked() -> (Arc<Leadership>, Arc<Hook>) {
    let hook = Arc::new(Hook::default());
    let leadership = Arc::new(Leadership::new(
        shard(),
        Some(Arc::clone(&hook) as Arc<dyn TermHook>),
    ));
    let _ = hook.leadership.set(Arc::downgrade(&leadership));
    (leadership, hook)
}

/// **A term is served only once the hook answers its start.** The blank
/// entry committing starts the term; the hook's answer opens it, and only a
/// `true` answer to that start does.
#[test]
fn a_term_is_served_only_once_the_hook_answers() {
    let (leadership, hook) = hooked();
    leadership.observe(Some(4), Some(3), false);
    assert_eq!(hook.calls(), []);
    let starting = leadership
        .observe(Some(4), Some(4), false)
        .expect("the term starts");
    assert_eq!(hook.calls(), [("starting", 4, None)]);
    assert_eq!(leadership.lead().served(), None);
    // Looked at again before the answer: started once, still not served.
    assert!(leadership.observe(Some(4), Some(4), false).is_none());
    assert_eq!(leadership.lead().served(), None);

    leadership.answered(starting.start, false);
    assert_eq!(leadership.lead().served(), None, "a refused start opened");
    leadership.answered(starting.start, true);
    assert_eq!(leadership.lead().served(), Some(4));
}

/// **An answer that comes after its term ended opens nothing.** The hook
/// may finish getting a term ready after a deposal; the next term opens only
/// on its own answer.
#[test]
fn a_late_answer_does_not_open_a_later_term() {
    let (leadership, hook) = hooked();
    let four = leadership
        .observe(Some(4), Some(4), false)
        .expect("the term starts");
    let five = leadership
        .observe(Some(5), Some(5), false)
        .expect("the next term starts");
    assert_eq!(
        hook.calls(),
        [
            ("starting", 4, None),
            ("ended", 4, None),
            ("starting", 5, None)
        ],
        "the last term ends before the next starts"
    );
    leadership.answered(four.start, true);
    assert_eq!(leadership.lead().served(), None);
    leadership.answered(five.start, true);
    assert_eq!(leadership.lead().served(), Some(5));
}

/// **A deposed term closes before the hook hears it ended.** The service
/// ends the term's subscribers when told, so a reader that still sees the
/// term served would register one nothing ends. Deposed, transferred away
/// and stopped all close first.
#[test]
fn a_deposed_term_closes_before_the_hook_hears_it_ended() {
    let (leadership, hook) = hooked();
    let started = leadership.observe(Some(4), Some(4), false).expect("starts");
    leadership.answered(started.start, true);
    assert_eq!(leadership.lead().served(), Some(4));
    leadership.observe(None, Some(4), false);
    assert_eq!(leadership.lead().served(), None);

    let started = leadership.observe(Some(6), Some(6), false).expect("starts");
    leadership.answered(started.start, true);
    assert_eq!(leadership.transfer_starting(Some(6)), Some(6));
    assert_eq!(leadership.lead().served(), None);
    // A transfer's term never opens again.
    assert!(leadership.observe(Some(6), Some(6), false).is_none());

    let started = leadership.observe(Some(7), Some(7), false).expect("starts");
    leadership.answered(started.start, true);
    leadership.observe(None, None, true);
    assert_eq!(leadership.lead().served(), None);
    assert_eq!(
        hook.calls(),
        [
            ("starting", 4, None),
            ("ended", 4, None),
            ("starting", 6, None),
            ("ended", 6, None),
            ("starting", 7, None),
            ("ended", 7, None),
        ]
    );
}

struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("lock").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// **A member logs the open of its term in the hybrid driver's words.** The
/// history checker's one-leader-per-generation rule reads this line from
/// the broker logs, with the term as the generation, and logs it once.
#[test]
fn an_opened_term_is_logged_like_a_fenced_open() {
    let leadership = Leadership::new(shard(), None);
    let text = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&text);
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || Logs(Arc::clone(&sink)))
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        // Leading but nothing of the term committed: not open yet.
        let _ = leadership.observe(Some(4), Some(3), false);
        let _ = leadership.observe(Some(4), Some(4), false);
        let _ = leadership.observe(Some(4), Some(4), false);
    });
    assert_eq!(leadership.lead().term, Some(4));
    assert!(leadership.lead().open);
    let logged = String::from_utf8(text.lock().expect("lock").clone()).expect("utf8");
    let opens: Vec<&str> = logged
        .lines()
        .filter(|line| line.contains("a majority took the fence; opening the shard for writes"))
        .collect();
    assert_eq!(opens.len(), 1, "{logged}");
    assert!(
        opens[0].ends_with("stream=orders shard=2 generation=4"),
        "{}",
        opens[0]
    );
}
