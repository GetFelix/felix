use super::*;

const ASKED: usize = 8 * 1024 * 1024;
const CLAMPED: usize = 208 * 1024;

#[test]
fn a_clamp_is_reported_once() {
    let warned = AtomicBool::new(false);
    assert!(first_clamped(CLAMPED, ASKED, &warned));
    assert!(!first_clamped(CLAMPED, ASKED, &warned));
    assert!(!first_clamped(CLAMPED / 2, ASKED, &warned));
}

#[test]
fn an_endpoint_that_got_its_buffers_does_not_use_up_the_warning() {
    let warned = AtomicBool::new(false);
    assert!(!first_clamped(ASKED, ASKED, &warned));
    // One halving is the bind loop working.
    assert!(!first_clamped(ASKED / 2, ASKED, &warned));
    // A buffer size that could not be read says nothing.
    assert!(!first_clamped(0, ASKED, &warned));
    assert!(first_clamped(CLAMPED, ASKED, &warned));
}

#[test]
fn a_clamp_before_a_tracing_subscriber_exists_does_not_spend_the_warning() {
    struct Quiet;
    impl tracing::Subscriber for Quiet {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, _: &tracing::Event<'_>) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    let warned = AtomicBool::new(false);
    tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
        assert!(!warn_with_flag(CLAMPED, ASKED, &warned));
    });
    assert!(!warned.load(Ordering::Relaxed));

    tracing::subscriber::with_default(Quiet, || {
        assert!(warn_with_flag(CLAMPED, ASKED, &warned));
        assert!(!warn_with_flag(CLAMPED, ASKED, &warned));
    });
    assert!(warned.load(Ordering::Relaxed));
}
