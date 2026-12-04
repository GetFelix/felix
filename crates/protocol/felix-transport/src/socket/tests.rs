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
