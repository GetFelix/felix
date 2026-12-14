use super::*;

/// **A source's control connection does not take the place its first
/// connection needs, and both listeners share one total.** With one place
/// per source, a control connection counted with the first ones would refuse
/// the first connection's redial after an idle close, and the control path
/// is used only while that connection is up (#3808).
#[test]
fn a_control_connection_leaves_a_sources_first_place_free() {
    let counts: Arc<parking_lot::Mutex<Admitted>> = Arc::default();
    let (a, b, c) = (
        std::net::IpAddr::from([10, 0, 0, 1]),
        std::net::IpAddr::from([10, 0, 0, 2]),
        std::net::IpAddr::from([10, 0, 0, 3]),
    );
    let admit = |source, control| Admitted::admit(&counts, (source, control), 3, 1);

    let _control = admit(a, true).expect("a control connection");
    let first = admit(a, false).expect("a first connection beside it");
    assert_eq!(admit(a, false).err(), Some("per_source"));
    assert_eq!(admit(a, true).err(), Some("per_source"));

    let _other = admit(b, false).expect("another source");
    assert_eq!(admit(c, true).err(), Some("total"), "one total for both");

    drop(first);
    let _again = admit(a, false).expect("the place came back");
}
