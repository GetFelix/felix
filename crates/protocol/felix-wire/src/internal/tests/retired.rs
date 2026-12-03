//! Retired kinds and capability bits stay retired.

use super::*;

/// **No live kind uses a retired number, and every retired number is
/// refused as unknown.** `Kind::from_u16` is the only way a number becomes a
/// kind, so walking every `u16` covers kinds added later.
#[test]
fn no_live_kind_uses_a_retired_number() {
    for number in 0..=u16::MAX {
        if let Ok(kind) = Kind::from_u16(number) {
            assert_eq!(kind as u16, number);
            assert!(
                retired_kind(number).is_none(),
                "kind {number} ({kind:?}) is live and retired"
            );
        }
    }
    for retired in RETIRED_KINDS {
        assert!(
            matches!(
                Kind::from_u16(retired.number),
                Err(Error::UnsupportedInternalKind(n)) if n == retired.number
            ),
            "retired kind {} decodes",
            retired.name
        );
    }
}

/// **No live capability bit uses a retired one.** The bits are read from the
/// source, so a bit added later is checked without being listed here.
#[test]
fn no_live_capability_bit_uses_a_retired_one() {
    let source = include_str!("../capabilities.rs");
    let live: Vec<u32> = source
        .split("Self(1 << ")
        .skip(1)
        .map(|rest| {
            rest[..rest.find(')').expect("a closing paren")]
                .parse()
                .expect("a bit number")
        })
        .collect();
    assert!(live.contains(&23), "RAFT is a live bit: {live:?}");
    for retired in RETIRED_CAPABILITY_BITS {
        assert!(
            !live.contains(&u32::from(retired.bit)),
            "bit {} ({}) is live and retired",
            retired.bit,
            retired.name
        );
    }
}

/// The lists name each number once, so a typo cannot hide a reuse.
#[test]
fn each_retired_number_is_listed_once() {
    let mut kinds: Vec<u16> = RETIRED_KINDS.iter().map(|kind| kind.number).collect();
    kinds.sort_unstable();
    kinds.dedup();
    assert_eq!(kinds.len(), RETIRED_KINDS.len());
    let mut bits: Vec<u8> = RETIRED_CAPABILITY_BITS.iter().map(|bit| bit.bit).collect();
    bits.sort_unstable();
    bits.dedup();
    assert_eq!(bits.len(), RETIRED_CAPABILITY_BITS.len());
    assert!(bits.iter().all(|bit| *bit < 64));
}

/// **A retired kind is refused as the broker refused it before it was
/// retired**: the same answer kind, code and detail, with the request's
/// correlation id.
#[test]
fn a_retired_kind_is_refused_as_before() {
    let refused = |number| {
        let InternalMessage::ForwardPublishError(error) =
            retired_kind(number).expect("retired").refuse(42)
        else {
            panic!("a refusal is a ForwardPublishError");
        };
        assert_eq!(error.correlation_id, 42);
        (error.code, error.detail)
    };
    assert_eq!(
        refused(7),
        (
            ErrorCode::Unavailable,
            "replica handler not configured".to_string()
        )
    );
    assert_eq!(refused(29), refused(63));
    assert_eq!(
        refused(43),
        (
            ErrorCode::UnsupportedKind,
            "this broker does not offer the capability this kind needs".to_string()
        )
    );
    assert_eq!(
        refused(30),
        (ErrorCode::Malformed, "FenceOk is not a request".to_string())
    );
    for retired in RETIRED_KINDS {
        let (code, _) = refused(retired.number);
        let expected = match retired.refusal {
            RetiredRefusal::Unavailable => ErrorCode::Unavailable,
            RetiredRefusal::NeedsCapability => ErrorCode::UnsupportedKind,
            RetiredRefusal::NotARequest => ErrorCode::Malformed,
        };
        assert_eq!(code, expected, "{}", retired.name);
    }
}
