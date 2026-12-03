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

/// **The retired numbers are exactly these.** Pinned as literals, so taking
/// an entry off the list (to reuse its number) fails here, not only in the
/// tests that read the list.
#[test]
fn the_retired_numbers_are_pinned() {
    let kinds: Vec<u16> = RETIRED_KINDS.iter().map(|kind| kind.number).collect();
    assert_eq!(
        kinds,
        [
            7, 8, 10, 14, 15, 16, 17, 18, 19, 20, 21, 24, 25, 26, 29, 30, 31, 32, 33, 36, 37, 41,
            42, 43, 44, 47, 48, 49, 50, 53, 54, 55, 56, 59, 60, 61, 62, 63,
        ]
    );
    let bits: Vec<u8> = RETIRED_CAPABILITY_BITS.iter().map(|bit| bit.bit).collect();
    assert_eq!(bits, [0, 1, 2, 4, 5, 6, 8, 9, 14, 15, 16, 20, 21, 22, 24]);
}

/// **Every kind number up to the highest live one is live or retired**, never
/// free: a gap is a number some build may have used.
#[test]
fn every_kind_up_to_the_highest_is_live_or_retired() {
    let highest = (0..=u16::MAX)
        .filter(|number| Kind::from_u16(*number).is_ok())
        .max()
        .expect("a live kind");
    assert_eq!(highest, 66);
    for number in 1..=highest {
        let live = Kind::from_u16(number).is_ok();
        let retired = retired_kind(number).is_some();
        assert!(
            live != retired,
            "kind {number}: live {live}, retired {retired}"
        );
    }
}

/// **Every capability bit up to the highest live one is live or retired.**
#[test]
fn every_bit_up_to_the_highest_is_live_or_retired() {
    let source = include_str!("../capabilities.rs");
    let live: Vec<u8> = source
        .split("Self(1 << ")
        .skip(1)
        .map(|rest| {
            rest[..rest.find(')').expect("a closing paren")]
                .parse()
                .expect("a bit")
        })
        .collect();
    let highest = *live.iter().max().expect("a live bit");
    assert_eq!(highest, 30);
    for bit in 0..=highest {
        let retired = RETIRED_CAPABILITY_BITS
            .iter()
            .any(|retired| retired.bit == bit);
        assert!(live.contains(&bit) != retired, "bit {bit}");
    }
}
