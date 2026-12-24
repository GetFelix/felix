//! Frame flags: header bits that say how to interpret the frame payload.
//!
//! A flag changes the payload's layout, so a receiver rejects a bit it does not
//! know rather than masking it off, and a sender only sets a bit the peer
//! advertised during `Auth`.

/// The payload is a binary publish batch rather than JSON.
pub const FLAG_BINARY_PUBLISH_BATCH: u16 = 0x0001;
/// The payload is a binary event batch for one subscription.
pub const FLAG_BINARY_EVENT_BATCH: u16 = 0x0002;
/// The payload is a binary event batch encoded once for every subscriber of
/// a stream, so it names no subscription.
pub const FLAG_BINARY_EVENT_BATCH_SHARED: u16 = 0x0004;
/// Modifier on `FLAG_BINARY_PUBLISH_BATCH`: the payload is prefixed with a
/// `request_id` and an ack mode, and the broker owes the client an ack frame.
/// Never meaningful on its own — see [`crate::binary::decode_acked_publish_batch`].
pub const FLAG_BINARY_PUBLISH_ACKED: u16 = 0x0008;
/// Broker → client acknowledgement of an acked publish, replacing the JSON
/// `PublishOk`/`PublishError` messages on the binary path.
pub const FLAG_BINARY_PUBLISH_ACK: u16 = 0x0010;
/// Modifier on either event-batch flag: the payload carries a `base_offset`
/// before its payload count, giving the log offset of the batch's first event.
///
/// A batch's offsets are contiguous, so one `u64` per *batch* is enough — a
/// client derives each event's offset by adding its index. That is what keeps
/// this off the per-event cost model, and it is why offsets can ride the shared
/// encode-once batch at all: the offsets belong to the stream, not to the
/// subscriber, so one encoding still serves every subscriber that negotiated
/// the bit.
pub const FLAG_EVENT_BATCH_OFFSETS: u16 = 0x0020;

/// Modifier on `FLAG_BINARY_PUBLISH_BATCH`: the payload is prefixed with a
/// length-delimited routing key, which decides the batch's shard.
///
/// Without this bit a keyed publish had to fall back to the JSON encoding — the
/// binary layouts had nowhere to put a key — and a perf session measured that
/// fallback at roughly 30% of throughput (#549). The key prefix goes *after* the
/// `FLAG_BINARY_PUBLISH_ACKED` prefix when both are set, so the correlation id
/// stays readable at offset 0 without parsing anything else.
///
/// An empty key is a key: it hashes like any other, and is not the same as an
/// unkeyed frame.
pub const FLAG_BINARY_PUBLISH_KEYED: u16 = 0x0040;

/// Modifier on `FLAG_BINARY_PUBLISH_ACK`: the batch was *forwarded*, and the
/// ack names the broker that owns the shard.
///
/// A publish for a shard this broker does not own is sent on to the owner and
/// acknowledged once the owner has written it. That is correct and invisible,
/// and the invisibility is the problem: the client keeps publishing to the same
/// entry broker forever, and every record is decrypted, re-encrypted and
/// decrypted again on the way. A perf session measured the cost at roughly half
/// the throughput per core — ~250 MB/s per busy vCPU direct against ~140
/// forwarded (#536).
///
/// So the ack says so. The bit's *presence* is the signal that forwarding
/// happened; the payload carries who to send to instead. It is a hint, not a
/// refusal — the publish already succeeded, so a client that ignores it is
/// exactly as correct as before, just as slow.
///
/// Only ever set for a client that advertised this bit in `Auth.client_flags`.
/// A client that did not would reject the whole frame, since an unknown flag
/// bit is refused rather than masked off — and it would be rejecting an
/// acknowledgement for a publish that succeeded.
pub const FLAG_BINARY_PUBLISH_ACK_OWNER: u16 = 0x0080;

/// Modifier on an acked binary publish: the batch belongs to an idempotent
/// producer, and a `u64` producer id and `u64` sequence follow the acked
/// prefix.
///
/// The binary counterpart of `publish_idempotent`, so an idempotent producer
/// no longer has to give up the binary encoding. Only valid with
/// `FLAG_BINARY_PUBLISH_ACKED`, since a producer that never hears back cannot
/// know what to send next. The broker answers the way it answers
/// `publish_idempotent`, including `publish_refused`.
///
/// Sent only to a broker that advertised it in `AuthOk.server_flags`.
pub const FLAG_BINARY_PUBLISH_IDEMPOTENT: u16 = 0x0100;

/// Modifier on `FLAG_BINARY_PUBLISH_ACK`: a failed ack carries a typed error
/// code and retry class after its message.
///
/// ```text
/// u16 code          (ErrorCode::to_u16)
/// u8  retry         (RetryClass::to_u8)
/// ```
///
/// The binary counterpart of `publish_error.code`. A flag rather than the
/// feature bit because it changes the payload layout: a client that does not
/// know it would reject the frame, and with it the answer to its publish. Set
/// only for a client that advertised it in `Auth.client_flags`, and only on a
/// failed ack.
pub const FLAG_BINARY_PUBLISH_ACK_CODE: u16 = 0x0200;

/// Modifier on `FLAG_BINARY_PUBLISH_ACK_CODE`: the code is followed by the
/// error's detail.
///
/// ```text
/// u16 reason_len      (0 when there is no reason)
/// u8[reason_len] reason
/// u64 retry_after_ms  (0 when the broker suggests no wait)
/// ```
///
/// The binary counterpart of `publish_error.detail`: without it a binary
/// publisher is told `shard_unavailable` but not whether the shard is moving,
/// fenced or not yet open, nor how long a move suggests waiting. A separate
/// bit because it changes the layout again. Set only for a client that
/// advertised it, and only alongside the code.
pub const FLAG_BINARY_PUBLISH_ACK_DETAIL: u16 = 0x0400;

/// Modifier on `FLAG_EVENT_BATCH_OFFSETS`: a `u64 skipped_before` and a
/// `u8 skip_reason` follow the `base_offset`, counting the offsets
/// immediately before the batch's first event that hold no event and saying
/// why ([`SkipReason`](crate::SkipReason)). The reason is part of the 0.8
/// layout of this field, not a bit of its own.
///
/// A durable stream's log holds records that are not events: a promoted
/// leader writes a generation-start record before it serves, and it takes an
/// offset like any other. Without this, a subscriber sees `N-1` then `N+1`
/// and reads a drop that never happened. With it, a jump of exactly
/// `skipped_before` is not a drop.
///
/// Set only on a batch that follows such a record, so every other batch is
/// byte-identical to the offsets-only frame. Only sent to a client that
/// advertised it in `Auth.client_flags`; a frame with this bit and no
/// `FLAG_EVENT_BATCH_OFFSETS` is rejected.
pub const FLAG_EVENT_BATCH_SKIPPED: u16 = 0x0800;

/// Modifier on `FLAG_BINARY_PUBLISH_ACK`: a successful ack ends with the
/// `u64` log offset of the batch's first record.
///
/// A batch's offsets are contiguous, so one number places all of it. Set only
/// on a success that has an offset: an ack sent before the batch was written,
/// or one for a stream with no log, has none and leaves the bit clear. The
/// same bit, offered in `Auth.client_flags`, is what lets a broker add
/// `offset` to a JSON `PublishOk`.
///
/// Only sent to a client that advertised it in `Auth.client_flags`.
pub const FLAG_BINARY_PUBLISH_ACK_OFFSET: u16 = 0x1000;

/// Modifier on either event-batch flag: the principal that published the
/// batch's events follows the offset fields, as a `u8` length and its bytes.
///
/// One per batch: a broker splits batches where the publisher changes. Set
/// only when the events have a recorded publisher, so a batch without one is
/// byte-identical to the frame without this bit. Only sent to a client that
/// advertised it in `Auth.client_flags`.
pub const FLAG_EVENT_BATCH_PUBLISHER: u16 = 0x2000;

/// Modifier on either event-batch flag: every event is preceded by the `u64`
/// time its record was appended, in microseconds since the Unix epoch.
///
/// Per event rather than per batch because a batch read from history can
/// span several publishes. Set only on a batch whose records have stored
/// times, which in-memory streams do not, so any other batch is
/// byte-identical to the frame without this bit. Only sent to a client that
/// advertised it in `Auth.client_flags`.
pub const FLAG_EVENT_BATCH_TIMESTAMPS: u16 = 0x4000;

/// The payload starts with a big-endian `u32` extension word, before every other
/// prefix (the acked prefix, the routing key, the subscription id).
///
/// The last free flag bit, so it opens a second word instead of taking another
/// layout bit: each bit of the extension word, from [`KNOWN_EXT_FLAGS`], changes
/// the payload the way a flag does. Valid on a binary publish batch, an acked
/// publish batch or an event batch (per-subscriber or shared), and with no other
/// flag when the word is exactly [`EXT_BINARY_OP`]. A word of zero, or one with
/// a bit the frame kind does not have, is rejected.
///
/// Not in [`KNOWN_FLAGS`], so a peer that has no extension to offer advertises
/// what it always did, and not in [`ORIGINAL_V1_FLAGS`]. Set on a frame only
/// for a peer that offered it in `Auth.client_flags` (or answered in
/// `AuthOk.server_flags`) together with the extension bit in
/// `client_flags_ext` / `server_flags_ext`: see [`offer_flags`].
pub const FLAG_EXTENDED: u16 = 0x8000;

/// Extension bit: every record in the batch is preceded by a length-prefixed
/// block holding the record's key and headers. The key does not route: a
/// batch's shard still comes from its batch key (`FLAG_BINARY_PUBLISH_KEYED`).
///
/// A publish batch entry becomes `u32 block_len, block, u32 payload_len,
/// payload`, and an event batch entry `[u64 timestamp], u32 block_len, block,
/// u32 payload_len, payload`. A `block_len` of zero means that record has none.
/// The block's layout is [`RecordHeaders`](crate::RecordHeaders).
pub const EXT_RECORD_HEADERS: u32 = 0x0000_0001;

/// Extension bit on a publish batch: the batch goes to the shard named by a
/// big-endian `u32` that follows the acked and producer prefixes and comes
/// before the routing key, instead of the shard its key hashes to.
///
/// A shard the stream does not have is refused with `invalid_request`. A key
/// may still travel with it, and routes nothing. Valid only on a publish
/// batch; an event batch carrying it is refused.
pub const EXT_PUBLISH_SHARD: u32 = 0x0000_0002;

/// Extension bit: the frame is a cache, counter or consumer group operation, in
/// the layout of [`binary::OpRequest`](crate::binary::OpRequest) and
/// [`binary::OpAnswer`](crate::binary::OpAnswer).
///
/// Set only alone in the word, on a frame whose only flag is `FLAG_EXTENDED`. No
/// broker serves it yet, so it is not in [`KNOWN_EXT_FLAGS`] and nothing may
/// offer or answer it.
pub const EXT_BINARY_OP: u32 = 0x0000_0004;

/// The extension bits a publish or event batch may carry. A batch with any
/// other bit is refused, even one defined for another kind of frame.
pub(crate) const BATCH_EXT_FLAGS: u32 = EXT_RECORD_HEADERS | EXT_PUBLISH_SHARD;

/// Every extension bit this version offers and serves.
pub const KNOWN_EXT_FLAGS: u32 = EXT_RECORD_HEADERS | EXT_PUBLISH_SHARD;

/// Every flag bit this version understands, apart from [`FLAG_EXTENDED`].
///
/// Frames carrying a bit that is neither in this mask nor `FLAG_EXTENDED` are
/// rejected rather than parsed with the unknown bits ignored. That distinction
/// matters: flag bits here change how the *payload* is laid out, so silently
/// ignoring one means confidently misparsing the body.
/// `FLAG_BINARY_PUBLISH_ACKED` is exactly that case — an older broker that
/// masked it off would read the new `request_id` prefix as a `tenant_len` and
/// produce garbage instead of an error. Rejecting unknown bits cannot help those
/// older brokers, but it means the next extension fails loudly on this version
/// instead of repeating the same trap.
///
/// `FLAG_EXTENDED` is left out on purpose, so a peer that advertises this mask
/// offers no extension. It passes the header check; the body decoders read its
/// extension word and refuse it on a frame kind that has none.
pub const KNOWN_FLAGS: u16 = FLAG_BINARY_PUBLISH_BATCH
    | FLAG_BINARY_EVENT_BATCH
    | FLAG_BINARY_EVENT_BATCH_SHARED
    | FLAG_BINARY_PUBLISH_ACKED
    | FLAG_BINARY_PUBLISH_ACK
    | FLAG_EVENT_BATCH_OFFSETS
    | FLAG_BINARY_PUBLISH_KEYED
    | FLAG_BINARY_PUBLISH_ACK_OWNER
    | FLAG_BINARY_PUBLISH_IDEMPOTENT
    | FLAG_BINARY_PUBLISH_ACK_CODE
    | FLAG_BINARY_PUBLISH_ACK_DETAIL
    | FLAG_EVENT_BATCH_SKIPPED
    | FLAG_BINARY_PUBLISH_ACK_OFFSET
    | FLAG_EVENT_BATCH_PUBLISHER
    | FLAG_EVENT_BATCH_TIMESTAMPS;

/// The flag bits that existed before capability negotiation.
///
/// This is what a peer must be assumed to support when it does not advertise a
/// mask: brokers predating negotiation answer `Auth` with a plain `Ok`, and the
/// only safe reading of that silence is "the original three bits and nothing
/// more". Deliberately frozen — new bits must never be added here, or clients
/// will start assuming support that old brokers do not have.
pub const ORIGINAL_V1_FLAGS: u16 =
    FLAG_BINARY_PUBLISH_BATCH | FLAG_BINARY_EVENT_BATCH | FLAG_BINARY_EVENT_BATCH_SHARED;

/// True if `flags` contains any bit this version does not define.
///
/// [`FLAG_EXTENDED`] is defined but not in [`KNOWN_FLAGS`], so it passes here;
/// the decoders check its extension word. With all sixteen bits defined nothing
/// is unknown today; the check stays so a wider flag word is refused the same way.
#[allow(clippy::bad_bit_mask)]
pub fn has_unknown_flags(flags: u16) -> bool {
    flags & !(KNOWN_FLAGS | FLAG_EXTENDED) != 0
}

/// What a client puts in `client_flags` and `client_flags_ext` to offer `flags`
/// and the extension bits `ext`.
///
/// The extension word and its marker are sent only when there is something in
/// it, so a client that knows no extension sends the frame it always did.
pub fn offer_flags(flags: u16, ext: u32) -> (u16, Option<u32>) {
    match ext {
        0 => (flags & !FLAG_EXTENDED, None),
        ext => (flags | FLAG_EXTENDED, Some(ext)),
    }
}

/// What a broker puts in `server_flags` and `server_flags_ext`, given what it
/// serves and the `client_flags` the client offered.
///
/// The extension word goes only to a client that offered [`FLAG_EXTENDED`]. Any
/// other client could not read it, and gets the frame it always got.
pub fn answer_flags(flags: u16, ext: u32, peer_flags: u16) -> (u16, Option<u32>) {
    if supports(peer_flags, FLAG_EXTENDED) {
        offer_flags(flags, ext)
    } else {
        (flags & !FLAG_EXTENDED, None)
    }
}

/// The extension word a peer sent, read alongside its flags.
///
/// Counted only when the flags carry [`FLAG_EXTENDED`]; absent means none, as
/// it does for the flags.
pub fn peer_flags_ext(flags: u16, ext: Option<u32>) -> u32 {
    if supports(flags, FLAG_EXTENDED) {
        ext.unwrap_or(0)
    } else {
        0
    }
}

/// True if `peer_flags` advertises support for every bit in `required`.
pub fn supports(peer_flags: u16, required: u16) -> bool {
    peer_flags & required == required
}

#[cfg(test)]
mod tests;
