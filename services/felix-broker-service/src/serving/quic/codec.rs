//! QUIC frame/message encoding and decoding helpers with size limits.

use std::collections::VecDeque;

use anyhow::{Context, Result, anyhow};
use bytes::{Bytes, BytesMut};
use felix_wire::{Frame, FrameHeader, Message};
use quinn::{RecvStream, SendStream, StreamId};

#[cfg(feature = "telemetry")]
use super::telemetry;

/// True if the broker refuses a frame for its flags.
///
/// `FLAG_EXTENDED` is accepted only on a binary publish batch, the one client
/// frame that carries an extension, and only when every bit of its extension
/// word was negotiated (`negotiated_ext` is the bits `Auth` and `AuthOk` agreed
/// on). Otherwise it is refused as it was before the bit was defined, so a
/// client that skipped the offer learns it from the error and a JSON frame
/// cannot reach a decoder that would close the stream over it. A word too
/// short to read is left to the decoder. Every reader of client frames checks
/// this before the body.
pub(crate) fn refuses_frame(frame: &Frame, negotiated_ext: u32) -> bool {
    let flags = frame.header.flags;
    if felix_wire::has_unknown_flags(flags) {
        return true;
    }
    if flags & felix_wire::FLAG_EXTENDED == 0 {
        return false;
    }
    if negotiated_ext == 0 || flags & felix_wire::FLAG_BINARY_PUBLISH_BATCH == 0 {
        return true;
    }
    frame
        .payload
        .first_chunk::<4>()
        .is_some_and(|word| u32::from_be_bytes(*word) & !negotiated_ext != 0)
}

/// The extension bits a client's `Auth` offered that this broker serves.
///
/// A named shard always, and record headers whenever the broker can read
/// them, which on a lone broker is always: the switch that turns publishing
/// them off does not hide what a log already holds.
pub(crate) fn negotiated_ext(
    broker: &felix_broker::Broker,
    client_flags: u16,
    client_flags_ext: Option<u32>,
) -> u32 {
    let served = if broker.reads_headers() {
        felix_wire::EXT_PUBLISH_SHARD | felix_wire::EXT_RECORD_HEADERS
    } else {
        felix_wire::EXT_PUBLISH_SHARD
    };
    let offered = felix_wire::peer_flags_ext(client_flags, client_flags_ext);
    offered & served
}

// Helper for tests and small control flows with an explicit frame cap.
pub async fn read_message_limited(
    recv: &mut RecvStream,
    max_frame_bytes: usize,
    frame_scratch: &mut FrameScratch,
) -> Result<Option<Message>> {
    let frame = match read_frame_limited_into(recv, max_frame_bytes, frame_scratch).await? {
        Some(frame) => frame,
        None => return Ok(None),
    };
    // No `Auth` has been read here, so no extension is negotiated.
    if refuses_frame(&frame, 0) {
        return Err(anyhow!(
            "unsupported frame flags {:#06x}",
            frame.header.flags
        ));
    }
    Message::decode(frame).map(Some).context("decode message")
}

// Helper to encode + write a single message.
pub async fn write_message(send: &mut SendStream, message: Message) -> Result<()> {
    let frame = message.encode().context("encode message")?;
    write_frame(send, &frame).await
}

/// A frame header declared more than the reader's cap. The body was not
/// read, so the stream is no longer on a frame boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FrameTooLarge {
    pub(crate) length: usize,
    pub(crate) limit: usize,
}

impl std::fmt::Display for FrameTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "frame length {} exceeds max_payload_bytes {}",
            self.length, self.limit
        )
    }
}

impl std::error::Error for FrameTooLarge {}

/// Chunks taken off one receive stream and not yet returned as a frame.
///
/// A batched chunk read takes whatever the stream has buffered, which often
/// runs past the end of the current frame. The rest waits here for the next
/// read, so use one `FrameScratch` per stream for every frame read from it.
#[derive(Debug, Default)]
pub struct FrameScratch {
    chunks: VecDeque<Bytes>,
    len: usize,
    stream: Option<StreamId>,
}

impl FrameScratch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bytes read off the stream and not yet returned in a frame.
    pub fn buffered(&self) -> usize {
        self.len
    }

    // Bytes left over from one stream would be read as the next frame of
    // another, so refuse that rather than misparse.
    fn bind(&mut self, stream: StreamId) -> Result<()> {
        if self.stream != Some(stream) {
            if self.len > 0 {
                return Err(anyhow!(
                    "frame scratch holds {} bytes from another stream",
                    self.len
                ));
            }
            self.chunks.clear();
            self.stream = Some(stream);
        }
        Ok(())
    }

    // Read until at least `want` bytes are buffered. `false` means the stream
    // finished first. Only appends after `read_chunks` returns, so this is
    // cancel-safe.
    async fn fill(&mut self, recv: &mut RecvStream, want: usize) -> Result<bool> {
        while self.len < want {
            let mut bufs: [Bytes; READ_CHUNKS] = Default::default();
            match recv.read_chunks(&mut bufs).await.context("read frame")? {
                Some(read) => {
                    for chunk in bufs.into_iter().take(read) {
                        self.len += chunk.len();
                        self.chunks.push_back(chunk);
                    }
                }
                None => return Ok(false),
            }
        }
        Ok(true)
    }

    fn peek_header(&self) -> [u8; FrameHeader::LEN] {
        let mut out = [0u8; FrameHeader::LEN];
        let mut filled = 0;
        for chunk in &self.chunks {
            let n = chunk.len().min(out.len() - filled);
            out[filled..filled + n].copy_from_slice(&chunk[..n]);
            filled += n;
            if filled == out.len() {
                break;
            }
        }
        out
    }

    // Remove the first `n` bytes, copying them into `out` when given. The
    // caller has checked that `n` bytes are buffered.
    fn drain(&mut self, mut n: usize, mut out: Option<&mut BytesMut>) {
        self.len -= n;
        while n > 0 {
            let Some(front) = self.chunks.front_mut() else {
                break;
            };
            if front.len() <= n {
                n -= front.len();
                if let Some(out) = out.as_deref_mut() {
                    out.extend_from_slice(front);
                }
                self.chunks.pop_front();
            } else {
                let head = front.split_to(n);
                if let Some(out) = out.as_deref_mut() {
                    out.extend_from_slice(&head);
                }
                n = 0;
            }
        }
    }
}

/// Chunks taken per `read_chunks` call. Each call takes the connection lock
/// once, where `read_chunk` took it once per packet.
const READ_CHUNKS: usize = 32;

/// Low-level frame reader with a max payload cap.
///
/// A frame with unknown flag bits is returned rather than refused, with its
/// body consumed, so the control stream can answer it and stay on a frame
/// boundary. Every caller must check [`refuses_frame`] before
/// reading the body.
///
/// Cancel-safe: nothing is consumed from `scratch` until the whole frame has
/// arrived.
pub async fn read_frame_limited_into(
    recv: &mut RecvStream,
    max_payload_bytes: usize,
    scratch: &mut FrameScratch,
) -> Result<Option<Frame>> {
    scratch.bind(recv.id())?;
    if !scratch.fill(recv, FrameHeader::LEN).await? {
        return Ok(None);
    }
    let header_bytes = scratch.peek_header();
    let header = FrameHeader::decode_allowing_unknown_flags(Bytes::copy_from_slice(&header_bytes))
        .context("decode frame header")?;
    let length = usize::try_from(header.length).context("frame length")?;
    if length > max_payload_bytes {
        return Err(FrameTooLarge {
            length,
            limit: max_payload_bytes,
        }
        .into());
    }
    // Buffering the chunks as they come means memory follows the bytes that
    // actually arrived, not the length the header claims.
    if !scratch.fill(recv, FrameHeader::LEN + length).await? {
        return Err(anyhow!(
            "read frame payload: stream finished after {} of {length} bytes",
            scratch.buffered() - FrameHeader::LEN
        ));
    }
    scratch.drain(FrameHeader::LEN, None);
    // A fresh buffer per frame: decoded records are slices of it and may
    // outlive this read by a long way (the stream's ring keeps them).
    let mut payload = BytesMut::with_capacity(length);
    scratch.drain(length, Some(&mut payload));
    let frame = Frame {
        header,
        payload: payload.freeze(),
    };
    #[cfg(feature = "telemetry")]
    {
        let counters = telemetry::frame_counters();
        counters
            .frames_in_ok
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let bytes = (FrameHeader::LEN + frame.payload.len()) as u64;
        counters
            .bytes_in
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
    }
    Ok(Some(frame))
}

// Low-level frame writer for QUIC streams.
pub(super) async fn write_frame(send: &mut SendStream, frame: &Frame) -> Result<()> {
    let mut header_bytes = [0u8; FrameHeader::LEN];
    frame.header.encode_into(&mut header_bytes);
    // Chunks, so quinn takes the payload without copying it.
    let mut chunks = [Bytes::copy_from_slice(&header_bytes), frame.payload.clone()];
    send.write_all_chunks(&mut chunks)
        .await
        .context("write frame")?;
    #[cfg(feature = "telemetry")]
    {
        let counters = telemetry::frame_counters();
        counters
            .frames_out_ok
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let bytes = (FrameHeader::LEN + frame.payload.len()) as u64;
        counters
            .bytes_out
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
