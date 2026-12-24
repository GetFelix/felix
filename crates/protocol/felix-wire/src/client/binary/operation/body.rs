//! Reading and writing the fields of an operation's body.

use bytes::{BufMut, Bytes, BytesMut};

use super::Identity;
use crate::client::binary::checked_payload_count;
use crate::client::flags::{EXT_BINARY_OP, FLAG_EXTENDED};
use crate::client::frame::FrameHeader;
use crate::error::{Error, Result};

/// Reads fields off a frame's payload.
///
/// Every length is compared with what is left before it is used. Text is
/// borrowed and values are slices of the frame, so reading copies nothing.
pub(super) struct Reader<'a> {
    payload: &'a Bytes,
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(super) fn new(payload: &'a Bytes) -> Self {
        Self {
            payload,
            rest: payload,
        }
    }

    pub(super) fn u8(&mut self) -> Result<u8> {
        self.array().map(u8::from_be_bytes)
    }

    pub(super) fn u16(&mut self) -> Result<u16> {
        self.array().map(u16::from_be_bytes)
    }

    pub(super) fn u32(&mut self) -> Result<u32> {
        self.array().map(u32::from_be_bytes)
    }

    pub(super) fn u64(&mut self) -> Result<u64> {
        self.array().map(u64::from_be_bytes)
    }

    pub(super) fn i64(&mut self) -> Result<i64> {
        self.array().map(i64::from_be_bytes)
    }

    /// How many entries follow, of at least `min_len` bytes each. Checked
    /// against what is left, so a caller may size a buffer by it.
    pub(super) fn count(&mut self, min_len: usize) -> Result<usize> {
        let count = self.len32()?;
        checked_payload_count(count, self.rest.len(), min_len)
    }

    /// Text behind a `u8` length.
    pub(super) fn str8(&mut self) -> Result<&'a str> {
        let len = self.u8()?;
        text(self.take(usize::from(len))?)
    }

    /// Text behind a `u16` length.
    pub(super) fn str16(&mut self) -> Result<&'a str> {
        let len = self.u16()?;
        text(self.take(usize::from(len))?)
    }

    /// Text behind a `u32` length.
    pub(super) fn str32(&mut self) -> Result<&'a str> {
        let len = self.len32()?;
        text(self.take(len)?)
    }

    /// Bytes behind a `u32` length.
    pub(super) fn bytes32(&mut self) -> Result<Bytes> {
        let len = self.len32()?;
        let bytes = self.take(len)?;
        Ok(self.payload.slice_ref(bytes))
    }

    /// An identity behind its `u8` length.
    pub(super) fn identity(&mut self) -> Result<Identity> {
        let len = self.u8()?;
        Identity::new(self.take(usize::from(len))?)
    }

    /// Everything left, as text.
    pub(super) fn rest_str(self) -> Result<&'a str> {
        text(self.rest)
    }

    /// Everything left, as bytes.
    pub(super) fn rest_bytes(self) -> Bytes {
        self.payload.slice_ref(self.rest)
    }

    /// The end of a body of fixed shape. Anything left is refused.
    pub(super) fn finish(self) -> Result<()> {
        if self.rest.is_empty() {
            Ok(())
        } else {
            Err(Error::InvalidOperation("bytes left after the body"))
        }
    }

    fn len32(&mut self) -> Result<usize> {
        usize::try_from(self.u32()?).map_err(|_| Error::Incomplete)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self.rest.split_at_checked(len).ok_or(Error::Incomplete)?;
        self.rest = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (taken, rest) = self.rest.split_first_chunk().ok_or(Error::Incomplete)?;
        self.rest = rest;
        Ok(*taken)
    }
}

/// Writes one operation frame.
pub(super) struct Writer(BytesMut);

impl Writer {
    /// Starts the frame. `body_hint` is about how long the body will be.
    pub(super) fn new(op: u8, flags: u8, request_id: u64, body_hint: usize) -> Self {
        let mut buf = BytesMut::with_capacity(OP_HEADER_LEN + body_hint);
        // Filled in by `finish`, once the length is known.
        buf.put_bytes(0, FrameHeader::LEN);
        buf.put_u32(EXT_BINARY_OP);
        buf.put_u8(op);
        buf.put_u8(flags);
        buf.put_u64(request_id);
        Self(buf)
    }

    pub(super) fn u8(&mut self, value: u8) {
        self.0.put_u8(value);
    }

    pub(super) fn u16(&mut self, value: u16) {
        self.0.put_u16(value);
    }

    pub(super) fn u32(&mut self, value: u32) {
        self.0.put_u32(value);
    }

    pub(super) fn u64(&mut self, value: u64) {
        self.0.put_u64(value);
    }

    pub(super) fn i64(&mut self, value: i64) {
        self.0.put_i64(value);
    }

    /// Bytes with no length before them, which only the end of a body can have.
    pub(super) fn raw(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }

    pub(super) fn str8(&mut self, text: &str) -> Result<()> {
        self.u8(u8::try_from(text.len()).map_err(|_| Error::FrameTooLarge)?);
        self.raw(text.as_bytes());
        Ok(())
    }

    pub(super) fn str16(&mut self, text: &str) -> Result<()> {
        self.u16(u16::try_from(text.len()).map_err(|_| Error::FrameTooLarge)?);
        self.raw(text.as_bytes());
        Ok(())
    }

    pub(super) fn bytes32(&mut self, bytes: &[u8]) -> Result<()> {
        self.u32(u32::try_from(bytes.len()).map_err(|_| Error::FrameTooLarge)?);
        self.raw(bytes);
        Ok(())
    }

    pub(super) fn identity(&mut self, identity: &Identity) {
        self.u8(identity.len);
        self.raw(identity.as_bytes());
    }

    /// The whole frame, header included.
    pub(super) fn finish(self) -> Result<Bytes> {
        let Self(mut buf) = self;
        let length =
            u32::try_from(buf.len() - FrameHeader::LEN).map_err(|_| Error::FrameTooLarge)?;
        let header = buf
            .first_chunk_mut::<{ FrameHeader::LEN }>()
            .expect("the header's place was reserved");
        FrameHeader::new(FLAG_EXTENDED, length).encode_into(header);
        Ok(buf.freeze())
    }
}

/// What every operation frame starts with: the frame header, the extension
/// word, `op`, `op_flags` and `request_id`.
const OP_HEADER_LEN: usize = FrameHeader::LEN + 4 + 1 + 1 + 8;

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| Error::InvalidUtf8)
}
