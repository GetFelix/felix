//! Cache, counter and consumer group operations as binary frames.
//!
//! The binary form of the JSON `cache_*`, `counter_*` and `group_*` requests
//! and their answers. `docs/protocol.md`, "Binary operations", has the layout.
//! Nothing offers or serves these frames yet.
//!
//! ```text
//! u32 extension word    (EXT_BINARY_OP and nothing else)
//! u8  op
//! u8  op_flags          (which optional fields the body has)
//! u64 request_id
//! ...  body, to the end of the frame
//! ```
//!
//! A decoder refuses a flag its op does not define, flags that contradict each
//! other, and bytes left over, since each could mean a body it would misread.
//! So a request that decodes encodes back to the same bytes. An answer does
//! too, unless it carries an error code, retry class or skip reason newer than
//! this build, which decodes without its number.

mod answer;
mod body;
mod request;

pub use answer::{CacheChange, OpAnswer, decode_op_answer, encode_op_answer};
pub use request::{
    CacheName, ExpectedVersion, GroupName, OpRequest, PutCondition, decode_op_request,
    encode_op_request,
};

use std::fmt;

use crate::client::flags::{EXT_BINARY_OP, FLAG_EXTENDED};
use crate::client::frame::Frame;
use crate::error::{Error, Result};
use body::Reader;

/// The incarnation of a cache or group a request expects, as a broker gave it
/// with an answer. Opaque to a client: it is compared, never read.
///
/// Holds its bytes itself, so keeping one does not keep the frame it came in.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Identity {
    len: u8,
    bytes: [u8; Self::MAX_LEN],
}

impl Identity {
    /// The most bytes an identity has.
    pub const MAX_LEN: usize = 64;

    /// Refuses an empty identity and one over [`Identity::MAX_LEN`].
    pub fn new(identity: &[u8]) -> Result<Self> {
        if identity.is_empty() || identity.len() > Self::MAX_LEN {
            return Err(Error::InvalidOperation("identity is not 1 to 64 bytes"));
        }
        let mut bytes = [0; Self::MAX_LEN];
        bytes[..identity.len()].copy_from_slice(identity);
        Ok(Self {
            len: identity.len() as u8,
            bytes,
        })
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Identity(")?;
        for byte in self.as_bytes() {
            write!(f, "{byte:02x}")?;
        }
        write!(f, ")")
    }
}

/// The request id of an operation frame, whatever its body holds.
///
/// So a request that does not decode can still be answered under its id.
/// `None` for a frame of another kind and for one too short to have an id.
pub fn peek_op_request_id(frame: &Frame) -> Option<u64> {
    open(frame).ok().map(|(head, _)| head.request_id)
}

/// The fields every operation starts with.
struct Head {
    op: u8,
    flags: u8,
    request_id: u64,
}

impl Head {
    fn has(&self, flag: u8) -> bool {
        self.flags & flag != 0
    }

    /// Refuse a flag outside `defined`: it may change the body.
    fn allow(&self, defined: u8) -> Result<()> {
        if self.flags & !defined != 0 {
            return Err(Error::UnknownOperationFlags {
                op: self.op,
                flags: self.flags & !defined,
            });
        }
        Ok(())
    }
}

/// Read the header of an operation frame. The reader is left at its body.
fn open(frame: &Frame) -> Result<(Head, Reader<'_>)> {
    if frame.header.flags != FLAG_EXTENDED {
        return Err(Error::UnknownFlags(frame.header.flags));
    }
    let mut body = Reader::new(&frame.payload);
    let extension = body.u32()?;
    if extension != EXT_BINARY_OP {
        return Err(Error::UnknownExtension(extension));
    }
    let head = Head {
        op: body.u8()?,
        flags: body.u8()?,
        request_id: body.u64()?,
    };
    Ok((head, body))
}

#[cfg(test)]
mod tests;
