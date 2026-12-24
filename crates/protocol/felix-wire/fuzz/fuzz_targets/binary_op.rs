//! The binary cache, counter and group operations against arbitrary bodies.
//!
//! The frame flags and the extension word are fixed, so the input is spent on
//! the op, its flags and the body. `frame` covers the header.

#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;

use felix_wire::binary::{
    OpAnswer, decode_op_answer, decode_op_request, encode_op_answer, encode_op_request,
    peek_op_request_id,
};
use felix_wire::{EXT_BINARY_OP, FLAG_EXTENDED, Frame};

fuzz_target!(|data: &[u8]| {
    let payload = [EXT_BINARY_OP.to_be_bytes().as_slice(), data].concat();
    let frame = Frame::new(FLAG_EXTENDED, Bytes::from(payload)).expect("a frame this size");

    // Property 1: any body decodes or errors, and none is both a request and
    // an answer.
    let request = decode_op_request(&frame);
    let answer = decode_op_answer(&frame);
    assert!(request.is_err() || answer.is_err());

    // Property 2: a request is written back as the bytes it was.
    if let Ok((id, request)) = request {
        assert_eq!(peek_op_request_id(&frame), Some(id));
        let written = encode_op_request(id, &request).expect("re-encode");
        assert_eq!(written, frame.encode());
    }

    if let Ok((id, answer)) = answer {
        assert_eq!(peek_op_request_id(&frame), Some(id));
        // Property 3: no more entries than the body had bytes for.
        match &answer {
            OpAnswer::GroupRecords { records, .. } => assert!(records.len() * 17 <= data.len()),
            OpAnswer::CacheChanges(changes) => assert!(changes.len() * 13 <= data.len()),
            _ => {}
        }
        // Property 4: an answer is written back as an equal one. The bytes may
        // differ where a code or a reason has no name here.
        let written = encode_op_answer(id, &answer).expect("re-encode");
        assert_eq!(written.len(), frame.encode().len());
        let again = Frame::decode(written.clone()).expect("a frame");
        let (_, reread) = decode_op_answer(&again).expect("decode what was encoded");
        assert_eq!(encode_op_answer(id, &reread).expect("re-encode"), written);
    }
});
