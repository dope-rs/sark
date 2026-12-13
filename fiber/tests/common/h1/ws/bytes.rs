use sark_ws::frame;

use crate::common::h1::ws::{Failure, peer::OPENING};

pub trait Opening {
    fn with_headers(&self) -> Vec<u8>;
    fn padded(extra: usize) -> Vec<u8>;
}

impl Opening for [u8] {
    fn with_headers(&self) -> Vec<u8> {
        [&OPENING[..OPENING.len() - 2], self, b"\r\n"].concat()
    }

    fn padded(extra: usize) -> Vec<u8> {
        let length = 16 * 1024 + extra;
        let mut request = OPENING[..OPENING.len() - 2].to_vec();
        for _ in 0..3 {
            request.extend_from_slice(b"X-Padding: ");
            request.extend_from_slice(&[b'a'; 4096]);
            request.extend_from_slice(b"\r\n");
        }
        request.extend_from_slice(b"X-Padding: ");
        request.resize(length - 4, b'a');
        request.extend_from_slice(b"\r\n\r\n");
        request
    }
}

pub trait Payload {
    fn try_masked(&self, opcode: u8, fin: bool) -> Result<Vec<u8>, Failure>;
}

impl Payload for [u8] {
    fn try_masked(&self, opcode: u8, fin: bool) -> Result<Vec<u8>, Failure> {
        let plan = frame::Plan::new(opcode, fin, self.len(), true).map_err(Failure::Plan)?;
        let mut wire = vec![0; plan.wire_len()];
        plan.bind(self, Some([0x11, 0x22, 0x33, 0x44]))
            .and_then(|frame| frame.encode(&mut wire))
            .map_err(Failure::Wire)?;
        Ok(wire)
    }
}
