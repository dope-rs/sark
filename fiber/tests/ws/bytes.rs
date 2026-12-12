use sark_ws::frame;

use crate::ws::peer::OPENING;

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
    fn masked(&self, opcode: u8, fin: bool) -> Vec<u8>;
    fn close_code(&self) -> Option<u16>;
}

impl Payload for [u8] {
    fn masked(&self, opcode: u8, fin: bool) -> Vec<u8> {
        let plan = frame::Plan::new(opcode, fin, self.len(), true).expect("frame plan");
        let mut wire = vec![0; plan.wire_len()];
        plan.bind(self, Some([0x11, 0x22, 0x33, 0x44]))
            .expect("frame payload")
            .encode(&mut wire)
            .expect("frame wire");
        wire
    }

    fn close_code(&self) -> Option<u16> {
        self.first_chunk().copied().map(u16::from_be_bytes)
    }
}
