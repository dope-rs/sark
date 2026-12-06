use prost::bytes::Buf as _;
use sark_grpc::message;

#[derive(Debug)]
pub enum Parse {
    Header { remaining: usize },
    Compression(u8),
    Payload { expected: usize, remaining: usize },
}

pub trait Matches {
    fn matches(&self, expected: &[u8]) -> bool;
}

impl Matches for message::Frame<'_> {
    fn matches(&self, expected: &[u8]) -> bool {
        let mut cursor = self.cursor();
        cursor.remaining() == expected.len() && expected.iter().all(|&byte| cursor.get_u8() == byte)
    }
}

pub trait Frames {
    fn try_frame(
        &mut self,
        mode: message::Compression,
        payload: &[u8],
    ) -> Result<(), message::Error>;
    fn try_messages(&self) -> Result<Vec<Vec<u8>>, Parse>;
}

impl Frames for Vec<u8> {
    fn try_frame(
        &mut self,
        mode: message::Compression,
        payload: &[u8],
    ) -> Result<(), message::Error> {
        self.extend_from_slice(&message::Frame::try_header(mode, payload.len())?);
        self.extend_from_slice(payload);
        Ok(())
    }

    fn try_messages(&self) -> Result<Vec<Vec<u8>>, Parse> {
        let mut bytes = self.as_slice();
        let mut messages = Vec::new();
        while !bytes.is_empty() {
            let (header, tail) = bytes.split_first_chunk::<5>().ok_or(Parse::Header {
                remaining: bytes.len(),
            })?;
            if header[0] != 0 {
                return Err(Parse::Compression(header[0]));
            }
            let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
            let (payload, tail) = tail.split_at_checked(len).ok_or(Parse::Payload {
                expected: len,
                remaining: tail.len(),
            })?;
            messages.push(payload.to_vec());
            bytes = tail;
        }
        Ok(messages)
    }
}
