use std::{
    io::{self, ErrorKind, Read as _},
    mem,
    net::TcpStream,
};

use sark_ws::{frame, mask};

#[derive(Debug)]
pub enum Read {
    Io(io::Error),
    Frame(frame::Error),
    Unmasked,
}

pub trait Peer: Sized {
    fn try_head(&self, buf: &mut Vec<u8>) -> io::Result<(Vec<u8>, Vec<u8>)>;
    fn try_next(&self, buf: &mut Vec<u8>) -> Result<(u8, Vec<u8>), Read>;
    fn try_client(&self, buf: &mut Vec<u8>) -> Result<(bool, u8, Vec<u8>), Read>;
}

impl Peer for TcpStream {
    fn try_head(&self, buf: &mut Vec<u8>) -> io::Result<(Vec<u8>, Vec<u8>)> {
        let mut sock = self;
        let mut tmp = [0u8; 1024];
        loop {
            if let Some(end) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
                let tail = buf.split_off(end + 4);
                return Ok((mem::take(buf), tail));
            }
            let read = sock.read(&mut tmp)?;
            if read == 0 {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "HTTP response head",
                ));
            }
            buf.extend_from_slice(&tmp[..read]);
        }
    }

    fn try_next(&self, buf: &mut Vec<u8>) -> Result<(u8, Vec<u8>), Read> {
        let (head, payload) = read_frame::<4096>(self, buf)?;
        Ok((head.opcode, payload))
    }

    fn try_client(&self, buf: &mut Vec<u8>) -> Result<(bool, u8, Vec<u8>), Read> {
        let (head, mut payload) = read_frame::<{ 64 * 1024 }>(self, buf)?;
        let key = head.mask.ok_or(Read::Unmasked)?;
        mask::Key::new(key).apply(&mut payload);
        Ok((head.fin, head.opcode, payload))
    }
}

fn read_frame<const CAPACITY: usize>(
    mut sock: &TcpStream,
    buf: &mut Vec<u8>,
) -> Result<(frame::Head, Vec<u8>), Read> {
    let mut tmp = [0; CAPACITY];
    loop {
        if let Some(head) = frame::Head::parse(buf, 0, usize::MAX).map_err(Read::Frame)?
            && buf.len() >= head.payload_end().get()
        {
            let payload = buf[head.start().get()..head.payload_end().get()].to_vec();
            buf.drain(..head.payload_end().get());
            return Ok((head, payload));
        }
        let read = sock.read(&mut tmp).map_err(Read::Io)?;
        if read == 0 {
            return Err(Read::Io(io::Error::new(
                ErrorKind::UnexpectedEof,
                "WebSocket frame",
            )));
        }
        buf.extend_from_slice(&tmp[..read]);
    }
}
