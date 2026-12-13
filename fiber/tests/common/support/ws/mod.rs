use sark_ws::{fragment, frame, inbound};

pub mod app;
pub mod client;
pub mod peer;

pub const OWNED_HEADERS: [&str; 7] = [
    "host",
    "user-agent",
    "accept",
    "upgrade",
    "sec-websocket-version",
    "sec-websocket-key",
    "connection",
];

#[derive(Clone, Copy, Debug)]
pub enum Exchange {
    OpenTail,
    FrameTail,
    Framing,
    Interim,
    BadAccept,
    BadField,
    TooMany,
}

pub const TERMINAL: [(&[u8], inbound::Fault); 4] = [
    (
        b"\xc1\0",
        inbound::Fault::Frame(frame::Error::Reserved { bits: 0x40 }),
    ),
    (
        b"\x81\x80\0\0\0\0",
        inbound::Fault::Mask {
            expected: inbound::Mask::Clear,
            actual: inbound::Mask::Masked,
        },
    ),
    (b"\x8b\0", inbound::Fault::Opcode { actual: 11 }),
    (
        b"\x80\0",
        inbound::Fault::Fragment(fragment::Error::UnexpectedContinuation),
    ),
];
