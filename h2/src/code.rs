/// why a stream or its connection ends, RFC 9113 7
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Code {
    Done,
    Protocol,
    Internal,
    Flow,
    Settings,
    Closed,
    Size,
    Refused,
    Cancel,
    Compression,
    Connect,
    Calm,
    Security,
    Http11,
}
