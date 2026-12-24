use crate::qpack;
use dope_quic::codec;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u16)]
pub enum Code {
    Done = 0x100,
    Internal = 0x102,
    Creation = 0x103,
    Critical = 0x104,
    Order = 0x105,
    Frame = 0x106,
    Load = 0x107,
    Id = 0x108,
    Settings = 0x109,
    Missing = 0x10a,
    /// nothing of it was done, there was no room: safe to ask again
    Reject = 0x10b,
    Cancel = 0x10c,
    Short = 0x10d,
    Message = 0x10e,
    Block = 0x200,
    Encoder = 0x201,
    Decoder = 0x202,
}

impl From<Code> for codec::Varint {
    fn from(code: Code) -> Self {
        (code as u16).into()
    }
}

impl From<sark::Spent> for Code {
    fn from(_: sark::Spent) -> Self {
        Self::Load
    }
}

impl From<qpack::Broken> for Code {
    fn from(_: qpack::Broken) -> Self {
        Self::Block
    }
}
