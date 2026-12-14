use sark_core::http::field::metadata::{block, integer, strings};

use crate::qpack::decoder::ingress::{Idle, Literal, Loan};

#[derive(Clone, Copy)]
pub(super) enum Ready {
    Instruction,
    Number(Op, integer::Continuation),
    Commit(u64),
}

#[derive(Clone, Copy)]
pub(super) enum Value {
    Header,
    Length(strings::Encoding, integer::Continuation),
    Literal(Literal),
    Commit,
}

pub(super) enum Action<'a> {
    Instruction(Idle<'a>, Op),
    Value(Loan<'a, block::Value>, strings::Encoding),
}

#[derive(Clone, Copy)]
pub(super) enum Op {
    Capacity,
    Duplicate,
    Reference(Location),
    Literal(strings::Encoding),
}

#[derive(Clone, Copy)]
pub(super) enum Location {
    Dynamic,
    Static,
}

impl Op {
    pub(super) fn decode(first: u8) -> (Self, u8) {
        if first & 0x80 != 0 {
            let location = if first & 0x40 == 0 {
                Location::Dynamic
            } else {
                Location::Static
            };
            return (Self::Reference(location), 0x3f);
        }
        let op = match first & 0x60 {
            0 => Self::Duplicate,
            0x20 => Self::Capacity,
            0x40 => Self::Literal(strings::Encoding::Plain),
            _ => Self::Literal(strings::Encoding::Huffman),
        };
        (op, 0x1f)
    }
}
