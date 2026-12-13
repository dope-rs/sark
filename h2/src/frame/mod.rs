pub mod controls;
pub mod layout;
pub mod numbers;
pub mod payload;

pub const HEADER_LEN: usize = 9;

fn word(kind: numbers::Type, id: crate::stream::Id, bytes: [u8; 4]) -> [u8; HEADER_LEN + 4] {
    let header = layout::Header {
        length: numbers::Length::FOUR,
        kind,
        flags: numbers::Flags::new(0),
        stream_id: id,
    };
    framed(header.wire_bytes(), [bytes])
}

fn framed<const W: usize, const N: usize, const OUT: usize>(
    header: [u8; HEADER_LEN],
    parts: [[u8; W]; N],
) -> [u8; OUT] {
    const {
        assert!(OUT == HEADER_LEN + W * N);
    }
    let mut wire = [0; OUT];
    let (head, body) = wire.split_at_mut(HEADER_LEN);
    head.copy_from_slice(&header);
    body.copy_from_slice(parts.as_flattened());
    wire
}

/// Whether a control frame requires or completes acknowledgment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Ack {
    Required,
    Complete,
}

impl Ack {
    pub(crate) fn from(flags: numbers::Flags) -> Self {
        if flags.contains(numbers::Flags::ACK) {
            Self::Complete
        } else {
            Self::Required
        }
    }

    pub(crate) const fn flags(self) -> u8 {
        match self {
            Self::Required => 0,
            Self::Complete => numbers::Flags::ACK,
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Ack>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Ack>() == core::mem::align_of::<bool>());
};

/// Whether one header block continues in another frame.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Block {
    More,
    End,
}

impl Block {
    pub(crate) fn from_flags(flags: numbers::Flags) -> Self {
        if flags.contains(numbers::Flags::END_HEADERS) {
            Self::End
        } else {
            Self::More
        }
    }

    const fn flags(self) -> u8 {
        match self {
            Self::More => 0,
            Self::End => numbers::Flags::END_HEADERS,
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Block>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Block>() == core::mem::align_of::<bool>());
};
