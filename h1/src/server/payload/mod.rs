use o3::buffer::storage::inline;
use o3::buffer::{Residency, hold};
use sark_http::payload::response::dispatch::chunk::Chunk;

mod raw;

const PREFIX_CAPACITY: usize = size_of::<usize>() * 2 + 2;
const SUFFIX_CAPACITY: usize = 2;
const TERMINATOR_CAPACITY: usize = 5;

struct Parts<'d> {
    prefix: inline::Bytes<PREFIX_CAPACITY, u16>,
    body: Chunk<'d>,
    suffix: inline::Bytes<SUFFIX_CAPACITY, u16>,
}

enum Inner<'d> {
    Chunk(Parts<'d>),
    Terminator(inline::Bytes<TERMINATOR_CAPACITY, u16>),
}

/// One allocation-free H1 chunk frame retaining the original body owner.
#[doc(hidden)]
pub struct Frame<'d> {
    inner: Inner<'d>,
    charge: hold::Charge,
}

impl<'d> Frame<'d> {
    #[doc(hidden)]
    pub fn chunk(body: Chunk<'d>) -> Self {
        let body_len = body.owner().len();
        let prefix = raw::prefix(body_len);
        let suffix = inline::Bytes::<SUFFIX_CAPACITY, u16>::from(*b"\r\n");
        let len = prefix.len() + body_len + suffix.len();
        let resident = body.resident();
        let charge = hold::Charge::from_commit(
            len,
            PREFIX_CAPACITY + resident + SUFFIX_CAPACITY,
            2 + usize::from(resident != 0),
        );
        Self {
            inner: Inner::Chunk(Parts {
                prefix,
                body,
                suffix,
            }),
            charge,
        }
    }

    #[doc(hidden)]
    pub fn terminator() -> Self {
        let end = inline::Bytes::<TERMINATOR_CAPACITY, u16>::from(*b"0\r\n\r\n");
        let len = end.len();
        let charge = hold::Charge::from_owner(len, end.resident());
        Self {
            inner: Inner::Terminator(end),
            charge,
        }
    }

    #[doc(hidden)]
    pub const fn retention(&self) -> hold::Charge {
        self.charge
    }
}

#[derive(Clone, Copy)]
enum State<'a, 'd> {
    Prefix {
        parts: &'a Parts<'d>,
        bytes: &'a [u8],
    },
    Body {
        suffix: &'a inline::Bytes<SUFFIX_CAPACITY, u16>,
        bytes: &'a [u8],
    },
    Tail(&'a [u8]),
}

/// Cursor over one fixed-shape H1 chunk frame.
#[doc(hidden)]
pub struct Cursor<'a, 'd>(State<'a, 'd>);

const _: () = assert!(size_of::<Cursor<'static, 'static>>() == 4 * size_of::<usize>());
