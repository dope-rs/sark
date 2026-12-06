mod active;
mod response;

pub use active::Active;
pub use response::Response;

use std::num::NonZero;

use dope::{core::driver, manifold::network::listener::conn, net::link::egress::data};
use o3::{
    buffer::{self, hold, storage::inline},
    depot::arena::slab,
};

use sark_core::manifold::Content;

use crate::{
    server::date,
    session::output::{CRLF, Frame, Framing, PREFIX_CAPACITY, Parts},
};

pub struct Turn<'a, 'd, L, Native> {
    pub(in crate::session) life: &'a mut L,
    pub(in crate::session) clock: &'a date::Clock,
    pub(in crate::session) ctx: &'a mut Native,
    pub(in crate::session) driver: &'a mut driver::Local<'d>,
    pub(in crate::session) polling: bool,
}

pub type Drive<'a, 'ctx, 'w, 'd, ID, W, B, K, M, L> =
    Turn<'a, 'd, L, conn::Ctx<'ctx, 'w, 'd, ID, W, Content<'d, B>, K, M>>;

pub(super) fn prefix(len: NonZero<usize>) -> inline::Bytes<PREFIX_CAPACITY> {
    let digits = (len.ilog2() / 4 + 1) as usize;
    let mut prefix = inline::Bytes::new();
    let mut region = prefix.fit(digits + CRLF.len());
    // SAFETY: a nonzero usize needs 1..=2 * size_of::<usize>() hexadecimal digits.
    // The empty prefix has capacity for all digits and the complete CRLF.
    let (hex, suffix) = unsafe { region.as_mut().split_at_mut_unchecked(digits) };
    let mut value = len.get();
    for slot in hex.iter_mut().rev() {
        let digit = (value & 0xf) as u8;
        *slot = if digit < 10 {
            b'0' + digit
        } else {
            b'a' + digit - 10
        };
        value >>= 4;
    }
    // SAFETY: the reservation leaves exactly two bytes after the digits.
    unsafe { suffix.as_mut_ptr().cast::<[u8; 2]>().write(CRLF) };
    region.commit();
    prefix
}

enum Next<'a, 'd> {
    Body(&'a Parts<'d>),
    Suffix(&'a [u8; 2]),
    End,
}

/// Exact remaining spans of one H1 chunk frame.
#[doc(hidden)]
pub struct Cursor<'a, 'd> {
    bytes: &'a [u8],
    next: Next<'a, 'd>,
}

const _: () = assert!(size_of::<Cursor<'_, '_>>() == 4 * size_of::<usize>());

// SAFETY: bytes is the current nonempty span while progress remains. Each
// successor is borrowed from the same frame for the whole cursor lifetime.
unsafe impl<'a> buffer::raw::Scatter<'a> for Cursor<'a, '_> {
    fn remaining(&self) -> usize {
        self.bytes.len()
            + match self.next {
                Next::Body(parts) => parts.body.len().get() + parts.suffix.len(),
                Next::Suffix(suffix) => suffix.len(),
                Next::End => 0,
            }
    }

    unsafe fn advance<const MAX: usize>(
        &mut self,
        cap: NonZero<usize>,
    ) -> buffer::raw::Chunk<'a, MAX> {
        let len = self.bytes.len().min(cap.get());
        // SAFETY: len is bounded by the current span and by the caller's cap.
        let (bytes, rest) = unsafe { self.bytes.split_at_unchecked(len) };
        self.bytes = if rest.is_empty() {
            match self.next {
                Next::Body(parts) => {
                    self.next = Next::Suffix(&parts.suffix);
                    parts.body.as_ref()
                }
                Next::Suffix(suffix) => {
                    self.next = Next::End;
                    suffix
                }
                Next::End => rest,
            }
        } else {
            rest
        };
        // SAFETY: the caller admits a positive cap <= MAX on an unexhausted cursor.
        unsafe { buffer::raw::Chunk::new(bytes) }
    }
}

// SAFETY: every variant owns its wire spans and fixed charge through native retirement.
unsafe impl<'d> data::raw::Payload<'d> for Frame<'d> {
    type Position = ();
    type Cursor<'a>
        = Cursor<'a, 'd>
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.charge.logical_bytes
    }

    fn charge(&self) -> hold::Charge {
        self.charge
    }

    unsafe fn resume(&self, _: &mut (), offset: data::Offset) -> Self::Cursor<'_> {
        let (bytes, offset, next) = match &self.framing {
            Framing::Chunk(parts) => match offset.split_at(parts.prefix.len()) {
                data::Split::Before(offset) => (parts.prefix.as_ref(), offset, Next::Body(parts)),
                data::Split::After(offset) => match offset.split_at(parts.body.len().get()) {
                    data::Split::Before(offset) => {
                        (parts.body.as_ref(), offset, Next::Suffix(&parts.suffix))
                    }
                    data::Split::After(offset) => (parts.suffix.as_slice(), offset, Next::End),
                },
            },
            Framing::Terminator(end) => (end.as_slice(), offset, Next::End),
        };
        // SAFETY: the payload admission and splits place offset inside the chosen span.
        let bytes = unsafe { bytes.get_unchecked(offset.get()..) };
        Cursor { bytes, next }
    }
}

/// # Safety
/// The supplied members have no live value; N is zero or one.
unsafe fn release<Flat, Domain, Activity: Default, const N: usize, const Q: usize>(
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
) {
    const {
        assert!(N <= 1 && Q <= 1 && (N != 0 || Q == 0));
    }
    for member in members {
        unsafe {
            member.release();
        }
    }
    if N != 0 {
        super::reset(active, quota);
    }
}
