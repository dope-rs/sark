use std::num;

use dope::net::link::egress::data;
use o3::buffer::{self, hold};

use crate::server::payload::{Cursor, Frame, Inner, State, PREFIX_CAPACITY};

pub(super) fn prefix(len: usize) -> data::Inline<PREFIX_CAPACITY> {
    let mut output = data::Inline::<PREFIX_CAPACITY>::new();
    let digits = (usize::BITS / 4 - len.leading_zeros() / 4) as usize;
    // SAFETY: digits <= usize::BITS / 4 == 2 * size_of::<usize>();
    // the fixed backing has exactly that maximum plus two CRLF bytes.
    let (prefix, suffix) = unsafe { output.backing_mut().split_at_mut_unchecked(digits) };
    let mut value = len;
    for slot in prefix.iter_mut().rev() {
        let digit = (value & 0xf) as u8;
        *slot = if digit < 10 {
            b'0' + digit
        } else {
            b'a' + digit - 10
        };
        value >>= 4;
    }
    // SAFETY: the disjoint suffix contains at least two initialized bytes.
    unsafe { suffix.as_mut_ptr().cast::<[u8; 2]>().write(*b"\r\n"); }
    output.fit(digits + 2).commit();
    output
}

/// # Safety
/// The offset must lie strictly below the frame's logical length.
unsafe fn resume<'a, 'd>(frame: &'a Frame<'d>, offset: data::Offset) -> Cursor<'a, 'd> {
    let state = match &frame.inner {
        Inner::Chunk(parts) => {
            let prefix = parts.prefix.as_ref();
            let body = parts.body.owner().as_ref();
            match offset.split_at(prefix.len()) {
                data::Split::Before(offset) => State::Prefix {
                    parts,
                    bytes: unsafe { prefix.get_unchecked(offset.get()..) },
                },
                data::Split::After(offset) => match offset.split_at(body.len()) {
                    data::Split::Before(offset) => State::Body {
                        suffix: &parts.suffix,
                        bytes: unsafe { body.get_unchecked(offset.get()..) },
                    },
                    data::Split::After(offset) => {
                        let suffix = parts.suffix.as_ref();
                        State::Tail(unsafe { suffix.get_unchecked(offset.get()..) })
                    }
                },
            }
        }
        Inner::Terminator(bytes) => {
            let bytes = bytes.as_ref();
            State::Tail(unsafe { bytes.get_unchecked(offset.get()..) })
        }
    };
    Cursor(state)
}

unsafe impl<'a, 'd> buffer::raw::Scatter<'a> for Cursor<'a, 'd> {
    fn remaining(&self) -> usize {
        match self.0 {
            State::Prefix { parts, bytes } => {
                bytes.len() + parts.body.owner().len() + parts.suffix.len()
            }
            State::Body { suffix, bytes } => bytes.len() + suffix.len(),
            State::Tail(bytes) => bytes.len(),
        }
    }

    unsafe fn advance<const MAX: usize>(
        &mut self,
        cap: num::NonZero<usize>,
    ) -> buffer::raw::Chunk<'a, MAX> {
        // Every split is clamped to this immutable cursor span.
        let (bytes, state) = match self.0 {
            State::Prefix { parts, bytes } => {
                let (bytes, rest) = unsafe {
                    bytes.split_at_unchecked(bytes.len().min(cap.get()))
                };
                let state = if rest.is_empty() {
                    State::Body {
                        suffix: &parts.suffix,
                        bytes: parts.body.owner().as_ref(),
                    }
                } else {
                    State::Prefix { parts, bytes: rest }
                };
                (bytes, state)
            }
            State::Body { suffix, bytes } => {
                let (bytes, rest) = unsafe {
                    bytes.split_at_unchecked(bytes.len().min(cap.get()))
                };
                let state = if rest.is_empty() {
                    State::Tail(suffix.as_ref())
                } else {
                    State::Body {
                        suffix,
                        bytes: rest,
                    }
                };
                (bytes, state)
            }
            State::Tail(bytes) => {
                let (bytes, rest) = unsafe {
                    bytes.split_at_unchecked(bytes.len().min(cap.get()))
                };
                (bytes, State::Tail(rest))
            }
        };
        self.0 = state;
        // SAFETY: the closed state excludes empty spans, caps the emitted
        // prefix, and carries the exact logical suffix length.
        unsafe { buffer::raw::Chunk::new(bytes) }
    }
}

// SAFETY: The closed frame variants retain fixed spans; the cursor traverses exactly those spans in wire order.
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

    unsafe fn resume(&self, _: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        // SAFETY: resume requires this offset to lie strictly below the frame length.
        unsafe { resume(self, offset) }
    }
}

// SAFETY: the final variant retains the same frame and its exact byte,
// resident, owner-count, and lifetime contracts without allocation or copying.
unsafe impl<'d> buffer::raw::Convert<sark_core::manifold::Content<'d, Frame<'d>>>
    for Frame<'d>
{
    fn into(self) -> sark_core::manifold::Content<'d, Frame<'d>> {
        sark_core::manifold::Content::Stream(self)
    }
}
