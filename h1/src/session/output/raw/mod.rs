use sark_http::field::date;
mod active;
mod response;

pub use active::Active;
pub use response::Response;

use std::{marker::PhantomData, mem::ManuallyDrop, num::NonZero, ptr};

use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{listener::conn, wire::Spec},
    net::link::egress::data,
};
use o3::{
    base::cell::region,
    buffer::{self, hold, storage::inline},
    depot::arena::slab,
    mem::slot,
};

use crate::{
    server::deadline::Head,
    session::{
        self, Completion, Dispatch, Output, Step,
        output::{CRLF, Frame, Framing, PREFIX_CAPACITY, Parts},
    },
};
use sark_core::life::sequence;

pub struct Turn<'a, 'd, L, Native> {
    pub(in crate::session) life: &'a mut L,
    pub(in crate::session) clock: &'a date::Clock,
    pub(in crate::session) ctx: &'a mut Native,
    pub(in crate::session) driver: &'a mut driver::Local<'d>,
}

pub struct Proof<'step, const LIVE: bool>(PhantomData<region::Identity<'step>>);

pub struct Loan<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>(
    &'step mut Output<'turn, 'a, 'w, 'd, D, ID, W, L>,
    Proof<'step, true>,
)
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L> + ?Sized;

pub struct Done<'step, 'turn, 'd>(Completion<'turn, 'd>, Proof<'step, false>);

impl<'step, 'turn, 'a, 'w, 'd, D, ID, W, L> Loan<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    D: Dispatch<'d, ID, W, L> + ?Sized,
{
    pub(in crate::session) fn new(
        place: &'step mut ManuallyDrop<slot::Occupied<'_, Output<'turn, 'a, 'w, 'd, D, ID, W, L>>>,
    ) -> Self {
        Self(place.get_mut(), Proof(PhantomData))
    }

    pub fn get_mut(&mut self) -> &mut Output<'turn, 'a, 'w, 'd, D, ID, W, L> {
        self.0
    }

    pub fn again(self) -> Step<'step, 'turn, 'd> {
        Step::Continue(self.1)
    }

    pub(in crate::session) fn idle(
        self,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        state: &D::Request,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
        started: Option<session::raw::Started>,
    ) -> Step<'step, 'turn, 'd>
    where
        L::TransportTag: 'd,
    {
        let (native, done) = self.take();
        done.finish(turn.idle(state, input, native, life, started))
    }

    pub fn pause(
        self,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        state: &D::Request,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
    ) -> Step<'step, 'turn, 'd>
    where
        L::TransportTag: 'd,
    {
        input.consume_max(usize::MAX);
        turn.progress.head = Head::Pending;
        self.idle(turn, state, input, life, None)
    }

    pub fn retain(
        self,
        turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
        state: &D::Request,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
    ) -> Step<'step, 'turn, 'd>
    where
        L::TransportTag: 'd,
    {
        turn.receive.partial = true;
        turn.progress.head = Head::Pending;
        self.idle(turn, state, input, life, None)
    }

    pub fn take(
        self,
    ) -> (
        session::Native<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
        Proof<'step, false>,
    ) {
        let Self(place, Proof(brand)) = self;
        // SAFETY: the batch owner is disarmed and only this invariant brand
        // can return destruction to it. The terminal receipt disallows reuse.
        let owner = unsafe { slot::raw::Adopt::occupied(ptr::from_mut(place)) };
        (owner, Proof(brand))
    }
}

impl<'step> Proof<'step, false> {
    pub fn finish<'turn, 'd>(self, result: Completion<'turn, 'd>) -> Step<'step, 'turn, 'd> {
        Step::Break(Done(result, self))
    }
}

impl<'turn, 'd> Done<'_, 'turn, 'd> {
    pub(in crate::session) fn into_inner(self) -> Completion<'turn, 'd> {
        self.0
    }
}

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

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        (if WIRE { self.len() } else { 0 }, self.charge)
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
