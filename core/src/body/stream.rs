use core::{convert::Infallible, fmt::Debug, mem::MaybeUninit, num::NonZero, ops::ControlFlow, task::Poll};

use o3::{buffer::segments::{self, Source}, mem::{Rejected, slot}};
use sark_http::request::Id;

use crate::{body::{admit::{self, Phase}, credit}, route::Reject};

pub(super) mod sealed {
    pub trait Codec {}
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Intake {
    Discard,
    Scan,
    Retain,
}

impl Intake {
    pub const fn retention(self) -> admit::Retention {
        match self {
            Self::Discard | Self::Scan => admit::Retention::Discarded,
            Self::Retain => admit::Retention::Retained,
        }
    }
}

pub trait Codec<'d>: sealed::Codec + Sized {
    type Credit: credit::Balance;
    type Buffer: Buffered<'d, Credit = Self::Credit, Scan = Self::Scan, Parts = Self::Parts>;
    type Parts: Copy + Default;
    type Admitted<O: credit::Origin>: credit::Admitted<O>;
    type State<P: Phase>;
    type Scan: Default;
    type Context;
    type Part;
    type Output;
    type Error: Debug;
    type PushError: Debug;
    type JoinError: Debug;
    type InitError: Debug;

    const INTAKE: Intake;

    fn source_parts(_: &Source<'d>) -> Self::Parts { Self::Parts::default() }
    fn parts(_: &Self::Parts) -> &segments::Count { &segments::Count::EMPTY }
    fn from_credit(_: &Self::Credit) -> Self::Parts { Self::Parts::default() }
    fn add_parts(current: Self::Parts, _: Self::Parts) -> Result<Self::Parts, segments::assembly::Error> {
        Ok(current)
    }
    fn measure(source: &Source<'d>, _: &Self::Parts) -> credit::Amount {
        if Self::INTAKE == Intake::Retain {
            credit::Amount::new(source.len(), source.count())
        } else {
            credit::Amount::default()
        }
    }

    fn context(id: Id<'d>) -> Self::Context;
    fn admitted<O: credit::Origin>(amount: Self::Credit, origin: O) -> Self::Admitted<O>;

    fn start<'a>(
        output: slot::Vacant<'a, Self::State<admit::Open>>,
        context: Self::Context,
    ) -> Result<slot::Occupied<'a, Self::State<admit::Open>>, Self::InitError>;

    fn buffered<'a>(
        output: slot::Vacant<'a, Self::State<admit::Finished>>,
        context: Self::Context,
        source: Source<'d>,
        scan: &mut Self::Scan,
    ) -> Result<slot::Occupied<'a, Self::State<admit::Finished>>, Self::InitError>;

    fn scan(_: &mut Self::Scan, _: &[u8]) {}

    /// # Safety
    /// The same enclosing root owns both phase layouts at this exact destination.
    unsafe fn close_at<'a>(
        owner: slot::Occupied<'a, Self::State<admit::Open>>,
        output: *mut MaybeUninit<Self::State<admit::Finished>>,
    ) -> slot::Occupied<'a, Self::State<admit::Finished>>;

    fn push(
        state: &mut Self::State<admit::Open>,
        scan: &mut Self::Scan,
        source: Source<'d>,
    ) -> Result<(), Rejected<Source<'d>, Self::PushError>>;

    fn join(
        state: &mut Self::State<admit::Open>,
        scan: &mut Self::Scan,
        source: Source<'d>,
    ) -> Result<(), Rejected<Source<'d>, Self::JoinError>>;

    fn poll<P: Phase>(
        state: &mut Self::State<P>,
        budget: NonZero<usize>,
        original_parts: &segments::Count,
    ) -> Poll<Result<ControlFlow<(P::End, Self::Part), P::Wait>, Self::Error>>;

    fn take_released<P: Phase>(_: &mut Self::State<P>) -> (usize, segments::Count) {
        (0, segments::Count::EMPTY)
    }

    fn finish(
        owner: slot::Occupied<'_, Self::State<admit::Finished>>,
        scan: Self::Scan,
        part: Self::Part,
        len: usize,
    ) -> Self::Output;

    fn reject(error: &Self::Error) -> Reject;
    fn reject_init(error: &Self::InitError) -> Reject;
    fn reject_push(error: &Self::PushError) -> Reject;
    fn reject_join(error: &Self::JoinError) -> Reject;
}

pub trait Buffered<'d>: Codec<
    'd,
    Context = (),
    Buffer = Self,
    InitError = Infallible,
    PushError = segments::assembly::Error,
> {
    type PageParts: Default;

    fn retained<P: Phase>(state: &Self::State<P>, len: usize, parts: &Self::Parts) -> credit::Amount;
    fn into_source(state: slot::Occupied<'_, Self::State<admit::Open>>) -> Source<'d>;
    fn complete(body: super::Body<'d, Self>)
        -> Result<Self::Output, Rejected<super::Body<'d, Self>, Self::Error>>;
    fn reject_buffered(error: &Self::Error) -> Reject;

    fn range_count(_: &Self::PageParts, ranges: &super::ingress::Ranges) -> usize { ranges.len() }
    fn clear_ranges(_: &mut Self::PageParts, ranges: &mut super::ingress::Ranges) { ranges.clear(); }
    fn push_range(_: &mut Self::PageParts, ranges: &mut super::ingress::Ranges, start: u16, end: u16)
        -> Result<(), super::ingress::Error>
    {
        ranges.push(start, end)
    }
    fn page_parts(_: &Self::PageParts, _: &super::ingress::Ranges) -> Self::Parts {
        Self::Parts::default()
    }
    fn flush_page(_: &mut Self::PageParts, ranges: &mut super::ingress::Ranges, page: o3::buffer::storage::Shared)
        -> Result<Source<'d>, super::ingress::Error>
    {
        ranges.flush(page)
    }
}
