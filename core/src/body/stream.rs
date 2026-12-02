use core::{
    convert::Infallible, fmt::Debug, mem::MaybeUninit, num::NonZero, ops::ControlFlow, task::Poll,
};

use o3::{
    buffer::{
        resident,
        segments,
        storage,
    },
    mem::{Rejected, slot},
};
use sark_http::request::Id;

use crate::{
    body::{self, admit, credit},
    route::Reject,
};

pub(super) mod sealed {
    pub trait Buffer {}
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

pub trait Buffer<'d>: sealed::Buffer + Sized {
    type Storage<I: Copy, R: Copy>;
    type Closed<I: Copy, R: Copy>;
    type Output<I: Copy, R: Copy>;
    type Completed<'a, I: Copy + 'a, R: Copy + 'a>: core::borrow::BorrowMut<Self::Output<I, R>>
    where
        Self: 'a,
        'd: 'a;
    type Credit: credit::Balance;
    type Parts: Copy + Default;
    type Scan: Copy + Default;
    type Part;
    type Error: Debug;
    type JoinError: Debug;
    type Ready<'a>;
    type Ranged<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges>;
    type FreshError: Debug;
    type PageParts: Default;
    type Ingress: body::ingress::Ingress<'d, Self>;

    const INTAKE: Intake;

    fn empty<I: Copy, R: Copy>() -> Self::Storage<I, R>;
    fn from_source<I: Copy, R: Copy>(source: segments::raw::Data<'d, I, R>) -> Self::Storage<I, R>;
    fn source_parts<I: Copy, R: Copy>(_: &segments::raw::Data<'d, I, R>) -> Self::Parts {
        Self::Parts::default()
    }
    fn parts(_: &Self::Parts) -> &segments::Count {
        &segments::Count::EMPTY
    }
    fn from_credit(_: &Self::Credit) -> Self::Parts {
        Self::Parts::default()
    }
    fn add_parts(
        current: Self::Parts,
        _: Self::Parts,
    ) -> Result<Self::Parts, segments::assembly::Error> {
        Ok(current)
    }
    fn measure<I: Copy, R: Copy>(source: &segments::raw::Data<'d, I, R>, parts: &Self::Parts) -> credit::Amount;
    fn retained<I: Copy, R: Copy>(
        source: &Self::Storage<I, R>,
        len: usize,
        parts: &Self::Parts,
    ) -> credit::Amount;
    fn scan(_: &mut Self::Scan, _: &[u8]) {}
    fn admit<O: credit::Origin, E: credit::Evidence>(
        credit: Self::Credit,
        _: O,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) {
        let amount = credit::Balance::amount(credit);
        ledger.amount().retire(amount);
        event.released(amount, credit::Disposition::Admitted);
    }
    fn push(
        source: &mut Self::Storage<(), ()>,
        scan: &mut Self::Scan,
        added: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, segments::assembly::Error>>;
    /// # Safety
    /// Source and destination belong to the supplied original native root.
    unsafe fn join<I: Copy + o3::mem::raw::Convert<()>>(
        source: &mut Self::Storage<I, Infallible>,
        scan: &mut Self::Scan,
        added: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Self::JoinError>>;

    fn closed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Closed<I, R>>,
        source: Self::Storage<I, R>,
    ) -> slot::Occupied<'a, Self::Closed<I, R>>;
    /// # Safety
    /// The original root owns both layouts at this exact field.
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        owner: slot::Occupied<'a, Self::Storage<I, R>>,
        output: *mut MaybeUninit<Self::Closed<I, R>>,
    ) -> slot::Occupied<'a, Self::Closed<I, R>>;
    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>>;
    fn finish_part<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<&mut body::Body<'d, Self, I, R, admit::Finished>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>>;
    fn finish<I: Copy, R: Copy>(
        owner: slot::Occupied<'_, Self::Closed<I, R>>,
        scan: Self::Scan,
        part: Self::Part,
        len: usize,
    ) -> Self::Output<I, R>;
    /// # Safety
    /// Source is this owner's sole initialized storage field, with no independent pin.
    /// On success the caller retires the disjoint remaining fields; rejection retains the owner.
    unsafe fn complete<'a, I: Copy + 'a, R: Copy + 'a, O>(
        owner: slot::Occupied<'a, O>,
        source: *mut Self::Storage<I, R>,
        scan: Self::Scan,
        parts: &Self::Parts,
        len: usize,
    ) -> Result<Self::Completed<'a, I, R>, Rejected<slot::Occupied<'a, O>, Self::Error>>
    where
        Self: 'a,
        'd: 'a;
    fn into_owned<'a, I: Copy + 'a, R: Copy + 'a>(
        completed: Self::Completed<'a, I, R>,
    ) -> Self::Output<I, R>
    where
        Self: 'a,
        'd: 'a;
    fn reject(error: &Self::Error) -> Reject;
    fn reject_buffered(error: &Self::Error) -> Reject;
    fn reject_join(error: &Self::JoinError) -> Reject;

    fn fresh<'a>(source: &'a [u8], scan: Self::Scan, len: usize) -> Self::Ready<'a>;
    fn ranges<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges>(
        source: o3::buffer::hold::raw::Set<'ranges, &'frame [u8], N>,
        scan: Self::Scan,
        len: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Self::FreshError>;
    fn empty_at<'a>(origin: &'a [u8]) -> Self::Ready<'a> {
        Self::fresh(&origin[..0], Self::Scan::default(), 0)
    }
    fn reject_fresh(error: &Self::FreshError) -> Reject;

    fn range_count(_: &Self::PageParts, ranges: &body::ingress::Ranges) -> usize {
        ranges.len()
    }
    fn clear_ranges(_: &mut Self::PageParts, ranges: &mut body::ingress::Ranges) {
        ranges.clear();
    }
    fn push_range(
        _: &mut Self::PageParts,
        ranges: &mut body::ingress::Ranges,
        start: u16,
        end: u16,
    ) -> Result<(), body::ingress::Error> {
        ranges.push(start, end)
    }
    fn page_parts(_: &Self::PageParts, _: &body::ingress::Ranges) -> Self::Parts {
        Self::Parts::default()
    }
    fn flush_page(
        _: &mut Self::PageParts,
        ranges: &mut body::ingress::Ranges,
        page: storage::Shared,
    ) -> Result<Option<segments::raw::Data<'d>>, body::ingress::Error> {
        ranges.flush(page)
    }
}

pub trait Codec<'d>: sealed::Codec + Sized {
    type Buffer: Buffer<'d>;
    type Open<I: Copy, R: Copy>;
    type Finished<I: Copy, R: Copy>;
    type Output<I: Copy, R: Copy>;
    type Context;
    type Part;
    type Error: Debug;
    type PushError: Debug;
    type JoinError: Debug;
    type InitError: Debug;
    type SeedError: Debug;
    fn context(id: Id<'d>) -> Self::Context;
    fn start<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        context: Self::Context,
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, Self::InitError>;
    fn buffered<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
        context: Self::Context,
        source: <Self::Buffer as Buffer<'d>>::Storage<I, R>,
        scan: &mut <Self::Buffer as Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Finished<I, R>>, Self::InitError>;
    fn seed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        context: Self::Context,
        source: <Self::Buffer as Buffer<'d>>::Storage<I, R>,
        scan: &mut <Self::Buffer as Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, Self::SeedError>;
    /// # Safety
    /// The same original root owns both codec layouts at this exact field.
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        owner: slot::Occupied<'a, Self::Open<I, R>>,
        output: *mut MaybeUninit<Self::Finished<I, R>>,
    ) -> slot::Occupied<'a, Self::Finished<I, R>>;
    fn poll_open<I: Copy, R: Copy>(
        state: &mut Self::Open<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<(), Self::Error>>;
    fn poll_finished<I: Copy, R: Copy>(
        state: &mut Self::Finished<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>>;
    fn take_open<I: Copy, R: Copy>(_: &mut Self::Open<I, R>) -> (usize, segments::Count) {
        (0, segments::Count::EMPTY)
    }
    fn take_finished<I: Copy, R: Copy>(_: &mut Self::Finished<I, R>) -> (usize, segments::Count) {
        (0, segments::Count::EMPTY)
    }
    fn finish_part<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<&mut body::Body<'d, Self, I, R, admit::Finished>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        body::Body::step_finished(loan, ledger, event, budget)
    }
    fn finish<I: Copy, R: Copy>(
        owner: slot::Occupied<'_, Self::Finished<I, R>>,
        scan: <Self::Buffer as Buffer<'d>>::Scan,
        part: Self::Part,
        len: usize,
    ) -> Self::Output<I, R>;
    fn push(
        state: &mut Self::Open<(), ()>,
        scan: &mut <Self::Buffer as Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, Self::PushError>>;
    /// # Safety
    /// Source and destination belong to the supplied original native root.
    unsafe fn join<I: Copy + o3::mem::raw::Convert<()>>(
        state: &mut Self::Open<I, Infallible>,
        scan: &mut <Self::Buffer as Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Self::JoinError>>;
    /// # Safety
    /// The completed parser lends the unchanged ingress and ranges of this root.
    unsafe fn finish_ingress<B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        loan: &mut credit::raw::Loan<
            &mut body::Body<'d, Self, (), (), admit::Open, <Self::Buffer as Buffer<'d>>::Credit, B>,
            O,
        >,
        pages: &mut <Self::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut body::ingress::Ranges,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<
        (),
        dope_core::BranchError<body::ingress::Error, body::PushError<(), Self::PushError>>,
    > {
        use body::ingress::Ingress;
        use dope_core::BranchError::{First, Second};
        unsafe { Ingress::flush(pages, ranges) }.map_err(First)?;
        Ingress::push_to(pages, loan, ledger, event, rmax, cmax)
            .map_err(|error| Second(error.discard()))
    }
    fn reject(error: &Self::Error) -> Reject;
    fn reject_init(error: &Self::InitError) -> Reject;
    fn reject_seed(error: &Self::SeedError) -> Reject;
    fn reject_push(error: &Self::PushError) -> Reject;
    fn reject_join(error: &Self::JoinError) -> Reject;
}
