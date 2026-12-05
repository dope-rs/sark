use crate::body::{
    self, AsciiU64, Seal, Segmented, admit,
    credit::{self, Balance},
    flow::{self, PushError},
    ingress::{self, Ranges},
};
use crate::route::Reject;
use core::{
    convert::Infallible,
    fmt::Debug,
    mem::{MaybeUninit, align_of, size_of},
    num::NonZero,
    ops::ControlFlow,
    ptr,
    task::Poll,
};
use dope_core::BranchError;
use o3::{
    alloc,
    buffer::{hold, resident, segments, storage},
    mem::{self, Rejected, slot},
};
use sark_http::request::Id;
use sark_json::{parsing, segment};
use segments::assembly;

pub trait Codec<'d>: Seal + Sized {
    type Buffer: flow::raw::Buffer<'d>;
    type Open<I: Copy, R: Copy>;
    type Finished<I: Copy, R: Copy>;
    type Output<I: Copy, R: Copy>;
    type Part;
    type Error: super::Failure;
    type PushError: super::Failure;
    type JoinError: super::Failure;
    type InitError: super::Failure;
    type SeedError: Debug + Into<BranchError<Self::InitError, Self::JoinError>>;
    fn start<'a, I: Copy, R: Copy, A: Default, B: admit::Extent>(
        output: slot::raw::Vacant<'a, flow::raw::Receiver<'d, Self, I, R, admit::Open, A, B>>,
        id: Id<'d>,
        scan: <Self::Buffer as flow::raw::Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, B>,
    ) -> Result<
        slot::Occupied<'a, flow::raw::Receiver<'d, Self, I, R, admit::Open, A, B>>,
        Self::InitError,
    >;
    fn buffered<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
        context: Id<'d>,
        source: <Self::Buffer as flow::raw::Buffer<'d>>::Storage<I, R>,
        scan: &mut <Self::Buffer as flow::raw::Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Finished<I, R>>, Self::InitError>;
    fn seed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        context: Id<'d>,
        source: <Self::Buffer as flow::raw::Buffer<'d>>::Storage<I, R>,
        scan: &mut <Self::Buffer as flow::raw::Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, Self::SeedError>;
    /// # Safety
    /// This vacancy owns both codec layouts and contains the sole initialized Open value.
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
    ) -> slot::Occupied<'a, Self::Finished<I, R>>;
    fn poll_open<I: Copy, R: Copy, B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<
            &mut flow::raw::Receiver<
                'd,
                Self,
                I,
                R,
                admit::Open,
                <Self::Buffer as flow::raw::Buffer<'d>>::Credit,
                B,
            >,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<(), Self::Error>>;
    fn step_closed<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<
            &mut flow::raw::Receiver<
                'd,
                Self,
                I,
                R,
                admit::Finished,
                <Self::Buffer as flow::raw::Buffer<'d>>::Credit,
            >,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>>;
    fn poll_closed<I: Copy, R: Copy>(
        state: &mut Self::Finished<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>>;
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, flow::raw::Receiver<'d, Self, I, R, admit::Finished, A>>,
        part: Self::Part,
    ) -> Self::Output<I, R>;
    fn push(
        state: &mut Self::Open<(), ()>,
        scan: &mut <Self::Buffer as flow::raw::Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, Self::PushError>>;
    /// # Safety
    /// Source and destination belong to the supplied original native root.
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Open<I, Infallible>,
        scan: &mut <Self::Buffer as flow::raw::Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Self::JoinError>>;
    /// # Safety
    /// The completed parser lends the unchanged ingress and ranges of this root.
    unsafe fn flush<B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        loan: &mut credit::raw::Loan<
            &mut flow::raw::Receiver<
                'd,
                Self,
                (),
                (),
                admit::Open,
                <Self::Buffer as flow::raw::Buffer<'d>>::Credit,
                B,
            >,
            O,
        >,
        pages: &mut <Self::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut ingress::Ranges,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), BranchError<ingress::Error, PushError<(), Self::PushError>>> {
        use dope_core::BranchError::{First, Second};
        unsafe { flow::raw::Ingress::flush(pages, ranges) }.map_err(First)?;
        flow::raw::Ingress::push_to(pages, loan, ledger, event, rmax, cmax)
            .map_err(|error| Second(error.discard()))
    }
    fn reject(error: &Self::Error) -> Reject {
        super::Failure::reject(error)
    }
    fn reject_init(error: &Self::InitError) -> Reject {
        super::Failure::reject(error)
    }
    fn reject_push(error: &Self::PushError) -> Reject {
        super::Failure::reject(error)
    }
    fn reject_join(error: &Self::JoinError) -> Reject {
        super::Failure::reject(error)
    }
}

impl<'d, B: flow::raw::Buffer<'d>> Codec<'d> for B {
    type Buffer = Self;
    type Open<I: Copy, R: Copy> = B::Storage<I, R>;
    type Finished<I: Copy, R: Copy> = B::Closed<I, R>;
    type Output<I: Copy, R: Copy> = <Self as flow::raw::Buffer<'d>>::Output<I, R>;
    type Part = <Self as flow::raw::Buffer<'d>>::Part;
    type Error = <Self as flow::raw::Buffer<'d>>::Error;
    type PushError = assembly::Error;
    type JoinError = <Self as flow::raw::Buffer<'d>>::JoinError;
    type InitError = Infallible;
    type SeedError = Infallible;
    fn start<'a, I: Copy, R: Copy, A: Default, N: admit::Extent>(
        output: slot::raw::Vacant<'a, flow::raw::Receiver<'d, Self, I, R, admit::Open, A, N>>,
        _: Id<'d>,
        scan: B::Scan,
        track: admit::Track<admit::Open, N>,
    ) -> Result<
        slot::Occupied<'a, flow::raw::Receiver<'d, Self, I, R, admit::Open, A, N>>,
        Infallible,
    > {
        Ok(flow::raw::Receiver::start(output, scan, track))
    }
    fn buffered<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
        _: Id<'d>,
        source: B::Storage<I, R>,
        _: &mut B::Scan,
    ) -> Result<slot::Occupied<'a, Self::Finished<I, R>>, Infallible> {
        Ok(output.insert(source.into()))
    }
    fn seed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        _: Id<'d>,
        source: B::Storage<I, R>,
        _: &mut B::Scan,
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, Infallible> {
        Ok(output.insert(source))
    }
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        mut output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
    ) -> slot::Occupied<'a, Self::Finished<I, R>> {
        const {
            assert!(size_of::<Self::Open<I, R>>() <= size_of::<Self::Finished<I, R>>());
            assert!(align_of::<Self::Open<I, R>>() <= align_of::<Self::Finished<I, R>>());
        }
        // SAFETY: this same full vacancy owns the initialized source before any destination write.
        let source = unsafe {
            output
                .get_mut()
                .as_mut_ptr()
                .cast::<Self::Open<I, R>>()
                .read()
        };
        output.insert(source.into())
    }
    fn poll_open<I: Copy, R: Copy, N: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        _: credit::raw::Loan<
            &mut flow::raw::Receiver<'d, Self, I, R, admit::Open, B::Credit, N>,
            O,
        >,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
        _: NonZero<usize>,
    ) -> Poll<Result<(), <Self as Codec<'d>>::Error>> {
        Poll::Ready(Ok(()))
    }
    fn step_closed<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<
            &mut flow::raw::Receiver<'d, Self, I, R, admit::Finished, B::Credit>,
            O,
        >,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<<Self as Codec<'d>>::Part, <Self as Codec<'d>>::Error>> {
        let flow::raw::Receiver {
            source, account, ..
        } = loan.value;
        B::poll::<I, R>(source, budget, account.parts())
    }
    fn poll_closed<I: Copy, R: Copy>(
        state: &mut Self::Finished<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<<Self as Codec<'d>>::Part, <Self as Codec<'d>>::Error>> {
        B::poll::<I, R>(state, budget, parts)
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, flow::raw::Receiver<'d, Self, I, R, admit::Finished, A>>,
        part: <Self as Codec<'d>>::Part,
    ) -> <Self as Codec<'d>>::Output<I, R> {
        <Self as flow::raw::Buffer<'d>>::finish::<I, R, A>(owner, part)
    }
    fn push(
        state: &mut Self::Open<(), ()>,
        scan: &mut B::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, Self::PushError>> {
        <Self as flow::raw::Buffer<'d>>::push(state, scan, source)
    }
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Open<I, Infallible>,
        scan: &mut B::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<
        (),
        Rejected<Option<segments::raw::Data<'d, I, Infallible>>, <Self as Codec<'d>>::JoinError>,
    > {
        unsafe { <Self as flow::raw::Buffer<'d>>::join(state, scan, source, root) }
    }
}

impl<'d, T: segment::Decode<Id<'d>>> Codec<'d> for segment::Decoder<'d, T, Id<'d>> {
    type Buffer = Segmented;
    type Open<I: Copy, R: Copy> = segment::Decoder<'d, T, Id<'d>, Infallible, ()>;
    type Finished<I: Copy, R: Copy> = Self;
    type Part = T;
    type Output<I: Copy, R: Copy> = T;
    type Error = parsing::Error<'d>;
    type PushError = segment::PushError;
    type JoinError = segment::PushError;
    type InitError = alloc::Error;
    type SeedError = BranchError<Self::InitError, Self::JoinError>;

    fn start<'a, I: Copy, R: Copy, A: Default, N: admit::Extent>(
        mut output: slot::raw::Vacant<'a, flow::raw::Receiver<'d, Self, I, R, admit::Open, A, N>>,
        id: Id<'d>,
        scan: <Self::Buffer as flow::raw::Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, N>,
    ) -> Result<
        slot::Occupied<'a, flow::raw::Receiver<'d, Self, I, R, admit::Open, A, N>>,
        Self::InitError,
    > {
        let credit = A::default();
        let pointer = output.get_mut().as_mut_ptr();
        // SAFETY: this vacancy owns the whole receiver; the decoder is one disjoint field.
        let codec = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer).source).cast::<MaybeUninit<Self::Open<I, R>>>(),
            )
        };
        let codec = Self::try_feed(id, codec)?;
        // SAFETY: the initialized decoder and these vacant fields are disjoint.
        unsafe {
            flow::raw::Receiver::write_tail(pointer, track, scan, credit);
        }
        drop(codec.into_uninit());
        // SAFETY: every field is initialized in this original final destination.
        Ok(unsafe { output.assume_init() })
    }
    fn buffered<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self>,
        context: Id<'d>,
        source: Option<segments::raw::Data<'d, I, R>>,
        _: &mut [AsciiU64; 0],
    ) -> Result<slot::Occupied<'a, Self>, Self::InitError> {
        Self::try_scoped(source, context, output)
    }
    fn seed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        context: Id<'d>,
        source: Option<segments::raw::Data<'d, I, R>>,
        _: &mut [AsciiU64; 0],
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, BranchError<Self::InitError, Self::JoinError>>
    {
        let mut owner = match Self::try_feed(context, output) {
            Ok(owner) => owner,
            Err(error) => {
                drop(source);
                return Err(BranchError::First(error));
            }
        };
        if let Err(rejected) = owner.get_mut().try_push(source) {
            let (source, error) = rejected.into_parts();
            drop(source);
            drop(owner);
            return Err(BranchError::Second(error));
        }
        Ok(owner)
    }
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        mut output: slot::raw::Vacant<'a, Self>,
    ) -> slot::Occupied<'a, Self> {
        const {
            assert!(size_of::<Self::Open<I, R>>() == size_of::<Self>());
            assert!(align_of::<Self::Open<I, R>>() == align_of::<Self>());
        }
        // SAFETY: the decoder's equal layouts retain their initialized phase in this one vacancy.
        let owner = unsafe {
            slot::raw::Vacant::new(
                &mut *output
                    .get_mut()
                    .as_mut_ptr()
                    .cast::<MaybeUninit<Self::Open<I, R>>>(),
            )
            .assume_init()
        };
        let owner = Self::close(owner);
        drop(owner.into_uninit());
        // SAFETY: closing the decoder preserves every initialized field of this final layout.
        unsafe { output.assume_init() }
    }

    fn poll_open<I: Copy, R: Copy, B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<
            &mut flow::raw::Receiver<'d, Self, I, R, admit::Open, credit::Amount, B>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<(), Self::Error>> {
        let receiver = loan.value;
        let progress = match receiver.source.poll(budget, ControlFlow::Continue(())) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(ControlFlow::Continue(()))) => Poll::Ready(Ok(())),
            Poll::Ready(Ok(ControlFlow::Break((never, _)))) => match never {},
        };
        receiver.release::<Infallible, (), _, _>(ledger, event);
        progress
    }
    fn step_closed<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<
            &mut flow::raw::Receiver<'d, Self, I, R, admit::Finished, credit::Amount>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let receiver = loan.value;
        let progress = <Self as Codec<'d>>::poll_closed::<I, R>(
            &mut receiver.source,
            budget,
            receiver.account.parts(),
        );
        receiver.release::<(), Infallible, _, _>(ledger, event);
        progress
    }
    fn poll_closed<I: Copy, R: Copy>(
        state: &mut Self::Finished<I, R>,
        budget: NonZero<usize>,
        _: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        match state.poll(budget, ControlFlow::Break(())) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(ControlFlow::Break(((), part)))) => Poll::Ready(Ok(part)),
            Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
        }
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, flow::raw::Receiver<'d, Self, I, R, admit::Finished, A>>,
        part: T,
    ) -> T {
        drop(owner);
        part
    }
    fn push(
        state: &mut segment::Decoder<'d, T, Id<'d>, Infallible, ()>,
        _: &mut [AsciiU64; 0],
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, segment::PushError>> {
        state.try_push(source)
    }
    unsafe fn flush<B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        loan: &mut credit::raw::Loan<
            &mut flow::raw::Receiver<'d, Self, (), (), admit::Open, credit::Amount, B>,
            O,
        >,
        pages: &mut flow::raw::Pages<'d, Segmented, ()>,
        ranges: &mut ingress::Ranges,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), BranchError<ingress::Error, PushError<(), segment::PushError>>> {
        use BranchError::{First, Second};

        let Some(mut page) = pages.staging.take() else {
            return flow::raw::Ingress::push_to(pages, loan, ledger, event, rmax, cmax)
                .map_err(|error| Second(error.discard()));
        };
        let len = page.len();
        let single;
        let selected: &[(u16, u16)] = match ranges {
            Ranges::Inline { end, .. } => {
                single = [(0, end.unwrap_or(len as u16))];
                &single
            }
            Ranges::Heap(selected) => selected,
        };
        // SAFETY: the completed parser issued these positive, in-bounds ranges
        // over its unchanged nonempty page, with their exact logical sum.
        let selected = unsafe { hold::raw::Set::from_parts(&mut page, selected, len) };
        // SAFETY: the same EOF staging proof establishes a nonempty Set.
        // Header/total failure leaves the completed segments::raw::Data in its original flow::raw::Pages.
        let input = unsafe {
            segments::raw::Data::try_page::<_, ingress::Error>(&mut pages.retained, selected)
        }
        .map_err(First)?;

        let flow::raw::Receiver {
            length: track,
            account: credit,
            source: codec,
            ..
        } = loan.value;
        let (len, count, _) = input.as_parts().1;
        let next = track
            .try_advance(len.get())
            .map_err(|error| Second(PushError::Body(error)))?;
        let change = credit
            .reserve(
                ledger.amount(),
                credit::Amount::new(len.get(), segments::Count::new(count.get())),
                rmax,
                cmax,
            )
            .map_err(|error| Second(PushError::Body(body::Error::Credit(error))))?;
        credit::Amount::from(change).reserved(event);
        codec
            .try_page(input)
            .map_err(|rejected| Second(PushError::Codec(rejected).discard()))?;
        next.commit();
        ranges.clear();
        Ok(())
    }
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut segment::Decoder<'d, T, Id<'d>, Infallible, ()>,
        _: &mut [AsciiU64; 0],
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, segment::PushError>>
    {
        state.try_push(source)
    }
}
