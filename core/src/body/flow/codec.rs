use crate::body::{
    self, AsciiU64, Seal, Segmented, admit,
    credit::{self, Balance, Parts},
    flow::{self, PushError},
    ingress,
};
use crate::{
    json::{parsing, segment},
    request::Id,
};
use core::{
    borrow::Borrow, convert::Infallible, fmt::Debug, num::NonZero, ops::ControlFlow, task::Poll,
};
use dope_core::BranchError;
use o3::{
    alloc,
    buffer::{resident, segments, storage},
    mem,
};
use segments::assembly;

pub trait Codec<'d>: Seal + Sized {
    type Buffer: flow::Buffer<'d>;
    type Open<I: Copy, R: Copy>;
    type Finished<I: Copy, R: Copy>: From<Self::Open<I, R>>;
    type Output<I: Copy, R: Copy>;
    type Part;
    type Error: flow::Failure;
    type PushError: flow::Failure;
    type JoinError: flow::Failure;
    type InitError: flow::Failure;
    type SeedError: Debug + Into<BranchError<Self::InitError, Self::JoinError>>;
    fn empty<I: Copy, R: Copy>(
        context: Id<'d>,
        empty: admit::Empty,
    ) -> flow::Receiver<'d, Self, I, R, admit::Finished>;
    fn open_scan<I: Copy, R: Copy, A: Default, B: admit::Extent>(
        context: Id<'d>,
        scan: <Self::Buffer as flow::Buffer<'d>>::Scan,
        length: admit::Track<admit::Open, B>,
    ) -> flow::Receiver<'d, Self, I, R, admit::Open, A, B>;
    fn try_load<I: Copy, R: Copy, A>(
        context: Id<'d>,
        body: flow::Receiver<'d, Self::Buffer, I, R, admit::Buffered, A>,
    ) -> Result<flow::Closed<'d, Self, I, R, A>, Self::InitError>;
    fn seed<I: Copy, R: Copy>(
        context: Id<'d>,
        source: <Self::Buffer as flow::Buffer<'d>>::Storage<I, R>,
    ) -> Result<Self::Open<I, R>, Self::SeedError>;
    fn poll_open<I: Copy, R: Copy, B: admit::Extent, O: credit::Domain, E: credit::Evidence>(
        _: flow::Loan<'_, 'd, Self, I, R, admit::Open, O, B>,
        _: &mut credit::Ledger<'_, O>,
        _: &mut E,
        _: NonZero<usize>,
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn step_closed<I: Copy, R: Copy, O: credit::Domain, E: credit::Evidence>(
        loan: flow::Loan<'_, 'd, Self, I, R, admit::Finished, O>,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>>;
    fn poll_closed<I: Copy, R: Copy>(
        state: &mut Self::Finished<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>>;
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: impl Borrow<flow::Closed<'d, Self, I, R, A>> + Into<flow::Closed<'d, Self, I, R, A>>,
        part: Self::Part,
    ) -> Self::Output<I, R>;
    fn push(
        state: &mut Self::Open<(), ()>,
        scan: &mut <Self::Buffer as flow::Buffer<'d>>::Scan,
        source: flow::Segments<'d>,
    ) -> flow::Transition<(), flow::Segments<'d>, Self::PushError>;
    fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Open<I, Infallible>,
        scan: &mut <Self::Buffer as flow::Buffer<'d>>::Scan,
        source: flow::Segments<'d, I, Infallible>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> flow::Transition<(), flow::Segments<'d, I, Infallible>, Self::JoinError>;
    fn flush<B: admit::Extent, O: credit::Domain, E: credit::Evidence>(
        loan: &mut flow::Loan<'_, 'd, Self, (), (), admit::Open, O, B>,
        pages: &mut <Self::Buffer as flow::Buffer<'d>>::Ingress,
        ranges: &mut ingress::Ranges,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: <O::Total as credit::Balance>::Ceiling,
    ) -> Result<(), BranchError<ingress::Error, PushError<(), Self::PushError>>> {
        use dope_core::BranchError::{First, Second};
        flow::Ingress::flush(pages, ranges).map_err(First)?;
        flow::Ingress::push_to(pages, loan, ledger, event, rmax, cmax)
            .map_err(|error| Second(error.discard()))
    }
}

impl<'d, B: flow::Buffer<'d>> Codec<'d> for B {
    type Buffer = Self;
    type Open<I: Copy, R: Copy> = B::Storage<I, R>;
    type Finished<I: Copy, R: Copy> = B::Closed<I, R>;
    type Output<I: Copy, R: Copy> = <Self as flow::Buffer<'d>>::Output<I, R>;
    type Part = <Self as flow::Buffer<'d>>::Part;
    type Error = <Self as flow::Buffer<'d>>::Error;
    type PushError = assembly::Error;
    type JoinError = <Self as flow::Buffer<'d>>::JoinError;
    type InitError = Infallible;
    type SeedError = Infallible;
    fn empty<I: Copy, R: Copy>(
        _: Id<'d>,
        _: admit::Empty,
    ) -> flow::Receiver<'d, Self, I, R, admit::Finished> {
        flow::Receiver {
            source: B::Storage::<I, R>::default().into(),
            length: body::Len(0),
            scan: B::Scan::default(),
            account: B::Credit::default(),
        }
    }
    fn open_scan<I: Copy, R: Copy, A: Default, L: admit::Extent>(
        _: Id<'d>,
        scan: B::Scan,
        length: admit::Track<admit::Open, L>,
    ) -> flow::Receiver<'d, Self, I, R, admit::Open, A, L> {
        flow::Receiver::from((scan, length))
    }
    fn try_load<I: Copy, R: Copy, A>(
        _: Id<'d>,
        body: flow::Receiver<'d, B, I, R, admit::Buffered, A>,
    ) -> Result<flow::Closed<'d, Self, I, R, A>, Infallible> {
        Ok(flow::Receiver {
            source: body.source.into(),
            scan: body.scan,
            length: body.length,
            account: body.account,
        })
    }
    fn seed<I: Copy, R: Copy>(
        _: Id<'d>,
        source: B::Storage<I, R>,
    ) -> Result<Self::Open<I, R>, Infallible> {
        Ok(source)
    }
    fn step_closed<I: Copy, R: Copy, O: credit::Domain, E: credit::Evidence>(
        loan: flow::Loan<'_, 'd, Self, I, R, admit::Finished, O>,
        _: &mut credit::Ledger<'_, O>,
        _: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<<Self as Codec<'d>>::Part, <Self as Codec<'d>>::Error>> {
        let flow::Receiver {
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
        owner: impl Borrow<flow::Closed<'d, Self, I, R, A>> + Into<flow::Closed<'d, Self, I, R, A>>,
        part: <Self as Codec<'d>>::Part,
    ) -> <Self as Codec<'d>>::Output<I, R> {
        <Self as flow::Buffer<'d>>::finish::<I, R, A>(owner, part)
    }
    fn push(
        state: &mut Self::Open<(), ()>,
        scan: &mut B::Scan,
        source: flow::Segments<'d>,
    ) -> flow::Transition<(), flow::Segments<'d>, Self::PushError> {
        <Self as flow::Buffer<'d>>::push(state, scan, source)
    }
    fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Open<I, Infallible>,
        scan: &mut B::Scan,
        source: flow::Segments<'d, I, Infallible>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> flow::Transition<(), flow::Segments<'d, I, Infallible>, <Self as Codec<'d>>::JoinError>
    {
        <Self as flow::Buffer<'d>>::join(state, scan, source, root)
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

    fn empty<I: Copy, R: Copy>(
        context: Id<'d>,
        _: admit::Empty,
    ) -> flow::Receiver<'d, Self, I, R, admit::Finished> {
        flow::Receiver {
            source: segment::Decoder::open(context).into(),
            length: body::Len(0),
            scan: [],
            account: credit::Amount::default(),
        }
    }
    fn open_scan<I: Copy, R: Copy, A: Default, B: admit::Extent>(
        context: Id<'d>,
        scan: [AsciiU64; 0],
        length: admit::Track<admit::Open, B>,
    ) -> flow::Receiver<'d, Self, I, R, admit::Open, A, B> {
        flow::Receiver {
            source: segment::Decoder::open(context),
            scan,
            length,
            account: A::default(),
        }
    }
    fn try_load<I: Copy, R: Copy, A>(
        context: Id<'d>,
        body: flow::Receiver<'d, Segmented, I, R, admit::Buffered, A>,
    ) -> Result<flow::Closed<'d, Self, I, R, A>, Self::InitError> {
        Ok(flow::Receiver {
            source: Self::try_load(body.source, context)?,
            scan: body.scan,
            length: body.length,
            account: body.account,
        })
    }
    fn seed<I: Copy, R: Copy>(
        context: Id<'d>,
        source: flow::Segments<'d, I, R>,
    ) -> Result<Self::Open<I, R>, Self::SeedError> {
        segment::Decoder::try_load(source, context)
            .map_err(|error| BranchError::Second(segment::PushError::Allocation(error)))
    }

    fn poll_open<I: Copy, R: Copy, B: admit::Extent, O: credit::Domain, E: credit::Evidence>(
        loan: flow::Loan<'_, 'd, Self, I, R, admit::Open, O, B>,
        ledger: &mut credit::Ledger<'_, O>,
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
    fn step_closed<I: Copy, R: Copy, O: credit::Domain, E: credit::Evidence>(
        loan: flow::Loan<'_, 'd, Self, I, R, admit::Finished, O>,
        ledger: &mut credit::Ledger<'_, O>,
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
        owner: impl Borrow<flow::Closed<'d, Self, I, R, A>> + Into<flow::Closed<'d, Self, I, R, A>>,
        part: T,
    ) -> T {
        drop(owner);
        part
    }
    fn push(
        state: &mut segment::Decoder<'d, T, Id<'d>, Infallible, ()>,
        _: &mut [AsciiU64; 0],
        source: flow::Segments<'d>,
    ) -> flow::Transition<(), flow::Segments<'d>, segment::PushError> {
        state.try_push(source)
    }
    fn flush<B: admit::Extent, O: credit::Domain, E: credit::Evidence>(
        loan: &mut flow::Loan<'_, 'd, Self, (), (), admit::Open, O, B>,
        pages: &mut flow::Pages<'d, Segmented, segments::raw::Partition>,
        ranges: &mut ingress::Ranges,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: <O::Total as credit::Balance>::Ceiling,
    ) -> Result<(), BranchError<ingress::Error, PushError<(), segment::PushError>>> {
        use BranchError::{First, Second};

        let Some(mut page) = pages.staging.take() else {
            return flow::Ingress::push_to(pages, loan, ledger, event, rmax, cmax)
                .map_err(|error| Second(error.discard()));
        };
        let mut single = [(0, 0)];
        let selected = pages
            .page_parts
            .try_bind(&mut page, &mut single)
            .map_err(ingress::Error::Ranges)
            .map_err(First)?;
        let input =
            segments::raw::Data::try_page::<_, ingress::Error>(&mut pages.retained, selected)
                .map_err(First)?;

        let flow::Receiver {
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
        pages.page_parts.clear(&mut ranges.0);
        Ok(())
    }
    fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut segment::Decoder<'d, T, Id<'d>, Infallible, ()>,
        _: &mut [AsciiU64; 0],
        source: flow::Segments<'d, I, Infallible>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> flow::Transition<(), flow::Segments<'d, I, Infallible>, segment::PushError> {
        state.try_push(source)
    }
}
