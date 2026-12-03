use crate::{
    body::{
        self, AsciiU64, Contiguous, Intake, Page, Seal, Segmented, admit, credit,
        credit::Balance,
        flow::PushError,
        ingress::{self, Error, PAGE, PAGE_BYTES, Ranges, Shape},
    },
    route::Reject,
};
use assembly::total;
use core::{
    borrow::BorrowMut,
    convert::Infallible,
    fmt::Debug,
    marker::PhantomData,
    mem::{MaybeUninit, align_of, offset_of, size_of, take},
    num::NonZero,
    ops::{ControlFlow, Deref},
    ptr,
    task::Poll,
};
use dope_core::BranchError;
use o3::{
    alloc,
    buffer::{self, hold, resident, segments, storage, write::SpareExt as _},
    mem::{self, Rejected, slot},
};
use sark_http::{field::text, h1::chunk::Boundary, payload::owned, request::Id};
use sark_json::{parsing, segment};
use segments::assembly;
use storage::AllocError;

fn reject_assembly(error: &assembly::Error) -> Reject {
    use assembly::Error;
    match error {
        Error::Metadata(alloc::Error::Exhausted)
        | Error::Nodes {
            allocation: alloc::Error::Exhausted,
            ..
        }
        | Error::Descriptors {
            allocation: alloc::Error::Exhausted,
            ..
        } => Reject::Unavailable,
        Error::Metadata(alloc::Error::Overflow)
        | Error::Nodes {
            allocation: alloc::Error::Overflow,
            ..
        }
        | Error::Descriptors {
            allocation: alloc::Error::Overflow,
            ..
        }
        | Error::Total(_) => Reject::Internal,
    }
}

fn reject_segments(error: &segments::Error) -> Reject {
    match error {
        segments::Error::SegmentCapacity(_)
        | segments::Error::ChainCapacity(_)
        | segments::Error::Retain(_) => Reject::PayloadTooLarge,
        segments::Error::Count(_)
        | segments::Error::Logical(_)
        | segments::Error::Resident(_)
        | segments::Error::Boundary(_) => Reject::Internal,
    }
}

fn scan_ascii<I: Copy, R: Copy>(
    scan: &mut [AsciiU64; 1],
    source: Option<segments::raw::Data<'_, I, R>>,
) {
    if let Some(source) = source {
        for bytes in &source {
            <AsciiU64 as Buffer<'_>>::scan(scan, bytes);
        }
    }
}

impl<'d> Buffer<'d> for () {
    type Storage<I: Copy, R: Copy> = ();
    type Closed<I: Copy, R: Copy> = ();
    type Output<I: Copy, R: Copy> = body::Len;
    type Completed<'a, I: Copy + 'a, R: Copy + 'a>
        = body::Len
    where
        'd: 'a;
    type Credit = ();
    type Parts = ();
    type Scan = [AsciiU64; 0];
    type Part = ();
    type Error = Infallible;
    type JoinError = Infallible;
    const INTAKE: Intake = Intake::Discard;
    fn push(
        _: &mut (),
        _: &mut Self::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, assembly::Error>> {
        drop(source);
        Ok(())
    }
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        _: &mut (),
        _: &mut Self::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Infallible>> {
        drop(source);
        Ok(())
    }
    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (source, budget, parts);
        Poll::Ready(Ok(()))
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, Receiver<'d, Self, I, R, admit::Finished, A>>,
        _: (),
    ) -> body::Len {
        let len = owner.length;
        drop(owner);
        len
    }
    unsafe fn complete<'a, I: Copy + 'a, R: Copy + 'a, O>(
        owner: slot::Occupied<'a, O>,
        _source: *mut Self::Storage<I, R>,
        _scan: Self::Scan,
        _parts: &Self::Parts,
        len: usize,
    ) -> Result<Self::Completed<'a, I, R>, Rejected<slot::Occupied<'a, O>, Self::Error>>
    where
        'd: 'a,
    {
        drop(owner.into_uninit());
        Ok(body::Len(len))
    }
    fn reject(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_join(error: &Infallible) -> Reject {
        match *error {}
    }

    type Ready<'a> = body::Len;
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges> = body::Len;
    type FreshError = Infallible;

    fn fresh<'a>(_: &'a [u8], _: Self::Scan, len: usize) -> Self::Ready<'a> {
        body::Len(len)
    }
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        _: hold::raw::Set<'ranges, &'frame [u8], N>,
        _: Self::Scan,
        len: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Infallible>
    {
        Ok(ControlFlow::Continue(body::Len(len)))
    }
    type Ingress = ();
}

impl<'d> Buffer<'d> for AsciiU64 {
    type Storage<I: Copy, R: Copy> = ();
    type Closed<I: Copy, R: Copy> = ();
    type Output<I: Copy, R: Copy> = Result<u64, text::IntError>;
    type Completed<'a, I: Copy + 'a, R: Copy + 'a>
        = Result<u64, text::IntError>
    where
        'd: 'a;
    type Credit = ();
    type Parts = ();
    type Scan = [Self; 1];
    type Part = ();
    type Error = Infallible;
    type JoinError = Infallible;
    const INTAKE: Intake = Intake::Scan;
    fn push(
        _: &mut (),
        scan: &mut Self::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, assembly::Error>> {
        scan_ascii(scan, source);
        Ok(())
    }
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        _: &mut (),
        scan: &mut Self::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Infallible>> {
        scan_ascii(scan, source);
        Ok(())
    }
    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (source, budget, parts);
        Poll::Ready(Ok(()))
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, Receiver<'d, Self, I, R, admit::Finished, A>>,
        _: (),
    ) -> Result<u64, text::IntError> {
        let [scan] = owner.scan;
        drop(owner);
        scan.into()
    }
    unsafe fn complete<'a, I: Copy + 'a, R: Copy + 'a, O>(
        owner: slot::Occupied<'a, O>,
        _source: *mut Self::Storage<I, R>,
        [scan]: Self::Scan,
        _parts: &Self::Parts,
        _len: usize,
    ) -> Result<Self::Completed<'a, I, R>, Rejected<slot::Occupied<'a, O>, Self::Error>>
    where
        'd: 'a,
    {
        drop(owner.into_uninit());
        Ok(scan.into())
    }
    fn reject(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_join(error: &Infallible) -> Reject {
        match *error {}
    }

    type Ready<'a> = Result<u64, text::IntError>;
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges> = Result<u64, text::IntError>;
    type FreshError = Infallible;

    fn fresh<'a>(_: &'a [u8], [scan]: Self::Scan, _: usize) -> Self::Ready<'a> {
        scan.into()
    }
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        _: hold::raw::Set<'ranges, &'frame [u8], N>,
        [scan]: Self::Scan,
        _: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Infallible>
    {
        Ok(ControlFlow::Continue(scan.into()))
    }
    type Ingress = ();
}

impl<'d> Buffer<'d> for Segmented {
    type Storage<I: Copy, R: Copy> = Option<segments::raw::Data<'d, I, R>>;
    type Closed<I: Copy, R: Copy> = Option<segments::raw::Data<'d, I, R>>;
    type Output<I: Copy, R: Copy> = Option<segments::raw::Data<'d, I, R>>;
    type Completed<'a, I: Copy + 'a, R: Copy + 'a>
        = slot::Occupied<'a, Option<segments::raw::Data<'d, I, R>>>
    where
        'd: 'a;
    type Credit = credit::Amount;
    type Parts = ();
    type Scan = [AsciiU64; 0];
    type Part = ();
    type Error = Infallible;
    type JoinError = segments::Error;
    const INTAKE: Intake = Intake::Retain;
    fn from_source<I: Copy, R: Copy>(
        source: segments::raw::Data<'d, I, R>,
        _: &mut (),
    ) -> Option<segments::raw::Data<'d, I, R>> {
        Some(source)
    }
    fn retained<I: Copy, R: Copy>(
        state: &Option<segments::raw::Data<'d, I, R>>,
        _: usize,
        _: &(),
    ) -> credit::Amount {
        match state {
            Some(source) => credit::Amount::new(
                source.len().get(),
                segments::Count::new(source.count().get()),
            ),
            None => credit::Amount::default(),
        }
    }
    fn push(
        state: &mut Self::Storage<(), ()>,
        _: &mut Self::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, assembly::Error>> {
        extend(state, source)
    }
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Storage<I, Infallible>,
        _: &mut Self::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, segments::Error>> {
        unsafe { join(state, source, root) }
    }
    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (source, budget, parts);
        Poll::Ready(Ok(()))
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, Receiver<'d, Self, I, R, admit::Finished, A>>,
        _: (),
    ) -> Option<segments::raw::Data<'d, I, R>> {
        let mut owner = owner.into_uninit();
        // SAFETY: the sole source leaves this retired parent; its remaining fields are Copy.
        unsafe { ptr::read(ptr::addr_of!((*owner.get_mut().as_mut_ptr()).source)) }
    }
    unsafe fn complete<'a, I: Copy + 'a, R: Copy + 'a, O>(
        owner: slot::Occupied<'a, O>,
        source: *mut Self::Storage<I, R>,
        _scan: Self::Scan,
        _parts: &Self::Parts,
        _len: usize,
    ) -> Result<Self::Completed<'a, I, R>, Rejected<slot::Occupied<'a, O>, Self::Error>>
    where
        'd: 'a,
    {
        drop(owner.into_uninit());
        // SAFETY: source keeps the retired parent's original loan; the caller owns the other fields.
        Ok(unsafe { slot::raw::Vacant::new(&mut *source.cast::<MaybeUninit<_>>()).assume_init() })
    }
    fn reject(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_join(error: &segments::Error) -> Reject {
        reject_segments(error)
    }

    type Ready<'a> = &'a [u8];
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges> =
        hold::raw::Set<'ranges, &'frame [u8], N>;
    type FreshError = Infallible;

    fn fresh<'a>(source: &'a [u8], _: Self::Scan, _: usize) -> Self::Ready<'a> {
        source
    }
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        source: hold::raw::Set<'ranges, &'frame [u8], N>,
        _: Self::Scan,
        _: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Infallible>
    {
        Ok(ControlFlow::Continue(source))
    }
    type Ingress = Pages<'d, Self, ()>;
}

impl<'d> Buffer<'d> for Contiguous {
    type Storage<I: Copy, R: Copy> = Option<segments::raw::Data<'d, (), R>>;
    type Closed<I: Copy, R: Copy> = segments::raw::Normalize<'d, R>;
    type Output<I: Copy, R: Copy> = storage::Shared<resident::State<'d>>;
    type Completed<'a, I: Copy + 'a, R: Copy + 'a>
        = storage::Shared<resident::State<'d>>
    where
        'd: 'a;
    type Credit = credit::Amount;
    type Parts = segments::Count;
    type Scan = [AsciiU64; 0];
    type Part = storage::Shared<resident::State<'d>>;
    type Error = storage::AllocError;
    type JoinError = segments::Error;
    const INTAKE: Intake = Intake::Retain;
    fn parts(parts: &segments::Count) -> &segments::Count {
        parts
    }
    fn from_credit(amount: &credit::Amount) -> segments::Count {
        *credit::Balance::parts(amount)
    }
    fn add_parts(
        current: segments::Count,
        added: segments::Count,
    ) -> Result<segments::Count, assembly::Error> {
        current
            .checked_add(added)
            .ok_or(assembly::Error::Total(total::Error::Count(
                assembly::Overflow { current, added },
            )))
    }
    fn from_source<I: Copy, R: Copy>(
        source: segments::raw::Data<'d, I, R>,
        parts: &mut segments::Count,
    ) -> Option<segments::raw::Data<'d, (), R>> {
        *parts = segments::Count::new(source.count().get());
        Some(source.into_inline())
    }
    fn retained<I: Copy, R: Copy>(
        _: &Option<segments::raw::Data<'d, (), R>>,
        len: usize,
        parts: &segments::Count,
    ) -> credit::Amount {
        credit::Amount::new(len, *parts)
    }
    fn push(
        state: &mut Self::Storage<(), ()>,
        _: &mut Self::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, assembly::Error>> {
        extend(state, source)
    }
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Storage<I, Infallible>,
        _: &mut Self::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, segments::Error>> {
        unsafe { join(state, source, root) }
    }
    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        match source.try_step::<false>(budget, parts) {
            Ok(ControlFlow::Continue(())) => Poll::Pending,
            Ok(ControlFlow::Break(value)) => Poll::Ready(Ok(value)),
            Err(error) => Poll::Ready(Err(error)),
        }
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, Receiver<'d, Self, I, R, admit::Finished, A>>,
        part: storage::Shared<resident::State<'d>>,
    ) -> storage::Shared<resident::State<'d>> {
        drop(owner);
        part
    }
    unsafe fn complete<'a, I: Copy + 'a, R: Copy + 'a, O>(
        owner: slot::Occupied<'a, O>,
        source: *mut Self::Storage<I, R>,
        _scan: Self::Scan,
        parts: &Self::Parts,
        _len: usize,
    ) -> Result<Self::Completed<'a, I, R>, Rejected<slot::Occupied<'a, O>, Self::Error>>
    where
        'd: 'a,
    {
        let mut progress = segments::raw::Progress::Input;
        loop {
            // SAFETY: the unchanged parent owns this source until normalization returns.
            match unsafe { progress.try_step::<false>(&mut *source, NonZero::<usize>::MAX, parts) }
            {
                Ok(ControlFlow::Continue(())) => {}
                Ok(ControlFlow::Break(value)) => {
                    drop(owner.into_uninit());
                    // SAFETY: normalization completed this source; the caller retains other fields.
                    unsafe { ptr::drop_in_place(source) };
                    return Ok(value);
                }
                Err(error) => return Err(Rejected::new(owner, error)),
            }
        }
    }
    fn reject(error: &storage::AllocError) -> Reject {
        match error {
            AllocError::Capacity(_) => Reject::Internal,
            AllocError::Exhausted(_) => Reject::Unavailable,
            AllocError::Budget(error) => match *error {},
        }
    }
    fn reject_join(error: &segments::Error) -> Reject {
        reject_segments(error)
    }

    type Ready<'a> = &'a [u8];
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges> = &'frame [u8];
    type FreshError = owned::Error;

    fn fresh<'a>(source: &'a [u8], _: Self::Scan, _: usize) -> Self::Ready<'a> {
        source
    }
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        source: hold::raw::Set<'ranges, &'frame [u8], N>,
        _: Self::Scan,
        _: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, owned::Error>
    {
        source
            .try_slice()
            .map_err(storage::BuildError::from)
            .map_err(owned::Error::Build)
    }
    type Ingress = Pages<'d, Self, u16>;
}

fn extend<'d>(
    state: &mut Option<segments::raw::Data<'d>>,
    source: Option<segments::raw::Data<'d>>,
) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, assembly::Error>> {
    match source {
        Some(source) => segments::raw::Data::try_extend(state, source).map_err(|rejected| {
            let (source, error) = rejected.into_parts();
            Rejected::new(Some(source), error)
        }),
        None => Ok(()),
    }
}
unsafe fn join<'d, I: Copy, J: Copy + mem::raw::Convert<I>>(
    state: &mut Option<segments::raw::Data<'d, I, Infallible>>,
    source: Option<segments::raw::Data<'d, J, Infallible>>,
    root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
) -> Result<(), Rejected<Option<segments::raw::Data<'d, J, Infallible>>, segments::Error>> {
    match source {
        Some(source) => {
            unsafe { segments::raw::Data::try_join(state, source, root) }.map_err(|rejected| {
                let (source, error) = rejected.into_parts();
                Rejected::new(Some(source), error)
            })
        }
        None => Ok(()),
    }
}

impl<'d, B: Buffer<'d>> Codec<'d> for B {
    type Buffer = Self;
    type Open<I: Copy, R: Copy> = <Self as Buffer<'d>>::Storage<I, R>;
    type Finished<I: Copy, R: Copy> = <Self as Buffer<'d>>::Closed<I, R>;
    type Output<I: Copy, R: Copy> = <Self as Buffer<'d>>::Output<I, R>;
    type Part = <Self as Buffer<'d>>::Part;
    type Error = <Self as Buffer<'d>>::Error;
    type PushError = assembly::Error;
    type JoinError = <Self as Buffer<'d>>::JoinError;
    type InitError = Infallible;
    type SeedError = Infallible;
    fn start<'a, I: Copy, R: Copy, A: Default, N: admit::Extent>(
        output: slot::raw::Vacant<'a, Receiver<'d, Self, I, R, admit::Open, A, N>>,
        _: Id<'d>,
        scan: <Self as Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, N>,
    ) -> Result<slot::Occupied<'a, Receiver<'d, Self, I, R, admit::Open, A, N>>, Infallible> {
        Ok(Receiver::start(output, scan, track))
    }
    fn buffered<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
        _: Id<'d>,
        source: <Self as Buffer<'d>>::Storage<I, R>,
        _: &mut <Self as Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Finished<I, R>>, Infallible> {
        Ok(output.insert(source.into()))
    }
    fn seed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        _: Id<'d>,
        source: <Self as Buffer<'d>>::Storage<I, R>,
        _: &mut <Self as Buffer<'d>>::Scan,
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
            &mut Receiver<'d, Self, I, R, admit::Open, <Self as Buffer<'d>>::Credit, N>,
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
            &mut Receiver<'d, Self, I, R, admit::Finished, <Self as Buffer<'d>>::Credit>,
            O,
        >,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<<Self as Codec<'d>>::Part, <Self as Codec<'d>>::Error>> {
        let Receiver {
            source, account, ..
        } = loan.value;
        <Self as Buffer<'d>>::poll::<I, R>(source, budget, account.parts())
    }
    fn poll_closed<I: Copy, R: Copy>(
        state: &mut Self::Finished<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<<Self as Codec<'d>>::Part, <Self as Codec<'d>>::Error>> {
        <Self as Buffer<'d>>::poll::<I, R>(state, budget, parts)
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, Receiver<'d, Self, I, R, admit::Finished, A>>,
        part: <Self as Codec<'d>>::Part,
    ) -> <Self as Codec<'d>>::Output<I, R> {
        <Self as Buffer<'d>>::finish::<I, R, A>(owner, part)
    }
    fn push(
        state: &mut Self::Open<(), ()>,
        scan: &mut <Self as Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, Self::PushError>> {
        <Self as Buffer<'d>>::push(state, scan, source)
    }
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Open<I, Infallible>,
        scan: &mut <Self as Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<
        (),
        Rejected<Option<segments::raw::Data<'d, I, Infallible>>, <Self as Codec<'d>>::JoinError>,
    > {
        unsafe { <Self as Buffer<'d>>::join(state, scan, source, root) }
    }
    fn reject(error: &<Self as Codec<'d>>::Error) -> Reject {
        <Self as Buffer<'d>>::reject(error)
    }
    fn reject_init(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_push(error: &Self::PushError) -> Reject {
        reject_assembly(error)
    }
    fn reject_join(error: &<Self as Codec<'d>>::JoinError) -> Reject {
        <Self as Buffer<'d>>::reject_join(error)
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
    type InitError = segment::Create;
    type SeedError = BranchError<Self::InitError, Self::JoinError>;

    fn start<'a, I: Copy, R: Copy, A: Default, N: admit::Extent>(
        mut output: slot::raw::Vacant<'a, Receiver<'d, Self, I, R, admit::Open, A, N>>,
        id: Id<'d>,
        scan: <Self::Buffer as Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, N>,
    ) -> Result<slot::Occupied<'a, Receiver<'d, Self, I, R, admit::Open, A, N>>, Self::InitError>
    {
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
            ptr::addr_of_mut!((*pointer).length).write(track);
            ptr::addr_of_mut!((*pointer).account).write(credit);
            ptr::addr_of_mut!((*pointer).scan).write(scan);
            ptr::addr_of_mut!((*pointer).marker).write(PhantomData);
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
        loan: credit::raw::Loan<&mut Receiver<'d, Self, I, R, admit::Open, credit::Amount, B>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<(), Self::Error>> {
        let Receiver {
            source, account, ..
        } = loan.value;
        let progress = match source.poll(budget, ControlFlow::Continue(())) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(ControlFlow::Continue(()))) => Poll::Ready(Ok(())),
            Poll::Ready(Ok(ControlFlow::Break((never, _)))) => match never {},
        };
        let bytes = source.take_bytes();
        let chunks = source.take_chunks();
        let amount = Balance::retire(account, ledger.amount(), credit::Amount::new(bytes, chunks));
        amount.released(event, credit::Disposition::Discarded);
        progress
    }
    fn step_closed<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<&mut Receiver<'d, Self, I, R, admit::Finished, credit::Amount>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let Receiver {
            source, account, ..
        } = loan.value;
        let progress = <Self as Codec<'d>>::poll_closed::<I, R>(source, budget, account.parts());
        let bytes = source.take_bytes();
        let chunks = source.take_chunks();
        let amount = Balance::retire(account, ledger.amount(), credit::Amount::new(bytes, chunks));
        amount.released(event, credit::Disposition::Discarded);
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
        owner: slot::Occupied<'_, Receiver<'d, Self, I, R, admit::Finished, A>>,
        part: T,
    ) -> T {
        drop(owner);
        part
    }
    fn reject(error: &Self::Error) -> Reject {
        use parsing::Error::{Missing, Parse};
        use sark_json::{Error, Storage};
        match error {
            Missing(_) => Reject::BadRequest,
            Parse(Error::Invalid | Error::Depth | Error::Token(_)) => Reject::BadRequest,
            Parse(
                Error::Storage(Storage::Exhausted(_))
                | Error::Allocation(alloc::Error::Exhausted)
                | Error::Exhausted(_)
                | Error::Retain(_),
            ) => Reject::Unavailable,
            Parse(
                Error::Storage(Storage::Capacity(_))
                | Error::Allocation(alloc::Error::Overflow)
                | Error::InputLength { .. }
                | Error::InputSegments { .. }
                | Error::OutputLength(_),
            ) => Reject::Internal,
        }
    }
    fn reject_init(error: &Self::InitError) -> Reject {
        use segment::Create;
        match error {
            Create::Exhausted => Reject::Unavailable,
            Create::Overflow => Reject::Internal,
        }
    }
    fn reject_push(error: &Self::PushError) -> Reject {
        use segment::PushError;
        match error {
            PushError::Complete | PushError::Length { .. } | PushError::Segments { .. } => {
                Reject::BadRequest
            }
            PushError::Allocation(alloc::Error::Exhausted) => Reject::Unavailable,
            PushError::Allocation(alloc::Error::Overflow) => Reject::Internal,
        }
    }
    fn reject_join(error: &Self::JoinError) -> Reject {
        <Self as Codec<'d>>::reject_push(error)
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
            &mut Receiver<'d, Self, (), (), admit::Open, credit::Amount, B>,
            O,
        >,
        pages: &mut Pages<'d, Segmented, ()>,
        ranges: &mut ingress::Ranges,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), BranchError<ingress::Error, PushError<(), segment::PushError>>> {
        use BranchError::{First, Second};
        use credit::Balance;

        let Some(mut page) = pages.staging.take() else {
            return Ingress::push_to(pages, loan, ledger, event, rmax, cmax)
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
        // Header/total failure leaves the completed segments::raw::Data in its original Pages.
        let input = unsafe {
            segments::raw::Data::try_page::<_, ingress::Error>(&mut pages.retained, selected)
        }
        .map_err(First)?;

        let Receiver {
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
            .try_push_page(input)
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

impl<'d, I: Copy, R: Copy, C: Codec<'d>, A> Receiver<'d, C, I, R, admit::Finished, A> {
    pub fn buffered<'a>(
        mut output: slot::raw::Vacant<'a, Self>,
        context: Id<'d>,
        body: Receiver<'d, C::Buffer, I, R, admit::Buffered, A>,
    ) -> Result<slot::Occupied<'a, Self>, C::InitError> {
        let Receiver {
            source,
            length: track,
            mut scan,
            account: credit,
            ..
        } = body;
        let pointer = output.get_mut().as_mut_ptr();
        // SAFETY: the selected root retains the full final receiver vacancy.
        let codec = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer).source).cast::<MaybeUninit<C::Finished<I, R>>>(),
            )
        };
        let codec = C::buffered::<I, R>(codec, context, source, &mut scan)?;
        // SAFETY: initialized codec and these vacant fields are disjoint.
        unsafe {
            ptr::addr_of_mut!((*pointer).length).write(track);
            ptr::addr_of_mut!((*pointer).account).write(credit);
            ptr::addr_of_mut!((*pointer).scan).write(scan);
            ptr::addr_of_mut!((*pointer).marker).write(PhantomData);
        }
        drop(codec.into_uninit());
        // SAFETY: all fields are initialized in this original final destination.
        Ok(unsafe { output.assume_init() })
    }
}

impl<'d, I: Copy, R: Copy, C: Buffer<'d>, A: Copy, B: admit::Extent>
    Receiver<'d, C, I, R, admit::Open, A, B>
{
    /// # Safety
    /// Pointer comes from the original backing for both layouts, with no active body loan or
    /// parent destructor. The caller retains its Origin and publishes the successor only on Ok.
    pub unsafe fn into_body_at(pointer: *mut Self) -> Result<(), body::Error> {
        const {
            assert!(size_of::<Receiver<'d, C, I, R, admit::Buffered, A>>() <= size_of::<Self>());
            assert!(align_of::<Receiver<'d, C, I, R, admit::Buffered, A>>() <= align_of::<Self>());
            assert!(
                offset_of!(Self, source)
                    == offset_of!(Receiver<'d, C, I, R, admit::Buffered, A>, source)
            );
            assert!(
                offset_of!(Self, scan)
                    == offset_of!(Receiver<'d, C, I, R, admit::Buffered, A>, scan)
            );
        }
        // SAFETY: this is the sole initialized Open body in the original backing.
        let length = unsafe { &(*pointer).length };
        length.try_check()?;
        let len = length.len();
        // SAFETY: the Copy account leaves the overlapping tail before the shorter layout is written.
        let account = unsafe { ptr::read(ptr::addr_of!((*pointer).account)) };
        let output = pointer.cast::<Receiver<'d, C, I, R, admit::Buffered, A>>();
        // SAFETY: source and scan keep their addresses; only the admitted disjoint tail changes.
        unsafe {
            ptr::addr_of_mut!((*output).length).write(body::Len(len));
            ptr::addr_of_mut!((*output).account).write(account);
            ptr::addr_of_mut!((*output).marker).write(PhantomData);
        }
        Ok(())
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>, B: admit::Extent>
    Receiver<'d, C, I, R, admit::Open, <C::Buffer as Buffer<'d>>::Credit, B>
{
    /// # Safety
    /// Both offsets select admitted layouts in this whole backing. The source is the sole
    /// initialized buffer body; other live fields are disjoint from the complete destination.
    pub unsafe fn seed_at<T, O: credit::Origin>(
        loan: &mut credit::raw::Loan<slot::raw::Vacant<'_, T>, O>,
        previous: usize,
        output: usize,
        context: Id<'d>,
    ) -> Result<(), (credit::Release<O>, C::SeedError)> {
        let base = loan.value.get_mut().as_mut_ptr().cast::<u8>();
        // SAFETY: the original root admits both field ranges, including the full target codec.
        let pointer = unsafe {
            base.add(previous).cast::<Receiver<
                'd,
                C::Buffer,
                I,
                R,
                admit::Open,
                <C::Buffer as Buffer<'d>>::Credit,
                B,
            >>()
        };
        let target = unsafe { base.add(output).cast::<Self>() };
        // SAFETY: the retired source owns these fields; all leave before the target is borrowed.
        let (source, mut scan, credit, length) = unsafe {
            (
                ptr::read(ptr::addr_of!((*pointer).source)),
                ptr::read(ptr::addr_of!((*pointer).scan)),
                ptr::read(ptr::addr_of!((*pointer).account)),
                ptr::read(ptr::addr_of!((*pointer).length)),
            )
        };
        // SAFETY: only the original backing issues this final codec vacancy.
        let vacant = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*target).source).cast::<MaybeUninit<C::Open<I, R>>>(),
            )
        };
        let codec = match C::seed::<I, R>(vacant, context, source, &mut scan) {
            Ok(codec) => codec,
            Err(error) => {
                return Err((credit::Release::new(credit.into(), loan.origin), error));
            }
        };
        drop(codec.into_uninit());
        // SAFETY: the codec is initialized; these saved Copy fields occupy its disjoint tail.
        unsafe {
            ptr::addr_of_mut!((*target).account).write(credit);
            ptr::addr_of_mut!((*target).scan).write(scan);
            ptr::addr_of_mut!((*target).length).write(length);
            ptr::addr_of_mut!((*target).marker).write(PhantomData);
        }
        Ok(())
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>> Receiver<'d, C, I, R, admit::Finished> {
    /// # Safety
    /// Both offsets select admitted layouts in this whole backing. The source is the sole
    /// initialized Buffered body; other live fields are disjoint from both codec phase layouts.
    pub unsafe fn seed_at<T, O: credit::Origin>(
        loan: &mut credit::raw::Loan<slot::raw::Vacant<'_, T>, O>,
        previous: usize,
        output: usize,
        context: Id<'d>,
    ) -> Result<(), (credit::Release<O>, C::SeedError)> {
        let base = loan.value.get_mut().as_mut_ptr().cast::<u8>();
        // SAFETY: both complete layouts were admitted by this original backing owner.
        let pointer = unsafe {
            base.add(previous)
                .cast::<Receiver<'d, C::Buffer, I, R, admit::Buffered>>()
        };
        let target = unsafe { base.add(output).cast::<Self>() };
        // SAFETY: all owned source fields leave before the target is borrowed or written.
        let (source, mut scan, credit, length) = unsafe {
            (
                ptr::read(ptr::addr_of!((*pointer).source)),
                ptr::read(ptr::addr_of!((*pointer).scan)),
                ptr::read(ptr::addr_of!((*pointer).account)),
                ptr::read(ptr::addr_of!((*pointer).length)),
            )
        };
        let field = unsafe { ptr::addr_of_mut!((*target).source) };
        // SAFETY: this original field has room for the open and finished codec layouts.
        let vacant =
            unsafe { slot::raw::Vacant::new(&mut *field.cast::<MaybeUninit<C::Open<I, R>>>()) };
        let codec = match C::seed::<I, R>(vacant, context, source, &mut scan) {
            Ok(codec) => codec,
            Err(error) => {
                return Err((credit::Release::new(credit.into(), loan.origin), error));
            }
        };
        drop(codec.into_uninit());
        // SAFETY: the open loan ended; this same backing alone issues the full final vacancy.
        let codec = unsafe { C::close_at::<I, R>(slot::raw::Vacant::new(&mut *field.cast())) };
        drop(codec.into_uninit());
        // SAFETY: the closed codec is initialized; saved Copy fields occupy its disjoint tail.
        unsafe {
            ptr::addr_of_mut!((*target).account).write(credit);
            ptr::addr_of_mut!((*target).scan).write(scan);
            ptr::addr_of_mut!((*target).length).write(length);
            ptr::addr_of_mut!((*target).marker).write(PhantomData);
        }
        Ok(())
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>, A: Copy, B: admit::Extent>
    Receiver<'d, C, I, R, admit::Open, A, B>
{
    /// # Safety
    /// Pointer comes from the original backing for both layouts, with no active body loan or
    /// parent destructor. The caller retains its Origin and publishes Finished only on Ok.
    pub unsafe fn close_at(pointer: *mut Self) -> Result<(), body::Error> {
        const {
            assert!(
                offset_of!(Self, source)
                    == offset_of!(Receiver<'d, C, I, R, admit::Finished, A>, source)
            );
        }
        // SAFETY: the old body remains initialized until all length checks pass.
        let length = unsafe { &(*pointer).length };
        length.try_check()?;
        let len = length.len();
        // SAFETY: these Copy fields leave the codec expansion region before it is borrowed.
        let (account, scan) = unsafe {
            (
                ptr::read(ptr::addr_of!((*pointer).account)),
                ptr::read(ptr::addr_of!((*pointer).scan)),
            )
        };
        let target = pointer.cast::<Receiver<'d, C, I, R, admit::Finished, A>>();
        // SAFETY: the original backing owns the initialized Open codec and its full successor.
        let codec = unsafe {
            C::close_at::<I, R>(slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*target).source).cast(),
            ))
        };
        drop(codec.into_uninit());
        // SAFETY: the codec occupies only its field; its saved tail is now initialized once.
        unsafe {
            ptr::addr_of_mut!((*target).length).write(body::Len(len));
            ptr::addr_of_mut!((*target).account).write(account);
            ptr::addr_of_mut!((*target).scan).write(scan);
            ptr::addr_of_mut!((*target).marker).write(PhantomData);
        }
        Ok(())
    }

    /// # Safety
    /// The same full-backing contract as close_at applies; len is the native completion total.
    pub unsafe fn close_exact(pointer: *mut Self, len: usize) -> Result<(), body::Error> {
        // SAFETY: the current body is initialized; an exact rejection retains that same state.
        unsafe { (*pointer).length.try_exact(len)? };
        // SAFETY: exact admission neither moves the body nor changes its backing authority.
        unsafe { Self::close_at(pointer) }
    }
}

pub trait Buffer<'d>: Seal + Sized {
    type Storage<I: Copy, R: Copy>: Default;
    type Closed<I: Copy, R: Copy>: From<Self::Storage<I, R>>;
    type Output<I: Copy, R: Copy>;
    type Completed<'a, I: Copy + 'a, R: Copy + 'a>: BorrowMut<Self::Output<I, R>>
        + Into<Self::Output<I, R>>
    where
        Self: 'a,
        'd: 'a;
    type Credit: credit::Balance;
    type Parts: Copy + Default;
    type Scan: AsMut<[AsciiU64]> + Copy + Default;
    type Part;
    type Error: Debug;
    type JoinError: Debug;
    type Ready<'a>;
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges>;
    type FreshError: Debug;
    type Ingress: Ingress<'d, Self>;

    const INTAKE: Intake;

    fn from_source<I: Copy, R: Copy>(
        source: segments::raw::Data<'d, I, R>,
        _: &mut Self::Parts,
    ) -> Self::Storage<I, R> {
        drop(source);
        Self::Storage::default()
    }
    fn parts(_: &Self::Parts) -> &segments::Count {
        &segments::Count::EMPTY
    }
    fn from_credit(_: &Self::Credit) -> Self::Parts {
        Self::Parts::default()
    }
    fn add_parts(current: Self::Parts, _: Self::Parts) -> Result<Self::Parts, assembly::Error> {
        Ok(current)
    }
    fn retained<I: Copy, R: Copy>(
        _: &Self::Storage<I, R>,
        _: usize,
        _: &Self::Parts,
    ) -> credit::Amount {
        credit::Amount::default()
    }
    fn scan(scan: &mut Self::Scan, bytes: &[u8]) {
        for scan in scan.as_mut() {
            scan.value = text::Ascii::new(bytes).extend_u64(scan.value);
        }
    }
    fn push(
        source: &mut Self::Storage<(), ()>,
        scan: &mut Self::Scan,
        added: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, assembly::Error>>;
    /// # Safety
    /// Source and destination belong to the supplied original native root.
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        source: &mut Self::Storage<I, Infallible>,
        scan: &mut Self::Scan,
        added: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Self::JoinError>>;

    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>>;
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, Receiver<'d, Self, I, R, admit::Finished, A>>,
        part: Self::Part,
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
    fn reject(error: &Self::Error) -> Reject;
    fn reject_join(error: &Self::JoinError) -> Reject;

    fn fresh<'a>(source: &'a [u8], scan: Self::Scan, len: usize) -> Self::Ready<'a>;
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        source: hold::raw::Set<'ranges, &'frame [u8], N>,
        scan: Self::Scan,
        len: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Self::FreshError>;
    fn empty_at<'a>(origin: &'a [u8]) -> Self::Ready<'a> {
        Self::fresh(&origin[..0], Self::Scan::default(), 0)
    }
}

pub trait Codec<'d>: Seal + Sized {
    type Buffer: Buffer<'d>;
    type Open<I: Copy, R: Copy>;
    type Finished<I: Copy, R: Copy>;
    type Output<I: Copy, R: Copy>;
    type Part;
    type Error: Debug;
    type PushError: Debug;
    type JoinError: Debug;
    type InitError: Debug;
    type SeedError: Debug;
    fn start<'a, I: Copy, R: Copy, A: Default, B: admit::Extent>(
        output: slot::raw::Vacant<'a, Receiver<'d, Self, I, R, admit::Open, A, B>>,
        id: Id<'d>,
        scan: <Self::Buffer as Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, B>,
    ) -> Result<slot::Occupied<'a, Receiver<'d, Self, I, R, admit::Open, A, B>>, Self::InitError>;
    fn buffered<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
        context: Id<'d>,
        source: <Self::Buffer as Buffer<'d>>::Storage<I, R>,
        scan: &mut <Self::Buffer as Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Finished<I, R>>, Self::InitError>;
    fn seed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        context: Id<'d>,
        source: <Self::Buffer as Buffer<'d>>::Storage<I, R>,
        scan: &mut <Self::Buffer as Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, Self::SeedError>;
    /// # Safety
    /// This vacancy owns both codec layouts and contains the sole initialized Open value.
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
    ) -> slot::Occupied<'a, Self::Finished<I, R>>;
    fn poll_open<I: Copy, R: Copy, B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<
            &mut Receiver<'d, Self, I, R, admit::Open, <Self::Buffer as Buffer<'d>>::Credit, B>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<(), Self::Error>>;
    fn step_closed<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<
            &mut Receiver<'d, Self, I, R, admit::Finished, <Self::Buffer as Buffer<'d>>::Credit>,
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
        owner: slot::Occupied<'_, Receiver<'d, Self, I, R, admit::Finished, A>>,
        part: Self::Part,
    ) -> Self::Output<I, R>;
    fn push(
        state: &mut Self::Open<(), ()>,
        scan: &mut <Self::Buffer as Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, Self::PushError>>;
    /// # Safety
    /// Source and destination belong to the supplied original native root.
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Open<I, Infallible>,
        scan: &mut <Self::Buffer as Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Self::JoinError>>;
    /// # Safety
    /// The completed parser lends the unchanged ingress and ranges of this root.
    unsafe fn flush<B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        loan: &mut credit::raw::Loan<
            &mut Receiver<'d, Self, (), (), admit::Open, <Self::Buffer as Buffer<'d>>::Credit, B>,
            O,
        >,
        pages: &mut <Self::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut ingress::Ranges,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), BranchError<ingress::Error, PushError<(), Self::PushError>>> {
        use dope_core::BranchError::{First, Second};
        unsafe { Ingress::flush(pages, ranges) }.map_err(First)?;
        Ingress::push_to(pages, loan, ledger, event, rmax, cmax)
            .map_err(|error| Second(error.discard()))
    }
    fn reject(error: &Self::Error) -> Reject;
    fn reject_init(error: &Self::InitError) -> Reject;
    fn reject_push(error: &Self::PushError) -> Reject;
    fn reject_join(error: &Self::JoinError) -> Reject;
}

#[repr(C)]
pub struct Receiver<
    'd,
    C: Codec<'d>,
    I: Copy = (),
    R: Copy = (),
    P: admit::Phase = admit::Open,
    A = <<C as Codec<'d>>::Buffer as Buffer<'d>>::Credit,
    B: admit::Extent = usize,
> {
    pub(in crate::body) source: P::Storage<'d, C, I, R>,
    pub scan: <C::Buffer as Buffer<'d>>::Scan,
    pub(in crate::body) length: P::Track<B>,
    pub(in crate::body) account: A,
    pub(in crate::body) marker: PhantomData<
        fn(C, segments::raw::Data<'d, I, R>, P, B) -> (C, segments::raw::Data<'d, I, R>, P, B),
    >,
}

impl<'d, C: Codec<'d>, I: Copy, R: Copy, P: admit::Phase, A, B: admit::Extent> Deref
    for Receiver<'d, C, I, R, P, A, B>
{
    type Target = P::Track<B>;

    fn deref(&self) -> &Self::Target {
        &self.length
    }
}

impl<'d, C: Codec<'d>, I: Copy, R: Copy, P: admit::Phase, A: credit::Balance, B: admit::Extent>
    body::Release for Receiver<'d, C, I, R, P, A, B>
{
    fn amount(&self) -> credit::Amount {
        self.account.into()
    }
}

impl<'d, C: Buffer<'d>, I: Copy, R: Copy, A: Default> From<admit::Empty>
    for Receiver<'d, C, I, R, admit::Buffered, A>
{
    fn from(_: admit::Empty) -> Self {
        Self {
            source: Default::default(),
            length: body::Len(0),
            scan: C::Scan::default(),
            account: A::default(),
            marker: PhantomData,
        }
    }
}

impl<'d, C: Buffer<'d>, I: Copy, R: Copy, P, B: admit::Extent> Receiver<'d, C, I, R, P, C::Parts, B>
where
    P: admit::Phase<Storage<'d, C, I, R> = C::Storage<I, R>>,
{
    pub fn retained(&self) -> credit::Amount {
        C::retained::<I, R>(&self.source, *self.length.as_ref(), &self.account)
    }
}

impl<'d, I: Copy, R: Copy, C: Buffer<'d>, A: Default, B: admit::Extent>
    Receiver<'d, C, I, R, admit::Open, A, B>
{
    pub fn start<'a>(
        mut output: slot::raw::Vacant<'a, Self>,
        scan: C::Scan,
        track: admit::Track<admit::Open, B>,
    ) -> slot::Occupied<'a, Self> {
        let credit = A::default();
        let pointer = output.get_mut().as_mut_ptr();
        // SAFETY: this sole vacancy owns every uninitialized field of the receiver.
        unsafe {
            ptr::addr_of_mut!((*pointer).source).write(Default::default());
            ptr::addr_of_mut!((*pointer).length).write(track);
            ptr::addr_of_mut!((*pointer).account).write(credit);
            ptr::addr_of_mut!((*pointer).scan).write(scan);
            ptr::addr_of_mut!((*pointer).marker).write(PhantomData);
        }
        // SAFETY: all fields were initialized once in this original final destination.
        unsafe { output.assume_init() }
    }
}

impl<'d, C: Buffer<'d>, I: Copy, R: Copy> Receiver<'d, C, I, R, admit::Buffered, C::Parts> {
    pub fn complete<'a>(
        mut owner: slot::Occupied<'a, Self>,
    ) -> Result<C::Completed<'a, I, R>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        'd: 'a,
        C: 'a,
        I: 'a,
        R: 'a,
    {
        let len = owner.length.len();
        let scan = owner.scan;
        let parts = owner.account;
        let source = ptr::addr_of_mut!(owner.get_mut().source);
        // SAFETY: source is this parent's original field; its remaining fields are Copy.
        unsafe { C::complete::<I, R, _>(owner, source, scan, &parts, len) }
    }
}

impl<'d, C: Buffer<'d>, B: admit::Extent> Receiver<'d, C, (), (), admit::Open, C::Parts, B> {
    pub fn buffer<'a>(
        mut owner: slot::Occupied<'a, Self>,
        exact: usize,
    ) -> Result<
        slot::Occupied<'a, Receiver<'d, C, (), (), admit::Buffered, C::Parts>>,
        Rejected<slot::Occupied<'a, Self>, body::Error>,
    > {
        if let Err(error) = owner.get_mut().length.try_exact(exact) {
            return Err(Rejected::new(owner, error));
        }
        let mut output = owner.into_uninit();
        let pointer = output.get_mut().as_mut_ptr();
        // SAFETY: this sole vacancy admits the same prefix and its shorter completed layout.
        if let Err(error) = unsafe { Self::into_body_at(pointer) } {
            // SAFETY: rejection wrote nothing and retains the original initialized body.
            return Err(Rejected::new(unsafe { output.assume_init() }, error));
        }
        drop(output);
        // SAFETY: the transition initialized the complete successor in this same backing.
        Ok(unsafe {
            slot::raw::Vacant::new(
                &mut *pointer
                    .cast::<MaybeUninit<Receiver<'d, C, (), (), admit::Buffered, C::Parts>>>(),
            )
            .assume_init()
        })
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>>
    Receiver<'d, C, I, R, admit::Finished, <C::Buffer as Buffer<'d>>::Parts>
{
    pub fn poll(&mut self, budget: NonZero<usize>) -> Poll<Result<C::Part, C::Error>> {
        C::poll_closed::<I, R>(
            &mut self.source,
            budget,
            <C::Buffer as Buffer<'d>>::parts(&self.account),
        )
    }
}

impl<'d, I: Copy + mem::raw::Convert<()>, C, A: Balance, B: admit::Extent>
    Receiver<'d, C, I, Infallible, admit::Open, A, B>
where
    C: Codec<'d, Buffer: Buffer<'d, Credit = A>>,
{
    /// # Safety
    /// This receiver and source belong to the supplied original native root.
    pub unsafe fn join<O: credit::Origin, E: credit::Evidence>(
        loan: &mut credit::raw::Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d, I, Infallible>>, C::JoinError>> {
        let Self {
            length: track,
            account: credit,
            scan,
            source: codec,
            ..
        } = loan.value;
        let next = track
            .try_advance(source.as_ref().map_or(0, |source| source.len().get()))
            .map_err(PushError::Body)?;
        let change = credit
            .reserve(
                ledger.amount(),
                match (<C::Buffer as Buffer<'d>>::INTAKE, source.as_ref()) {
                    (Intake::Retain, Some(source)) => credit::Amount::new(
                        source.len().get(),
                        segments::Count::new(source.count().get()),
                    ),
                    _ => credit::Amount::default(),
                },
                rmax,
                cmax,
            )
            .map_err(body::Error::Credit)
            .map_err(PushError::Body)?;
        unsafe { C::join(codec, scan, source, root) }.map_err(PushError::Codec)?;
        Into::<credit::Amount>::into(change).reserved(event);
        next.commit();
        Ok(())
    }
}

pub trait Ingress<'d, C: Buffer<'d>>: Sized {
    fn retained_len(&self) -> usize;
    fn audit_chunks(&self) -> usize;

    /// # Safety
    /// The parser completed and flushed this owner; len is its admitted logical body length.
    unsafe fn complete<'a>(
        source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> Result<C::Completed<'a, (), ()>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        C: 'a,
        'd: 'a;

    fn start<'a>(
        slot: slot::raw::Vacant<'a, Self>,
        ranges: &mut Ranges,
        shape: Shape,
    ) -> slot::Occupied<'a, Self>;

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn push_flat(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        body_len: NonZero<usize>,
    ) -> Result<(), Error>;

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn push_segment(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        boundary: Boundary,
    ) -> Result<(), Error>;

    /// # Safety
    /// Ranges retains the association established by start.
    unsafe fn flush(&mut self, ranges: &mut Ranges) -> Result<(), Error>;

    /// # Safety
    /// The issuing parser completed and flushed this exact owner before publication.
    unsafe fn into_body<'a, B: admit::Extent>(
        source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> Result<
        Receiver<'d, C, (), (), admit::Buffered, C::Parts>,
        Rejected<slot::Occupied<'a, Self>, body::Error>,
    >;

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        receiver: &mut Receiver<'d, C, (), (), admit::Open, C::Parts, B>,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: Buffer<'d>;

    fn push_to<D: Codec<'d, Buffer = C>, B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        &mut self,
        receiver: &mut credit::raw::Loan<
            &mut Receiver<'d, D, (), (), admit::Open, C::Credit, B>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>>;
}

impl<'d, C> Ingress<'d, C> for ()
where
    C: Buffer<'d, Storage<(), ()> = (), Credit = (), Parts = ()>,
{
    fn retained_len(&self) -> usize {
        0
    }
    fn audit_chunks(&self) -> usize {
        0
    }
    unsafe fn complete<'a>(
        mut source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> Result<C::Completed<'a, (), ()>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        C: 'a,
        'd: 'a,
    {
        let value = ptr::from_mut(source.get_mut());
        // SAFETY: the complete unit owner contains exactly this unit storage.
        unsafe { C::complete::<(), (), _>(source, value, scan, &(), len) }
    }
    fn start<'a>(
        slot: slot::raw::Vacant<'a, Self>,
        _: &mut Ranges,
        _: Shape,
    ) -> slot::Occupied<'a, Self> {
        slot.insert(())
    }
    unsafe fn push_flat(
        &mut self,
        _: &mut Ranges,
        _: &[u8],
        _: NonZero<usize>,
    ) -> Result<(), Error> {
        Ok(())
    }
    unsafe fn push_segment(&mut self, _: &mut Ranges, _: &[u8], _: Boundary) -> Result<(), Error> {
        Ok(())
    }
    unsafe fn flush(&mut self, _: &mut Ranges) -> Result<(), Error> {
        Ok(())
    }

    unsafe fn into_body<'a, B: admit::Extent>(
        source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> Result<
        Receiver<'d, C, (), (), admit::Buffered, C::Parts>,
        Rejected<slot::Occupied<'a, Self>, body::Error>,
    > {
        if let Err(error) = track.try_storage(0) {
            return Err(Rejected::new(source, error));
        }
        drop(source);
        Ok(Receiver {
            source: (),
            length: body::Len(track.len()),
            scan,
            account: (),
            marker: PhantomData,
        })
    }

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        _: &mut Receiver<'d, C, (), (), admit::Open, (), B>,
        _: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: Buffer<'d>,
    {
        Ok(())
    }

    fn push_to<
        D: Codec<'d, Buffer = C>,
        B: admit::Extent,
        O: credit::Origin,
        E: credit::Evidence,
    >(
        &mut self,
        _: &mut credit::raw::Loan<&mut Receiver<'d, D, (), (), admit::Open, C::Credit, B>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
        _: credit::Limits,
        _: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>> {
        Ok(())
    }
}

pub struct Pages<'d, C: Buffer<'d>, P> {
    pub(in crate::body) retained: Option<segments::raw::Data<'d>>,
    pub(in crate::body) parts: C::Parts,
    pub(in crate::body) staging: Option<storage::Owned>,
    pub(in crate::body) page_parts: P,
    segment_start: Option<u16>,
    shape: Shape,
}

impl<'d, C, P> Ingress<'d, C> for Pages<'d, C, P>
where
    C: Buffer<'d, Storage<(), ()> = Option<segments::raw::Data<'d>>>,
    P: Page<'d, C>,
{
    unsafe fn complete<'a>(
        mut source: slot::Occupied<'a, Self>,
        scan: C::Scan,
        len: usize,
    ) -> Result<C::Completed<'a, (), ()>, Rejected<slot::Occupied<'a, Self>, C::Error>>
    where
        C: 'a,
        'd: 'a,
    {
        let parts = source.parts;
        let pointer = ptr::from_mut(source.get_mut());
        let field = unsafe { ptr::addr_of_mut!((*pointer).retained) };
        // SAFETY: the retained field belongs to this parent; the disjoint fields are retired below.
        let value = unsafe { C::complete::<(), (), _>(source, field, scan, &parts, len) }?;
        // SAFETY: completion transferred retained only, and the parent destructor is inactive.
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*pointer).staging));
            ptr::drop_in_place(ptr::addr_of_mut!((*pointer).page_parts));
        }
        Ok(value)
    }

    unsafe fn into_body<'a, B: admit::Extent>(
        mut source: slot::Occupied<'a, Self>,
        track: admit::Track<admit::Finished, B>,
        scan: C::Scan,
    ) -> Result<
        Receiver<'d, C, (), (), admit::Buffered, C::Parts>,
        Rejected<slot::Occupied<'a, Self>, body::Error>,
    > {
        if let Err(error) = track.try_storage(
            source
                .retained
                .as_ref()
                .map_or(0, |source| source.len().get()),
        ) {
            return Err(Rejected::new(source, error));
        }
        let ingress = source.get_mut();
        let source = ingress.retained.take();
        let parts = take(&mut ingress.parts);
        Ok(Receiver {
            source,
            length: body::Len(track.len()),
            scan,
            account: parts,
            marker: PhantomData,
        })
    }

    fn retained_len(&self) -> usize {
        self.retained
            .as_ref()
            .map_or(0, |source| source.len().get())
            + self.staging_len()
    }

    fn audit_chunks(&self) -> usize {
        const { assert!(usize::BITS >= u32::BITS) };
        let retained = match self.retained.as_ref() {
            Some(source) => C::retained::<(), ()>(&self.retained, source.len().get(), &self.parts)
                .chunks()
                .into_raw() as usize,
            None => 0,
        };
        retained + usize::from(self.staging.is_some())
    }

    fn start<'a>(
        slot: slot::raw::Vacant<'a, Self>,
        ranges: &mut Ranges,
        shape: Shape,
    ) -> slot::Occupied<'a, Self> {
        let parts = C::Parts::default();
        let page = <P as Page<'d, C>>::start(ranges);
        slot.insert(Self {
            retained: None,
            parts,
            staging: None,
            page_parts: page,
            segment_start: None,
            shape,
        })
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn push_flat(
        &mut self,
        ranges: &mut Ranges,
        part: &[u8],
        body_len: NonZero<usize>,
    ) -> Result<(), Error> {
        self.push_bytes(ranges, part, body_len.min(PAGE))
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn push_segment(
        &mut self,
        ranges: &mut Ranges,
        mut part: &[u8],
        boundary: Boundary,
    ) -> Result<(), Error> {
        if part.is_empty() {
            return Ok(());
        }
        if self.segment_start.is_none()
            && <P as Page<'d, C>>::is_full(&self.page_parts, ranges)
            && let Shape::Segmented = self.shape
        {
            self.shape = Shape::Flat;
            self.page_parts = <P as Page<'d, C>>::start(ranges);
        }
        if let Shape::Flat = self.shape {
            return self.push_bytes(ranges, part, PAGE);
        }
        let mut start = match self.segment_start.take() {
            Some(start) => start,
            None => self.staging_len() as u16,
        };
        while !part.is_empty() {
            if self.try_fill(&mut part, PAGE)? {
                <P as Page<'d, C>>::record(&mut self.page_parts, ranges, start, PAGE_BYTES as u16)?;
                // SAFETY: push_segment receives the issuing root's original ranges.
                unsafe {
                    self.flush(ranges)?;
                }
                start = 0;
            }
        }
        match boundary {
            Boundary::End => {
                if let Some(page) = &self.staging {
                    <P as Page<'d, C>>::record(
                        &mut self.page_parts,
                        ranges,
                        start,
                        page.len() as u16,
                    )?;
                }
            }
            Boundary::More => self.segment_start = Some(start),
        }
        Ok(())
    }

    /// # Safety
    /// Ranges is the unchanged companion issued by this ingress's root.
    unsafe fn flush(&mut self, ranges: &mut Ranges) -> Result<(), Error> {
        let Some(page) = self.staging.take() else {
            return Ok(());
        };
        let next = <P as Page<'d, C>>::flush(
            &mut self.page_parts,
            ranges,
            &mut self.retained,
            self.parts,
            page,
        )?;
        self.parts = next;
        Ok(())
    }

    fn append_to<B: admit::Extent, E: credit::Evidence>(
        &mut self,
        receiver: &mut Receiver<'d, C, (), (), admit::Open, C::Parts, B>,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, assembly::Error>>
    where
        C: Buffer<'d>,
    {
        let source = self.retained.take();
        let parts = take(&mut self.parts);
        let next = receiver
            .length
            .try_advance(source.as_ref().map_or(0, |source| source.len().get()))
            .map_err(PushError::Body)?;
        let total = match C::add_parts(receiver.account, parts) {
            Ok(total) => total,
            Err(error) => return Err(PushError::Codec(Rejected::new(source, error))),
        };
        let amount = match source.as_ref() {
            Some(part) => C::retained::<(), ()>(&source, part.len().get(), &parts),
            None => credit::Amount::default(),
        };
        <C as Buffer<'d>>::push(&mut receiver.source, &mut receiver.scan, source)
            .map_err(PushError::Codec)?;
        receiver.account = total;
        amount.reserved(event);
        next.commit();
        Ok(())
    }

    fn push_to<
        D: Codec<'d, Buffer = C>,
        B: admit::Extent,
        O: credit::Origin,
        E: credit::Evidence,
    >(
        &mut self,
        receiver: &mut credit::raw::Loan<
            &mut Receiver<'d, D, (), (), admit::Open, C::Credit, B>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, D::PushError>> {
        let source = self.retained.take();
        let parts = take(&mut self.parts);
        let Receiver {
            length: track,
            account: credit,
            scan,
            source: codec,
            ..
        } = receiver.value;
        let next = track
            .try_advance(source.as_ref().map_or(0, |source| source.len().get()))
            .map_err(PushError::Body)?;
        let change = credit
            .reserve(
                ledger.amount(),
                match source.as_ref() {
                    Some(part) => C::retained::<(), ()>(&source, part.len().get(), &parts),
                    None => credit::Amount::default(),
                },
                rmax,
                cmax,
            )
            .map_err(body::Error::Credit)
            .map_err(PushError::Body)?;
        Into::<credit::Amount>::into(change).reserved(event);
        D::push(codec, scan, source).map_err(PushError::Codec)?;
        next.commit();
        Ok(())
    }
}

impl<'d, C, P> Pages<'d, C, P>
where
    C: Buffer<'d, Storage<(), ()> = Option<segments::raw::Data<'d>>>,
    P: Page<'d, C>,
{
    fn push_bytes(
        &mut self,
        ranges: &mut Ranges,
        mut part: &[u8],
        capacity: NonZero<usize>,
    ) -> Result<(), Error> {
        while !part.is_empty() {
            if self.try_fill(&mut part, capacity)? {
                // SAFETY: callers pass the original ranges from push_flat or push_segment.
                unsafe {
                    self.flush(ranges)?;
                }
            }
        }
        Ok(())
    }

    fn try_fill(&mut self, part: &mut &[u8], capacity: NonZero<usize>) -> Result<bool, Error> {
        let page = match &mut self.staging {
            Some(page) => page,
            slot @ None => {
                slot.insert(storage::Owned::try_with(capacity.get()).map_err(Error::Storage)?)
            }
        };
        page.spare().drain(part);
        Ok(page.len() == capacity.get())
    }

    fn staging_len(&self) -> usize {
        self.staging.as_ref().map_or(0, |page| page.len())
    }
}

const _: () = {
    assert!(size_of::<Shape>() == size_of::<bool>());
    assert!(align_of::<Shape>() == align_of::<bool>());
    assert!(PAGE_BYTES <= u16::MAX as usize);
    assert!(ingress::MAX_CHUNK_PAYLOAD_RANGES < u16::MAX as usize);
    assert!(size_of::<Ranges>() == size_of::<(Vec<(u16, u16)>, Option<u16>)>());
};
