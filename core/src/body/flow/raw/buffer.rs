use crate::body::{AsciiU64, Contiguous, Intake, Seal, Segmented, admit, credit, flow};
use crate::route::Reject;
use core::{
    borrow::BorrowMut, convert::Infallible, fmt::Debug, mem::MaybeUninit, num::NonZero,
    ops::ControlFlow, ptr, task::Poll,
};
use o3::{
    buffer::{self, hold, resident, segments, storage},
    mem::{self, Rejected, slot},
};
use sark_http::{field::text, payload::owned};
use segments::assembly::{self, total};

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
    type Error: super::Failure;
    type JoinError: super::Failure;
    type Ready<'a>;
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges>;
    type FreshError: Debug;
    type Ingress: flow::raw::Ingress<'d, Self>;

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
        owner: slot::Occupied<'_, flow::raw::Receiver<'d, Self, I, R, admit::Finished, A>>,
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
    fn reject(error: &Self::Error) -> Reject {
        super::Failure::reject(error)
    }
    fn reject_join(error: &Self::JoinError) -> Reject {
        super::Failure::reject(error)
    }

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

impl<'d, S: super::Scalar> Buffer<'d> for S {
    type Storage<I: Copy, R: Copy> = ();
    type Closed<I: Copy, R: Copy> = ();
    type Output<I: Copy, R: Copy> = S::Value;
    type Completed<'a, I: Copy + 'a, R: Copy + 'a>
        = S::Value
    where
        Self: 'a,
        'd: 'a;
    type Credit = ();
    type Parts = ();
    type Scan = S::State;
    type Part = ();
    type Error = Infallible;
    type JoinError = Infallible;
    const INTAKE: Intake = S::MODE;
    fn push(
        _: &mut (),
        scan: &mut Self::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, assembly::Error>> {
        S::consume(scan, source);
        Ok(())
    }
    unsafe fn join<I: Copy + mem::raw::Convert<()>>(
        _: &mut (),
        scan: &mut Self::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Infallible>> {
        S::consume(scan, source);
        Ok(())
    }
    fn poll<I: Copy, R: Copy>(
        _: &mut Self::Closed<I, R>,
        _: NonZero<usize>,
        _: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, flow::raw::Receiver<'d, Self, I, R, admit::Finished, A>>,
        _: (),
    ) -> S::Value {
        S::read(owner.scan, owner.length.len())
    }
    unsafe fn complete<'a, I: Copy + 'a, R: Copy + 'a, O>(
        owner: slot::Occupied<'a, O>,
        _source: *mut Self::Storage<I, R>,
        scan: Self::Scan,
        _parts: &Self::Parts,
        len: usize,
    ) -> Result<Self::Completed<'a, I, R>, Rejected<slot::Occupied<'a, O>, Self::Error>>
    where
        Self: 'a,
        'd: 'a,
    {
        drop(owner.into_uninit());
        Ok(S::read(scan, len))
    }

    type Ready<'a> = S::Value;
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges> = S::Value;
    type FreshError = Infallible;

    fn fresh<'a>(_: &'a [u8], scan: Self::Scan, len: usize) -> Self::Ready<'a> {
        S::read(scan, len)
    }
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        _: hold::raw::Set<'ranges, &'frame [u8], N>,
        scan: Self::Scan,
        len: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Infallible>
    {
        Ok(ControlFlow::Continue(S::read(scan, len)))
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
        _: &mut Self::Closed<I, R>,
        _: NonZero<usize>,
        _: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: slot::Occupied<'_, flow::raw::Receiver<'d, Self, I, R, admit::Finished, A>>,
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
    type Ingress = flow::raw::Pages<'d, Self, ()>;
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
        owner: slot::Occupied<'_, flow::raw::Receiver<'d, Self, I, R, admit::Finished, A>>,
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
    type Ingress = flow::raw::Pages<'d, Self, u16>;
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
