use crate::body::{AsciiU64, Contiguous, Intake, Seal, Segmented, credit, flow};
use crate::http::field::text;
use core::{
    borrow::{Borrow, BorrowMut},
    convert::Infallible,
    num::NonZero,
    ops::ControlFlow,
    task::Poll,
};
use o3::{
    buffer::{self, hold, resident, segments, storage},
    mem::{self, Rejected},
};
use segments::assembly::{self, total};

type Selection<O, R, E> = Result<ControlFlow<O, R>, E>;

fn decimal<const WHOLE: bool>(fields: &mut [AsciiU64], bytes: &[u8]) {
    for field in fields {
        let text = text::Ascii::new(bytes);
        field.value = if WHOLE {
            text.parse_u64()
        } else {
            text.extend_u64(field.value)
        };
    }
}

pub trait Buffer<'d>: Seal + Sized {
    type Storage<I: Copy, R: Copy>: Default;
    type Closed<I: Copy, R: Copy>: From<Self::Storage<I, R>>;
    type Output<I: Copy, R: Copy>;
    type Completed<I: Copy, R: Copy, O: flow::Field<Storage = Self::Storage<I, R>>>: BorrowMut<
        Self::Output<I, R>,
    >;
    type Credit: credit::Balance;
    type Parts: credit::Parts + Default;
    type Scan: AsMut<[AsciiU64]> + Copy + Default;
    type Part: Default;
    type Error: flow::Failure;
    type JoinError: flow::Failure;
    type Ready<'a>;
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges>;
    type Ingress: flow::Ingress<'d, Self>;

    const INTAKE: Intake;

    fn from_source<I: Copy, R: Copy>(
        source: segments::raw::Data<'d, I, R>,
        _: &mut Self::Parts,
    ) -> Self::Storage<I, R> {
        drop(source);
        Self::Storage::default()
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
    fn whole(bytes: &[u8]) -> Self::Scan {
        let mut scan = Self::Scan::default();
        decimal::<true>(scan.as_mut(), bytes);
        scan
    }
    fn scan(scan: &mut Self::Scan, bytes: &[u8]) {
        decimal::<false>(scan.as_mut(), bytes);
    }
    fn push(
        source: &mut Self::Storage<(), ()>,
        scan: &mut Self::Scan,
        added: flow::Segments<'d>,
    ) -> flow::Transition<(), flow::Segments<'d>, assembly::Error>;
    fn join<I: Copy + mem::raw::Convert<()>>(
        source: &mut Self::Storage<I, Infallible>,
        scan: &mut Self::Scan,
        added: flow::Segments<'d, I, Infallible>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> flow::Transition<(), flow::Segments<'d, I, Infallible>, Self::JoinError>;

    fn poll<I: Copy, R: Copy>(
        _: &mut Self::Closed<I, R>,
        _: NonZero<usize>,
        _: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        Poll::Ready(Ok(Self::Part::default()))
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: impl Borrow<flow::Closed<'d, Self, I, R, A>> + Into<flow::Closed<'d, Self, I, R, A>>,
        part: Self::Part,
    ) -> Self::Output<I, R>;
    fn complete<I: Copy, R: Copy, O: flow::Field<Storage = Self::Storage<I, R>>>(
        owner: O,
        scan: Self::Scan,
        parts: &segments::Count,
        len: usize,
    ) -> flow::Transition<Self::Completed<I, R, O>, O, Self::Error>;
    fn fresh<'a>(source: &'a [u8], scan: Self::Scan, len: usize) -> Self::Ready<'a>;
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        source: hold::raw::Set<'ranges, &'frame [u8], N>,
        scan: Self::Scan,
        len: usize,
    ) -> Selection<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>, Self::Error>;
    fn empty_at<'a>(origin: &'a [u8]) -> Self::Ready<'a> {
        Self::fresh(&origin[..0], Self::Scan::default(), 0)
    }
}

impl<'d, S: flow::Scalar> Buffer<'d> for S {
    type Storage<I: Copy, R: Copy> = ();
    type Closed<I: Copy, R: Copy> = ();
    type Output<I: Copy, R: Copy> = S::Value;
    type Completed<I: Copy, R: Copy, O: flow::Field<Storage = Self::Storage<I, R>>> = S::Value;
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
        source: flow::Segments<'d>,
    ) -> flow::Transition<(), flow::Segments<'d>, assembly::Error> {
        S::consume(scan, source);
        Ok(())
    }
    fn join<I: Copy + mem::raw::Convert<()>>(
        _: &mut (),
        scan: &mut Self::Scan,
        source: flow::Segments<'d, I, Infallible>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> flow::Transition<(), flow::Segments<'d, I, Infallible>, Infallible> {
        S::consume(scan, source);
        Ok(())
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: impl Borrow<flow::Closed<'d, Self, I, R, A>> + Into<flow::Closed<'d, Self, I, R, A>>,
        _: (),
    ) -> S::Value {
        let owner = owner.borrow();
        S::read(owner.scan, owner.length.len())
    }
    fn complete<I: Copy, R: Copy, O: flow::Field<Storage = Self::Storage<I, R>>>(
        _: O,
        scan: Self::Scan,
        _: &segments::Count,
        len: usize,
    ) -> flow::Transition<Self::Completed<I, R, O>, O, Self::Error> {
        Ok(S::read(scan, len))
    }

    type Ready<'a> = S::Value;
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges> = S::Value;

    fn fresh<'a>(_: &'a [u8], scan: Self::Scan, len: usize) -> Self::Ready<'a> {
        S::read(scan, len)
    }
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        _: hold::raw::Set<'ranges, &'frame [u8], N>,
        scan: Self::Scan,
        len: usize,
    ) -> Selection<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>, Infallible> {
        Ok(ControlFlow::Continue(S::read(scan, len)))
    }
    type Ingress = ();
}

impl<'d> Buffer<'d> for Segmented {
    type Storage<I: Copy, R: Copy> = flow::Segments<'d, I, R>;
    type Closed<I: Copy, R: Copy> = flow::Segments<'d, I, R>;
    type Output<I: Copy, R: Copy> = flow::Segments<'d, I, R>;
    type Completed<I: Copy, R: Copy, O: flow::Field<Storage = Self::Storage<I, R>>> =
        flow::Retained<O>;
    type Credit = credit::Amount;
    type Parts = ();
    type Scan = [AsciiU64; 0];
    type Part = ();
    type Error = Infallible;
    type JoinError = segments::raw::JoinError;
    const INTAKE: Intake = Intake::Retain;
    fn from_source<I: Copy, R: Copy>(
        source: segments::raw::Data<'d, I, R>,
        _: &mut (),
    ) -> flow::Segments<'d, I, R> {
        Some(source)
    }
    fn retained<I: Copy, R: Copy>(
        state: &flow::Segments<'d, I, R>,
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
        source: flow::Segments<'d>,
    ) -> flow::Transition<(), flow::Segments<'d>, assembly::Error> {
        extend(state, source)
    }
    fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Storage<I, Infallible>,
        _: &mut Self::Scan,
        source: flow::Segments<'d, I, Infallible>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> flow::Transition<(), flow::Segments<'d, I, Infallible>, segments::raw::JoinError> {
        join(state, source, root)
    }
    fn finish<I: Copy, R: Copy, A: Copy>(
        owner: impl Borrow<flow::Closed<'d, Self, I, R, A>> + Into<flow::Closed<'d, Self, I, R, A>>,
        _: (),
    ) -> flow::Segments<'d, I, R> {
        owner.into().source
    }
    fn complete<I: Copy, R: Copy, O: flow::Field<Storage = Self::Storage<I, R>>>(
        owner: O,
        _: Self::Scan,
        _: &segments::Count,
        _: usize,
    ) -> flow::Transition<Self::Completed<I, R, O>, O, Self::Error> {
        Ok(flow::Retained(owner))
    }

    type Ready<'a> = &'a [u8];
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges> =
        hold::raw::Set<'ranges, &'frame [u8], N>;

    fn fresh<'a>(source: &'a [u8], _: Self::Scan, _: usize) -> Self::Ready<'a> {
        source
    }
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        source: hold::raw::Set<'ranges, &'frame [u8], N>,
        _: Self::Scan,
        _: usize,
    ) -> Selection<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>, Infallible> {
        Ok(ControlFlow::Continue(source))
    }
    type Ingress = flow::Pages<'d, Self, segments::raw::Partition>;
}

impl<'d> Buffer<'d> for Contiguous {
    type Storage<I: Copy, R: Copy> = flow::Segments<'d, (), R>;
    type Closed<I: Copy, R: Copy> = segments::raw::Normalize<'d, R>;
    type Output<I: Copy, R: Copy> = storage::Shared<resident::State<'d>>;
    type Completed<I: Copy, R: Copy, O: flow::Field<Storage = Self::Storage<I, R>>> =
        storage::Shared<resident::State<'d>>;
    type Credit = credit::Amount;
    type Parts = segments::Count;
    type Scan = [AsciiU64; 0];
    type Part = storage::Shared<resident::State<'d>>;
    type Error = storage::AllocError;
    type JoinError = segments::raw::JoinError;
    const INTAKE: Intake = Intake::Retain;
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
    ) -> flow::Segments<'d, (), R> {
        *parts = segments::Count::new(source.count().get());
        Some(source.into_inline())
    }
    fn retained<I: Copy, R: Copy>(
        _: &flow::Segments<'d, (), R>,
        len: usize,
        parts: &segments::Count,
    ) -> credit::Amount {
        credit::Amount::new(len, *parts)
    }
    fn push(
        state: &mut Self::Storage<(), ()>,
        _: &mut Self::Scan,
        source: flow::Segments<'d>,
    ) -> flow::Transition<(), flow::Segments<'d>, assembly::Error> {
        extend(state, source)
    }
    fn join<I: Copy + mem::raw::Convert<()>>(
        state: &mut Self::Storage<I, Infallible>,
        _: &mut Self::Scan,
        source: flow::Segments<'d, I, Infallible>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> flow::Transition<(), flow::Segments<'d, I, Infallible>, segments::raw::JoinError> {
        join(state, source, root)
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
        owner: impl Borrow<flow::Closed<'d, Self, I, R, A>> + Into<flow::Closed<'d, Self, I, R, A>>,
        part: storage::Shared<resident::State<'d>>,
    ) -> storage::Shared<resident::State<'d>> {
        drop(owner);
        part
    }
    fn complete<I: Copy, R: Copy, O: flow::Field<Storage = Self::Storage<I, R>>>(
        mut owner: O,
        _: Self::Scan,
        parts: &segments::Count,
        _: usize,
    ) -> flow::Transition<Self::Completed<I, R, O>, O, Self::Error> {
        match segments::raw::Normalize::try_finish(owner.storage_mut(), parts) {
            Ok(output) => Ok(output),
            Err(error) => Err(Rejected::new(owner, error)),
        }
    }

    type Ready<'a> = &'a [u8];
    type Ranged<'frame, 'ranges, N: buffer::raw::Length + 'ranges> = &'frame [u8];

    fn fresh<'a>(source: &'a [u8], _: Self::Scan, _: usize) -> Self::Ready<'a> {
        source
    }
    fn ranges<'frame, 'ranges, N: buffer::raw::Length + 'ranges>(
        source: hold::raw::Set<'ranges, &'frame [u8], N>,
        _: Self::Scan,
        _: usize,
    ) -> Selection<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>, Self::Error> {
        source.try_slice()
    }
    type Ingress = flow::Pages<'d, Self, u16>;
}

fn rejected<T, E>(cause: Rejected<T, E>) -> Rejected<Option<T>, E> {
    let (source, error) = cause.into_parts();
    Rejected::new(Some(source), error)
}

fn extend<'d>(
    state: &mut flow::Segments<'d>,
    source: flow::Segments<'d>,
) -> flow::Transition<(), flow::Segments<'d>, assembly::Error> {
    match source {
        Some(source) => segments::raw::Data::try_extend(state, source).map_err(rejected),
        None => Ok(()),
    }
}
fn join<'d, I: Copy, J: Copy + mem::raw::Convert<I>>(
    state: &mut flow::Segments<'d, I, Infallible>,
    source: flow::Segments<'d, J, Infallible>,
    root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
) -> flow::Transition<(), flow::Segments<'d, J, Infallible>, segments::raw::JoinError> {
    match source {
        Some(source) => segments::raw::Data::try_join(state, source, root).map_err(rejected),
        None => Ok(()),
    }
}
