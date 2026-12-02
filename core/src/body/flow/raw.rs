use crate::{
    body::{
        self, AsciiU64, Body, Buffer, Codec, Contiguous, Intake, Segmented, admit, credit,
        stream::sealed,
    },
    route::Reject,
};
use core::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    num::NonZero,
    ops::ControlFlow,
    ptr,
    task::Poll,
};
use credit::Balance as _;
use dope_core::BranchError;
use o3::{
    alloc,
    buffer::{
        resident,
        segments,
        storage,
    },
    mem::{Rejected, slot},
};
use sark_http::{payload::owned, request::Id};
use sark_json as json;

fn reject_assembly(error: &segments::assembly::Error) -> Reject {
    use segments::assembly::Error;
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

fn scan_ascii<I: Copy, R: Copy>(scan: &mut AsciiU64, source: Option<segments::raw::Data<'_, I, R>>) {
    if let Some(source) = source {
        for bytes in &source {
            scan.push(bytes);
        }
    }
}

impl sealed::Buffer for () {}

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
    type Scan = ();
    type Part = ();
    type Error = Infallible;
    type JoinError = Infallible;
    const INTAKE: Intake = Intake::Discard;
    fn measure<I: Copy, R: Copy>(_: &segments::raw::Data<'d, I, R>, _: &Self::Parts) -> credit::Amount {
        credit::Amount::default()
    }
    fn empty<I: Copy, R: Copy>() -> Self::Storage<I, R> {
        ()
    }
    fn from_source<I: Copy, R: Copy>(source: segments::raw::Data<'d, I, R>) {
        drop(source);
    }
    fn retained<I: Copy, R: Copy>(_: &(), _: usize, _: &()) -> credit::Amount {
        credit::Amount::default()
    }
    fn push(
        _: &mut (),
        _: &mut (),
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, segments::assembly::Error>> {
        drop(source);
        Ok(())
    }
    unsafe fn join<I: Copy + o3::mem::raw::Convert<()>>(
        _: &mut (),
        _: &mut (),
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Infallible>> {
        drop(source);
        Ok(())
    }
    fn closed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Closed<I, R>>,
        source: Self::Storage<I, R>,
    ) -> slot::Occupied<'a, Self::Closed<I, R>> {
        output.insert(source)
    }
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        owner: slot::Occupied<'a, ()>,
        _: *mut MaybeUninit<()>,
    ) -> slot::Occupied<'a, ()> {
        owner
    }
    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (source, budget, parts);
        Poll::Ready(Ok(()))
    }
    fn finish_part<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<&mut body::Body<'d, Self, I, R, admit::Finished>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (loan, ledger, event, budget);
        Poll::Ready(Ok(()))
    }
    fn finish<I: Copy, R: Copy>(
        owner: slot::Occupied<'_, ()>,
        _: (),
        _: (),
        len: usize,
    ) -> Self::Output<I, R> {
        drop(owner);
        crate::body::Len(len)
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
        Ok(crate::body::Len(len))
    }
    fn into_owned<'a, I: Copy + 'a, R: Copy + 'a>(
        completed: Self::Completed<'a, I, R>,
    ) -> Self::Output<I, R>
    where
        'd: 'a,
    {
        completed
    }
    fn reject(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_join(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_buffered(error: &Infallible) -> Reject {
        match *error {}
    }

    type Ready<'a> = crate::body::Len;
    type Ranged<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges> = crate::body::Len;
    type FreshError = Infallible;

    fn fresh<'a>(_: &'a [u8], _: (), len: usize) -> Self::Ready<'a> {
        crate::body::Len(len)
    }
    fn ranges<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges>(
        _: o3::buffer::hold::raw::Set<'ranges, &'frame [u8], N>,
        _: (),
        len: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Infallible>
    {
        Ok(ControlFlow::Continue(crate::body::Len(len)))
    }
    fn reject_fresh(error: &Infallible) -> Reject {
        match *error {}
    }
    type PageParts = ();
    type Ingress = ();
}

impl sealed::Buffer for AsciiU64 {}

impl<'d> Buffer<'d> for AsciiU64 {
    type Storage<I: Copy, R: Copy> = ();
    type Closed<I: Copy, R: Copy> = ();
    type Output<I: Copy, R: Copy> = body::ascii_u64::Ready;
    type Completed<'a, I: Copy + 'a, R: Copy + 'a>
        = body::ascii_u64::Ready
    where
        'd: 'a;
    type Credit = ();
    type Parts = ();
    type Scan = Self;
    type Part = ();
    type Error = Infallible;
    type JoinError = Infallible;
    const INTAKE: Intake = Intake::Scan;
    fn measure<I: Copy, R: Copy>(_: &segments::raw::Data<'d, I, R>, _: &Self::Parts) -> credit::Amount {
        credit::Amount::default()
    }
    fn admit<O: credit::Origin, E: credit::Evidence>(
        _: (),
        _: O,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
    ) {
    }
    fn scan(scan: &mut Self, bytes: &[u8]) {
        scan.push(bytes);
    }
    fn empty<I: Copy, R: Copy>() -> Self::Storage<I, R> {
        ()
    }
    fn from_source<I: Copy, R: Copy>(source: segments::raw::Data<'d, I, R>) {
        drop(source);
    }
    fn retained<I: Copy, R: Copy>(_: &(), _: usize, _: &()) -> credit::Amount {
        credit::Amount::default()
    }
    fn push(
        _: &mut (),
        scan: &mut Self,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, segments::assembly::Error>> {
        scan_ascii(scan, source);
        Ok(())
    }
    unsafe fn join<I: Copy + o3::mem::raw::Convert<()>>(
        _: &mut (),
        scan: &mut Self,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, Infallible>> {
        scan_ascii(scan, source);
        Ok(())
    }
    fn closed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Closed<I, R>>,
        source: Self::Storage<I, R>,
    ) -> slot::Occupied<'a, Self::Closed<I, R>> {
        output.insert(source)
    }
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        owner: slot::Occupied<'a, ()>,
        _: *mut MaybeUninit<()>,
    ) -> slot::Occupied<'a, ()> {
        owner
    }
    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (source, budget, parts);
        Poll::Ready(Ok(()))
    }
    fn finish_part<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<&mut body::Body<'d, Self, I, R, admit::Finished>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (loan, ledger, event, budget);
        Poll::Ready(Ok(()))
    }
    fn finish<I: Copy, R: Copy>(
        owner: slot::Occupied<'_, ()>,
        scan: Self,
        _: (),
        _: usize,
    ) -> Self::Output<I, R> {
        drop(owner);
        scan.into_ready()
    }
    unsafe fn complete<'a, I: Copy + 'a, R: Copy + 'a, O>(
        owner: slot::Occupied<'a, O>,
        _source: *mut Self::Storage<I, R>,
        scan: Self::Scan,
        _parts: &Self::Parts,
        _len: usize,
    ) -> Result<Self::Completed<'a, I, R>, Rejected<slot::Occupied<'a, O>, Self::Error>>
    where
        'd: 'a,
    {
        drop(owner.into_uninit());
        Ok(scan.into_ready())
    }
    fn into_owned<'a, I: Copy + 'a, R: Copy + 'a>(
        completed: Self::Completed<'a, I, R>,
    ) -> Self::Output<I, R>
    where
        'd: 'a,
    {
        completed
    }
    fn reject(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_join(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_buffered(error: &Infallible) -> Reject {
        match *error {}
    }

    type Ready<'a> = crate::body::ascii_u64::Ready;
    type Ranged<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges> =
        crate::body::ascii_u64::Ready;
    type FreshError = Infallible;

    fn fresh<'a>(_: &'a [u8], scan: Self, _: usize) -> Self::Ready<'a> {
        scan.into_ready()
    }
    fn ranges<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges>(
        _: o3::buffer::hold::raw::Set<'ranges, &'frame [u8], N>,
        scan: Self,
        _: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Infallible>
    {
        Ok(ControlFlow::Continue(scan.into_ready()))
    }
    fn reject_fresh(error: &Infallible) -> Reject {
        match *error {}
    }
    type PageParts = ();
    type Ingress = ();
}

impl sealed::Buffer for Segmented {}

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
    type Scan = ();
    type Part = ();
    type Error = Infallible;
    type JoinError = segments::Error;
    const INTAKE: Intake = Intake::Retain;
    fn measure<I: Copy, R: Copy>(source: &segments::raw::Data<'d, I, R>, _: &Self::Parts) -> credit::Amount {
        credit::Amount::new(
            source.len().get(),
            segments::Count::new(source.count().get()),
        )
    }
    fn empty<I: Copy, R: Copy>() -> Self::Storage<I, R> {
        None
    }
    fn from_source<I: Copy, R: Copy>(source: segments::raw::Data<'d, I, R>) -> Option<segments::raw::Data<'d, I, R>> {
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
        _: &mut (),
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, segments::assembly::Error>> {
        extend(state, source)
    }
    unsafe fn join<I: Copy + o3::mem::raw::Convert<()>>(
        state: &mut Self::Storage<I, Infallible>,
        _: &mut (),
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, segments::Error>> {
        unsafe { join(state, source, root) }
    }
    fn closed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Closed<I, R>>,
        source: Self::Storage<I, R>,
    ) -> slot::Occupied<'a, Self::Closed<I, R>> {
        output.insert(source)
    }
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        owner: slot::Occupied<'a, Option<segments::raw::Data<'d, I, R>>>,
        _: *mut MaybeUninit<Option<segments::raw::Data<'d, I, R>>>,
    ) -> slot::Occupied<'a, Option<segments::raw::Data<'d, I, R>>> {
        owner
    }
    fn poll<I: Copy, R: Copy>(
        source: &mut Self::Closed<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (source, budget, parts);
        Poll::Ready(Ok(()))
    }
    fn finish_part<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<&mut body::Body<'d, Self, I, R, admit::Finished>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let _ = (loan, ledger, event, budget);
        Poll::Ready(Ok(()))
    }
    fn finish<I: Copy, R: Copy>(
        owner: slot::Occupied<'_, Option<segments::raw::Data<'d, I, R>>>,
        _: (),
        _: (),
        _: usize,
    ) -> Option<segments::raw::Data<'d, I, R>> {
        owner.into_inner()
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
    fn into_owned<'a, I: Copy + 'a, R: Copy + 'a>(
        completed: Self::Completed<'a, I, R>,
    ) -> Self::Output<I, R>
    where
        'd: 'a,
    {
        completed.into_inner()
    }
    fn reject(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_join(error: &segments::Error) -> Reject {
        reject_segments(error)
    }
    fn reject_buffered(error: &Infallible) -> Reject {
        match *error {}
    }

    type Ready<'a> = &'a [u8];
    type Ranged<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges> =
        o3::buffer::hold::raw::Set<'ranges, &'frame [u8], N>;
    type FreshError = Infallible;

    fn fresh<'a>(source: &'a [u8], _: (), _: usize) -> Self::Ready<'a> {
        source
    }
    fn ranges<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges>(
        source: o3::buffer::hold::raw::Set<'ranges, &'frame [u8], N>,
        _: (),
        _: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, Infallible>
    {
        Ok(ControlFlow::Continue(source))
    }
    fn reject_fresh(error: &Infallible) -> Reject {
        match *error {}
    }
    type PageParts = ();
    type Ingress = crate::body::ingress::Pages<'d, Self>;
}

impl sealed::Buffer for Contiguous {}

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
    type Scan = ();
    type Part = storage::Shared<resident::State<'d>>;
    type Error = storage::AllocError;
    type JoinError = segments::Error;
    const INTAKE: Intake = Intake::Retain;
    fn source_parts<I: Copy, R: Copy>(source: &segments::raw::Data<'d, I, R>) -> segments::Count {
        segments::Count::new(source.count().get())
    }
    fn parts(parts: &segments::Count) -> &segments::Count {
        parts
    }
    fn from_credit(amount: &credit::Amount) -> segments::Count {
        *credit::Balance::parts(amount)
    }
    fn add_parts(
        current: segments::Count,
        added: segments::Count,
    ) -> Result<segments::Count, segments::assembly::Error> {
        current
            .checked_add(added)
            .ok_or(segments::assembly::Error::Total(
                segments::assembly::total::Error::Count(segments::assembly::Overflow {
                    current,
                    added,
                }),
            ))
    }
    fn measure<I: Copy, R: Copy>(
        source: &segments::raw::Data<'d, I, R>,
        parts: &segments::Count,
    ) -> credit::Amount {
        credit::Amount::new(source.len().get(), *parts)
    }
    fn empty<I: Copy, R: Copy>() -> Self::Storage<I, R> {
        None
    }
    fn from_source<I: Copy, R: Copy>(source: segments::raw::Data<'d, I, R>) -> Option<segments::raw::Data<'d, (), R>> {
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
        _: &mut (),
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, segments::assembly::Error>> {
        extend(state, source)
    }
    unsafe fn join<I: Copy + o3::mem::raw::Convert<()>>(
        state: &mut Self::Storage<I, Infallible>,
        _: &mut (),
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, segments::Error>> {
        unsafe { join(state, source, root) }
    }
    fn closed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Closed<I, R>>,
        source: Self::Storage<I, R>,
    ) -> slot::Occupied<'a, Self::Closed<I, R>> {
        output.insert(segments::raw::Normalize::new(source))
    }
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        owner: slot::Occupied<'a, Option<segments::raw::Data<'d, (), R>>>,
        output: *mut MaybeUninit<segments::raw::Normalize<'d, R>>,
    ) -> slot::Occupied<'a, segments::raw::Normalize<'d, R>> {
        let source = owner.into_inner();
        // SAFETY: consuming the old source ended its loan; the root owns the complete destination.
        unsafe { slot::raw::Vacant::new(&mut *output) }.insert(segments::raw::Normalize::new(source))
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
    fn finish_part<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<&mut body::Body<'d, Self, I, R, admit::Finished>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<Self::Part, Self::Error>> {
        let body = loan.value;
        let part =
            <Self as Buffer<'d>>::poll::<I, R>(&mut body.source, budget, body.account.parts());
        credit::Balance::retire(
            &mut body.account,
            ledger.amount(),
            credit::Amount::default(),
            event,
        );
        part
    }
    fn finish<I: Copy, R: Copy>(
        owner: slot::Occupied<'_, segments::raw::Normalize<'d, R>>,
        _: (),
        part: storage::Shared<resident::State<'d>>,
        _: usize,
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
            match unsafe {
                progress.try_step::<false>(
                    &mut *source,
                    NonZero::<usize>::MAX,
                    parts,
                )
            } {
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
    fn into_owned<'a, I: Copy + 'a, R: Copy + 'a>(
        completed: Self::Completed<'a, I, R>,
    ) -> Self::Output<I, R>
    where
        'd: 'a,
    {
        completed
    }
    fn reject(error: &storage::AllocError) -> Reject {
        match error {
            storage::AllocError::Capacity(_) => Reject::Internal,
            storage::AllocError::Exhausted(_) => Reject::Unavailable,
            storage::AllocError::Budget(error) => match *error {},
        }
    }
    fn reject_join(error: &segments::Error) -> Reject {
        reject_segments(error)
    }
    fn reject_buffered(_: &storage::AllocError) -> Reject {
        Reject::Unavailable
    }

    type Ready<'a> = &'a [u8];
    type Ranged<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges> = &'frame [u8];
    type FreshError = owned::Error;

    fn fresh<'a>(source: &'a [u8], _: (), _: usize) -> Self::Ready<'a> {
        source
    }
    fn ranges<'frame, 'ranges, N: o3::buffer::raw::Length + 'ranges>(
        source: o3::buffer::hold::raw::Set<'ranges, &'frame [u8], N>,
        _: (),
        _: usize,
    ) -> Result<ControlFlow<Self::Output<(), ()>, Self::Ranged<'frame, 'ranges, N>>, owned::Error>
    {
        source
            .try_slice()
            .map_err(storage::BuildError::from)
            .map_err(owned::Error::Build)
    }
    fn reject_fresh(_: &owned::Error) -> Reject {
        Reject::Unavailable
    }
    type PageParts = u16;
    type Ingress = crate::body::ingress::Pages<'d, Self>;
    fn range_count(parts: &u16, _: &crate::body::ingress::Ranges) -> usize {
        usize::from(*parts)
    }
    fn clear_ranges(parts: &mut u16, _: &mut crate::body::ingress::Ranges) {
        *parts = 0;
    }
    fn push_range(
        parts: &mut u16,
        _: &mut crate::body::ingress::Ranges,
        start: u16,
        end: u16,
    ) -> Result<(), crate::body::ingress::Error> {
        if start != end {
            *parts += 1;
        }
        Ok(())
    }
    fn page_parts(parts: &u16, _: &crate::body::ingress::Ranges) -> segments::Count {
        segments::Count::new(u32::from(*parts).max(1))
    }
    fn flush_page(
        parts: &mut u16,
        _: &mut crate::body::ingress::Ranges,
        page: storage::Shared,
    ) -> Result<Option<segments::raw::Data<'d>>, crate::body::ingress::Error> {
        *parts = 0;
        Ok(segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(page)))
    }
}

fn extend<'d>(
    state: &mut Option<segments::raw::Data<'d>>,
    source: Option<segments::raw::Data<'d>>,
) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, segments::assembly::Error>> {
    match source {
        Some(source) => segments::raw::Data::try_extend(state, source).map_err(|rejected| {
            let (source, error) = rejected.into_parts();
            Rejected::new(Some(source), error)
        }),
        None => Ok(()),
    }
}
unsafe fn join<'d, I: Copy, J: Copy + o3::mem::raw::Convert<I>>(
    state: &mut Option<segments::raw::Data<'d, I, Infallible>>,
    source: Option<segments::raw::Data<'d, J, Infallible>>,
    root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
) -> Result<(), Rejected<Option<segments::raw::Data<'d, J, Infallible>>, segments::Error>> {
    match source {
        Some(source) => unsafe { segments::raw::Data::try_join(state, source, root) }.map_err(|rejected| {
            let (source, error) = rejected.into_parts();
            Rejected::new(Some(source), error)
        }),
        None => Ok(()),
    }
}

impl<B: sealed::Buffer> sealed::Codec for B {}

impl<'d, B: Buffer<'d>> Codec<'d> for B {
    type Buffer = Self;
    type Open<I: Copy, R: Copy> = <Self as Buffer<'d>>::Storage<I, R>;
    type Finished<I: Copy, R: Copy> = <Self as Buffer<'d>>::Closed<I, R>;
    type Output<I: Copy, R: Copy> = <Self as Buffer<'d>>::Output<I, R>;
    type Context = ();
    type Part = <Self as Buffer<'d>>::Part;
    type Error = <Self as Buffer<'d>>::Error;
    type PushError = segments::assembly::Error;
    type JoinError = <Self as Buffer<'d>>::JoinError;
    type InitError = Infallible;
    type SeedError = Infallible;
    fn context(_: Id<'d>) {}
    fn start<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        _: (),
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, Infallible> {
        Ok(output.insert(<Self as Buffer<'d>>::empty::<I, R>()))
    }
    fn buffered<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Finished<I, R>>,
        _: (),
        source: <Self as Buffer<'d>>::Storage<I, R>,
        _: &mut <Self as Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Finished<I, R>>, Infallible> {
        Ok(<Self as Buffer<'d>>::closed::<I, R>(output, source))
    }
    fn seed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        _: (),
        source: <Self as Buffer<'d>>::Storage<I, R>,
        _: &mut <Self as Buffer<'d>>::Scan,
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, Infallible> {
        Ok(output.insert(source))
    }
    unsafe fn close_at<'a, I: Copy, R: Copy>(
        owner: slot::Occupied<'a, Self::Open<I, R>>,
        output: *mut MaybeUninit<Self::Finished<I, R>>,
    ) -> slot::Occupied<'a, Self::Finished<I, R>> {
        unsafe { <Self as Buffer<'d>>::close_at::<I, R>(owner, output) }
    }
    fn poll_open<I: Copy, R: Copy>(
        _: &mut Self::Open<I, R>,
        _: NonZero<usize>,
        _: &segments::Count,
    ) -> Poll<Result<(), <Self as Codec<'d>>::Error>> {
        Poll::Ready(Ok(()))
    }
    fn poll_finished<I: Copy, R: Copy>(
        state: &mut Self::Finished<I, R>,
        budget: NonZero<usize>,
        parts: &segments::Count,
    ) -> Poll<Result<<Self as Codec<'d>>::Part, <Self as Codec<'d>>::Error>> {
        <Self as Buffer<'d>>::poll::<I, R>(state, budget, parts)
    }
    fn finish_part<I: Copy, R: Copy, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<&mut body::Body<'d, Self, I, R, admit::Finished>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<<Self as Codec<'d>>::Part, <Self as Codec<'d>>::Error>> {
        <Self as Buffer<'d>>::finish_part::<I, R, O, E>(loan, ledger, event, budget)
    }
    fn finish<I: Copy, R: Copy>(
        owner: slot::Occupied<'_, Self::Finished<I, R>>,
        scan: <Self as Buffer<'d>>::Scan,
        part: <Self as Codec<'d>>::Part,
        len: usize,
    ) -> <Self as Codec<'d>>::Output<I, R> {
        <Self as Buffer<'d>>::finish::<I, R>(owner, scan, part, len)
    }
    fn push(
        state: &mut Self::Open<(), ()>,
        scan: &mut <Self as Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, Self::PushError>> {
        <Self as Buffer<'d>>::push(state, scan, source)
    }
    unsafe fn join<I: Copy + o3::mem::raw::Convert<()>>(
        state: &mut Self::Open<I, Infallible>,
        scan: &mut <Self as Buffer<'d>>::Scan,
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        root: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, <Self as Codec<'d>>::JoinError>> {
        unsafe { <Self as Buffer<'d>>::join(state, scan, source, root) }
    }
    fn reject(error: &<Self as Codec<'d>>::Error) -> Reject {
        <Self as Buffer<'d>>::reject(error)
    }
    fn reject_init(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_seed(error: &Infallible) -> Reject {
        match *error {}
    }
    fn reject_push(error: &Self::PushError) -> Reject {
        reject_assembly(error)
    }
    fn reject_join(error: &<Self as Codec<'d>>::JoinError) -> Reject {
        <Self as Buffer<'d>>::reject_join(error)
    }
}
impl<'d, T: json::segment::Decode<Id<'d>>> sealed::Codec for json::segment::Decoder<'d, T, Id<'d>> {}
impl<'d, T: json::segment::Decode<Id<'d>>> Codec<'d> for json::segment::Decoder<'d, T, Id<'d>> {
    type Buffer = Segmented;
    type Open<I: Copy, R: Copy> = json::segment::Decoder<'d, T, Id<'d>, Infallible, ()>;
    type Finished<I: Copy, R: Copy> = Self;
    type Context = Id<'d>;
    type Part = T;
    type Output<I: Copy, R: Copy> = T;
    type Error = json::parsing::Error<'d>;
    type PushError = json::segment::PushError;
    type JoinError = json::segment::PushError;
    type InitError = json::segment::Create;
    type SeedError = BranchError<Self::InitError, Self::JoinError>;

    fn context(id: Id<'d>) -> Id<'d> {
        id
    }
    fn start<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        context: Id<'d>,
    ) -> Result<slot::Occupied<'a, Self::Open<I, R>>, Self::InitError> {
        Self::try_feed(context, output)
    }
    fn buffered<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self>,
        context: Id<'d>,
        source: Option<segments::raw::Data<'d, I, R>>,
        _: &mut (),
    ) -> Result<slot::Occupied<'a, Self>, Self::InitError> {
        Self::try_scoped(source, context, output)
    }
    fn seed<'a, I: Copy, R: Copy>(
        output: slot::raw::Vacant<'a, Self::Open<I, R>>,
        context: Id<'d>,
        source: Option<segments::raw::Data<'d, I, R>>,
        _: &mut (),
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
        owner: slot::Occupied<'a, Self::Open<I, R>>,
        _: *mut MaybeUninit<Self>,
    ) -> slot::Occupied<'a, Self> {
        Self::close(owner)
    }

    fn poll_open<I: Copy, R: Copy>(
        state: &mut Self::Open<I, R>,
        budget: NonZero<usize>,
        _: &segments::Count,
    ) -> Poll<Result<(), Self::Error>> {
        match state.poll(budget, ControlFlow::Continue(())) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(ControlFlow::Continue(()))) => Poll::Ready(Ok(())),
            Poll::Ready(Ok(ControlFlow::Break((never, _)))) => match never {},
        }
    }
    fn poll_finished<I: Copy, R: Copy>(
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
    fn take_open<I: Copy, R: Copy>(state: &mut Self::Open<I, R>) -> (usize, segments::Count) {
        (state.take_bytes(), state.take_chunks())
    }
    fn take_finished<I: Copy, R: Copy>(
        state: &mut Self::Finished<I, R>,
    ) -> (usize, segments::Count) {
        (state.take_bytes(), state.take_chunks())
    }
    fn finish<I: Copy, R: Copy>(owner: slot::Occupied<'_, Self>, _: (), part: T, _: usize) -> T {
        drop(owner);
        part
    }
    fn reject(error: &Self::Error) -> Reject {
        match error {
            json::parsing::Error::Missing(_) => Reject::BadRequest,
            json::parsing::Error::Parse(
                json::Error::Invalid | json::Error::Depth | json::Error::Token(_),
            ) => Reject::BadRequest,
            json::parsing::Error::Parse(
                json::Error::Storage(json::Storage::Exhausted(_))
                | json::Error::Allocation(alloc::Error::Exhausted)
                | json::Error::Exhausted(_)
                | json::Error::Retain(_),
            ) => Reject::Unavailable,
            json::parsing::Error::Parse(
                json::Error::Storage(json::Storage::Capacity(_))
                | json::Error::Allocation(alloc::Error::Overflow)
                | json::Error::InputLength { .. }
                | json::Error::InputSegments { .. }
                | json::Error::OutputLength(_),
            ) => Reject::Internal,
        }
    }
    fn reject_init(error: &Self::InitError) -> Reject {
        match error {
            json::segment::Create::Exhausted => Reject::Unavailable,
            json::segment::Create::Overflow => Reject::Internal,
        }
    }
    fn reject_push(error: &Self::PushError) -> Reject {
        match error {
            json::segment::PushError::Complete
            | json::segment::PushError::Length { .. }
            | json::segment::PushError::Segments { .. } => Reject::BadRequest,
            json::segment::PushError::Allocation(alloc::Error::Exhausted) => Reject::Unavailable,
            json::segment::PushError::Allocation(alloc::Error::Overflow) => Reject::Internal,
        }
    }
    fn reject_join(error: &Self::JoinError) -> Reject {
        <Self as Codec<'d>>::reject_push(error)
    }
    fn reject_seed(error: &Self::SeedError) -> Reject {
        match error {
            BranchError::First(error) => <Self as Codec<'d>>::reject_init(error),
            BranchError::Second(error) => <Self as Codec<'d>>::reject_join(error),
        }
    }
    fn push(
        state: &mut json::segment::Decoder<'d, T, Id<'d>, Infallible, ()>,
        _: &mut (),
        source: Option<segments::raw::Data<'d>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d>>, json::segment::PushError>> {
        state.try_push(source)
    }
    unsafe fn finish_ingress<B: admit::Extent, O: credit::Origin, E: credit::Evidence>(
        loan: &mut credit::raw::Loan<
            &mut Body<'d, Self, (), (), admit::Open, credit::Amount, B>,
            O,
        >,
        pages: &mut crate::body::ingress::Pages<'d, Segmented>,
        ranges: &mut crate::body::ingress::Ranges,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<
        (),
        BranchError<
            crate::body::ingress::Error,
            crate::body::PushError<(), json::segment::PushError>,
        >,
    > {
        use crate::body::{
            PushError,
            ingress::{Ingress, Ranges},
        };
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
        let selected =
            unsafe { o3::buffer::hold::raw::Set::from_parts(&mut page, selected, len) };
        // SAFETY: the same EOF staging proof establishes a nonempty Set.
        // Header/total failure leaves the completed segments::raw::Data in its original Pages.
        let input = unsafe {
            segments::raw::Data::try_page::<_, crate::body::ingress::Error>(
                &mut pages.retained,
                selected,
            )
        }
        .map_err(First)?;

        let body::Body {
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
            .map_err(|error| Second(PushError::Body(crate::body::Error::Credit(error))))?;
        credit::Amount::commit(change, event);
        codec
            .try_push_page(input)
            .map_err(|rejected| Second(PushError::Codec(rejected).discard()))?;
        next.commit();
        ranges.clear();
        Ok(())
    }
    unsafe fn join<I: Copy + o3::mem::raw::Convert<()>>(
        state: &mut json::segment::Decoder<'d, T, Id<'d>, Infallible, ()>,
        _: &mut (),
        source: Option<segments::raw::Data<'d, I, Infallible>>,
        _: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<(), Rejected<Option<segments::raw::Data<'d, I, Infallible>>, json::segment::PushError>> {
        state.try_push(source)
    }
}
pub(super) fn finish<'d, I: Copy, R: Copy, C: Codec<'d>, A: Copy>(
    owner: slot::Occupied<'_, Body<'d, C, I, R, admit::Finished, A>>,
    part: C::Part,
) -> C::Output<I, R> {
    let len = owner.len();
    let mut vacant = mem::ManuallyDrop::new(owner.into_uninit());
    let pointer = vacant.get_mut().as_mut_ptr();
    let scan = unsafe { ptr::read(ptr::addr_of!((*pointer).scan)) };
    let source = unsafe { ptr::addr_of_mut!((*pointer).source) };
    let owner = unsafe {
        slot::raw::Vacant::new(&mut *source.cast::<MaybeUninit<C::Finished<I, R>>>()).assume_init()
    };
    C::finish::<I, R>(owner, scan, part, len)
}

pub fn complete<'a, 'd: 'a, C: Buffer<'d> + 'a, I: Copy + 'a, R: Copy + 'a>(
    mut owner: slot::Occupied<'a, Body<'d, C, I, R, admit::Buffered, C::Parts>>,
) -> Result<
    C::Completed<'a, I, R>,
    Rejected<slot::Occupied<'a, Body<'d, C, I, R, admit::Buffered, C::Parts>>, C::Error>,
> {
    let len = owner.length;
    let scan = owner.scan;
    let parts = owner.account;
    let source = ptr::addr_of_mut!(owner.get_mut().source);
    // SAFETY: source is this parent's original field; its remaining fields are Copy.
    unsafe { C::complete::<I, R, _>(owner, source, scan, &parts, len) }
}

pub(in crate::body) fn complete_pages<'a, 'd: 'a, C>(
    mut owner: slot::Occupied<'a, body::ingress::Pages<'d, C>>,
    scan: C::Scan,
    len: usize,
) -> Result<
    C::Completed<'a, (), ()>,
    Rejected<slot::Occupied<'a, body::ingress::Pages<'d, C>>, C::Error>,
>
where
    C: Buffer<'d, Storage<(), ()> = Option<segments::raw::Data<'d>>> + 'a,
{
    let parts = owner.parts;
    let pointer = ptr::from_mut(owner.get_mut());
    let source = unsafe { ptr::addr_of_mut!((*pointer).retained) };
    // SAFETY: source is this owner's original field; the disjoint fields are retired below.
    let value = unsafe { C::complete::<(), (), _>(owner, source, scan, &parts, len) }?;
    // SAFETY: completion transferred retained only, and the parent destructor is inactive.
    unsafe {
        ptr::drop_in_place(ptr::addr_of_mut!((*pointer).staging));
        ptr::drop_in_place(ptr::addr_of_mut!((*pointer).page_parts));
    }
    Ok(value)
}

pub(super) fn into_buffered<
    'a,
    'd,
    I: Copy,
    R: Copy,
    C: crate::body::Buffer<'d>,
    B: admit::Extent,
>(
    mut owner: slot::Occupied<'a, Body<'d, C, I, R, admit::Open, C::Parts, B>>,
    exact: usize,
) -> Result<
    slot::Occupied<'a, Body<'d, C, I, R, admit::Buffered, C::Parts>>,
    Rejected<slot::Occupied<'a, Body<'d, C, I, R, admit::Open, C::Parts, B>>, body::Error>,
> {
    const {
        assert!(
            mem::size_of::<Body<'d, C, I, R, admit::Buffered, C::Parts>>()
                <= mem::size_of::<Body<'d, C, I, R, admit::Open, C::Parts, B>>()
        );
        assert!(
            mem::align_of::<Body<'d, C, I, R, admit::Buffered, C::Parts>>()
                <= mem::align_of::<Body<'d, C, I, R, admit::Open, C::Parts, B>>()
        );
        assert!(
            mem::offset_of!(Body<'d, C, I, R, admit::Buffered, C::Parts>, source)
                == mem::offset_of!(Body<'d, C, I, R, admit::Open, C::Parts, B>, source)
        );
        assert!(
            mem::offset_of!(Body<'d, C, I, R, admit::Buffered, C::Parts>, scan)
                == mem::offset_of!(Body<'d, C, I, R, admit::Open, C::Parts, B>, scan)
        );
    }
    if let Err(error) = owner.get_mut().length.try_exact(exact) {
        return Err(Rejected::new(owner, error));
    }
    if let Err(error) = owner.length.try_check() {
        return Err(Rejected::new(owner, error));
    }
    let len = owner.len();
    let parts = owner.account;
    let mut vacant = mem::ManuallyDrop::new(owner.into_uninit());
    let output = vacant
        .get_mut()
        .as_mut_ptr()
        .cast::<Body<'d, C, I, R, admit::Buffered, C::Parts>>();
    // SAFETY: repr(C) and the const proofs retain source and scan at their original addresses.
    // The retired track and copied account have no destruction obligation.
    unsafe {
        ptr::addr_of_mut!((*output).length).write(len);
        ptr::addr_of_mut!((*output).account).write(parts);
        ptr::addr_of_mut!((*output).marker).write(core::marker::PhantomData);
        Ok(slot::raw::Vacant::new(&mut *output.cast::<MaybeUninit<_>>()).assume_init())
    }
}

impl<'d, I: Copy, R: Copy, C: crate::body::Buffer<'d>>
    crate::body::Body<'d, C, I, R, admit::Buffered>
{
    pub fn admit_at<'a, O: credit::Origin, E: credit::Evidence>(
        loan: credit::raw::Loan<slot::Occupied<'a, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) -> slot::Occupied<'a, crate::body::Body<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>>
    {
        const {
            assert!(
                mem::size_of::<
                    crate::body::Body<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>,
                >() <= mem::size_of::<Self>()
            );
            assert!(
                mem::align_of::<
                    crate::body::Body<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>,
                >() <= mem::align_of::<Self>()
            );
            assert!(
                mem::offset_of!(
                    crate::body::Body<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>,
                    source
                ) == mem::offset_of!(Self, source)
            );
            assert!(
                mem::offset_of!(
                    crate::body::Body<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>,
                    length
                ) == mem::offset_of!(Self, length)
            );
            assert!(
                mem::offset_of!(
                    crate::body::Body<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>,
                    scan
                ) == mem::offset_of!(Self, scan)
            );
        }
        let credit::raw::Loan { value, origin } = loan;
        let mut vacant = mem::ManuallyDrop::new(value.into_uninit());
        let pointer = vacant.get_mut().as_mut_ptr();
        // SAFETY: this consumed body retains its initialized fields at their original addresses.
        let credit = unsafe { ptr::read(ptr::addr_of!((*pointer).account)) };
        let parts = C::from_credit(&credit);
        C::admit(credit, origin, ledger, event);
        let output =
            pointer
                .cast::<crate::body::Body<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>>(
                );
        // SAFETY: the admitted layouts share their unchanged prefix and this field is unpublished.
        unsafe { ptr::addr_of_mut!((*output).account).write(parts) };
        // SAFETY: the same slot owns the complete admitted destination and every field is initialized.
        unsafe {
            slot::raw::Vacant::new(&mut *output.cast::<MaybeUninit<
                crate::body::Body<'d, C, I, R, admit::Buffered, <C as Buffer<'d>>::Parts>,
            >>())
            .assume_init()
        }
    }
}
pub(super) fn start<'a, 'd, I: Copy, R: Copy, C: Codec<'d>, A, B: admit::Extent>(
    mut output: slot::raw::Vacant<'a, Body<'d, C, I, R, admit::Open, A, B>>,
    context: C::Context,
    scan: <C::Buffer as Buffer<'d>>::Scan,
    track: admit::Track<admit::Open, B>,
    credit: A,
) -> Result<slot::Occupied<'a, Body<'d, C, I, R, admit::Open, A, B>>, C::InitError> {
    let pointer = output.get_mut().as_mut_ptr();
    // SAFETY: this vacancy owns the whole uninitialized receiver; codec is one disjoint field.
    let codec = unsafe {
        slot::raw::Vacant::new(
            &mut *ptr::addr_of_mut!((*pointer).source).cast::<MaybeUninit<C::Open<I, R>>>(),
        )
    };
    let codec = C::start::<I, R>(codec, context)?;
    // SAFETY: codec initialized its supplied field; the remaining prefix is disjoint and vacant.
    unsafe {
        ptr::addr_of_mut!((*pointer).length).write(track);
        ptr::addr_of_mut!((*pointer).account).write(credit);
        ptr::addr_of_mut!((*pointer).scan).write(scan);
        ptr::addr_of_mut!((*pointer).marker).write(core::marker::PhantomData);
    }
    drop(codec.into_uninit());
    // SAFETY: every field of this exact receiver is now initialized once.
    Ok(unsafe { output.assume_init() })
}

pub(super) fn buffered<'a, 'd, I: Copy, R: Copy, C: Codec<'d>, A>(
    mut output: slot::raw::Vacant<'a, Body<'d, C, I, R, admit::Finished, A>>,
    context: C::Context,
    source: <C::Buffer as Buffer<'d>>::Storage<I, R>,
    track: usize,
    mut scan: <C::Buffer as Buffer<'d>>::Scan,
    credit: A,
) -> Result<slot::Occupied<'a, Body<'d, C, I, R, admit::Finished, A>>, C::InitError> {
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
        ptr::addr_of_mut!((*pointer).marker).write(core::marker::PhantomData);
    }
    drop(codec.into_uninit());
    // SAFETY: all fields are initialized in this original final destination.
    Ok(unsafe { output.assume_init() })
}

impl<'d, I: Copy, R: Copy, C: Buffer<'d>, B: admit::Extent>
    Body<'d, C, I, R, admit::Open, C::Credit, B>
{
    /// # Safety
    /// The issuing root retires the old tag and owns both complete layouts at the destination.
    pub unsafe fn into_body_at<'a, O: credit::Origin>(
        loan: credit::raw::Loan<slot::Occupied<'a, Self>, O>,
        output: *mut MaybeUninit<crate::body::Body<'d, C, I, R, admit::Buffered>>,
    ) -> Result<
        credit::raw::Loan<slot::Occupied<'a, crate::body::Body<'d, C, I, R, admit::Buffered>>, O>,
        Rejected<credit::raw::Loan<slot::Occupied<'a, Self>, O>, crate::body::Error>,
    > {
        if let Err(error) = loan.value.length.try_check() {
            return Err(Rejected::new(loan, error));
        }
        let credit::raw::Loan { value, origin } = loan;
        let len = value.len();
        let mut vacant = mem::ManuallyDrop::new(value.into_uninit());
        let pointer = vacant.get_mut().as_mut_ptr();
        // SAFETY: this consumed receiver is the unique owner of the selected fields.
        let (parts, scan, source) = unsafe {
            (
                ptr::read(ptr::addr_of!((*pointer).account)),
                ptr::read(ptr::addr_of!((*pointer).scan)),
                ptr::addr_of_mut!((*pointer).source),
            )
        };
        // SAFETY: the open codec is initialized and is the remaining owned field.
        let codec = unsafe {
            slot::raw::Vacant::new(&mut *source.cast::<MaybeUninit<C::Storage<I, R>>>())
                .assume_init()
        };
        let source = codec.into_inner();
        // SAFETY: all old fields were consumed before the same root opens its destination.
        let value = unsafe { slot::raw::Vacant::new(&mut *output) }.insert(crate::body::Body {
            source,
            length: len,
            scan,
            account: parts,
            marker: core::marker::PhantomData,
        });
        Ok(credit::raw::Loan { value, origin })
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>, B: admit::Extent>
    Body<'d, C, I, R, admit::Open, <C::Buffer as Buffer<'d>>::Credit, B>
{
    /// # Safety
    /// The issuing root retires the old tag and owns both complete receiver layouts,
    /// including the target codec's open and finished layouts at this destination.
    pub unsafe fn seed_at<'a, O: credit::Origin>(
        loan: credit::raw::Loan<
            slot::Occupied<
                'a,
                Body<'d, C::Buffer, I, R, admit::Open, <C::Buffer as Buffer<'d>>::Credit, B>,
            >,
            O,
        >,
        output: *mut MaybeUninit<Self>,
        context: C::Context,
    ) -> Result<credit::raw::Loan<slot::Occupied<'a, Self>, O>, (credit::Release<O>, C::SeedError)>
    {
        let credit::raw::Loan { value, origin } = loan;
        let mut vacant = mem::ManuallyDrop::new(value.into_uninit());
        let previous = vacant.get_mut().as_mut_ptr();
        // SAFETY: the consumed root owns each initialized field exactly once.
        let (credit, mut scan, track, source) = unsafe {
            (
                ptr::read(ptr::addr_of!((*previous).account)),
                ptr::read(ptr::addr_of!((*previous).scan)),
                ptr::read(ptr::addr_of!((*previous).length)),
                ptr::addr_of_mut!((*previous).source),
            )
        };
        // SAFETY: the parent no longer has a destructor; this is its remaining codec.
        let codec = unsafe {
            slot::raw::Vacant::new(
                &mut *source.cast::<MaybeUninit<<C::Buffer as Buffer<'d>>::Storage<I, R>>>(),
            )
            .assume_init()
        };
        let source = codec.into_inner();
        // SAFETY: this root owns both codec phase layouts at the first repr(C) field.
        let target = output.cast::<Self>();
        let destination = unsafe { ptr::addr_of_mut!((*target).source) };
        let vacant = unsafe {
            slot::raw::Vacant::new(&mut *destination.cast::<MaybeUninit<C::Open<I, R>>>())
        };
        let codec = match C::seed::<I, R>(vacant, context, source, &mut scan) {
            Ok(codec) => codec,
            Err(error) => {
                return Err((
                    credit::Release::new(credit::Balance::amount(credit), origin),
                    error,
                ));
            }
        };

        drop(codec.into_uninit());
        // SAFETY: the codec is initialized; these Copy fields are disjoint and vacant.
        unsafe {
            ptr::addr_of_mut!((*target).account).write(credit);
            ptr::addr_of_mut!((*target).scan).write(scan);
            ptr::addr_of_mut!((*target).length).write(track);
            ptr::addr_of_mut!((*target).marker).write(core::marker::PhantomData);
        }
        Ok(credit::raw::Loan {
            value: unsafe { slot::raw::Vacant::new(&mut *output).assume_init() },
            origin,
        })
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>> Body<'d, C, I, R, admit::Finished> {
    /// # Safety
    /// The issuing root retires the old tag and owns the body and both codec phase layouts.
    pub unsafe fn seed_at<'a, O: credit::Origin>(
        loan: credit::raw::Loan<
            slot::Occupied<'a, crate::body::Body<'d, C::Buffer, I, R, admit::Buffered>>,
            O,
        >,
        output: *mut MaybeUninit<Self>,
        context: C::Context,
    ) -> Result<credit::raw::Loan<slot::Occupied<'a, Self>, O>, (credit::Release<O>, C::SeedError)>
    {
        let credit::raw::Loan { value, origin } = loan;
        let mut vacant = value.into_uninit();
        let pointer = vacant.get_mut().as_mut_ptr();
        // SAFETY: the consumed complete input owns these exact initialized fields.
        let (source, mut scan, credit, length) = unsafe {
            (
                ptr::read(ptr::addr_of!((*pointer).source)),
                ptr::read(ptr::addr_of!((*pointer).scan)),
                ptr::read(ptr::addr_of!((*pointer).account)),
                ptr::read(ptr::addr_of!((*pointer).length)),
            )
        };
        drop(vacant);
        // SAFETY: this root owns both codec phase layouts at the first repr(C) field.
        let target = output.cast::<Self>();
        let destination = unsafe { ptr::addr_of_mut!((*target).source) };
        let vacant = unsafe {
            slot::raw::Vacant::new(&mut *destination.cast::<MaybeUninit<C::Open<I, R>>>())
        };
        let codec = match C::seed::<I, R>(vacant, context, source, &mut scan) {
            Ok(codec) => codec,
            Err(error) => {
                return Err((
                    credit::Release::new(credit::Balance::amount(credit), origin),
                    error,
                ));
            }
        };
        let codec = unsafe { C::close_at::<I, R>(codec, destination.cast()) };
        drop(codec.into_uninit());
        // SAFETY: the codec is initialized; these Copy fields are disjoint and vacant.
        unsafe {
            ptr::addr_of_mut!((*target).account).write(credit);
            ptr::addr_of_mut!((*target).scan).write(scan);
            ptr::addr_of_mut!((*target).length).write(length);
            ptr::addr_of_mut!((*target).marker).write(core::marker::PhantomData);
        }
        Ok(credit::raw::Loan {
            value: unsafe { slot::raw::Vacant::new(&mut *output).assume_init() },
            origin,
        })
    }
}

unsafe fn close<'a, 'd, I: Copy, R: Copy, C: Codec<'d>, A: Copy, B: admit::Extent>(
    mut owner: slot::Occupied<'a, Body<'d, C, I, R, admit::Open, A, B>>,
    output: *mut MaybeUninit<Body<'d, C, I, R, admit::Finished, A>>,
    exact: Option<usize>,
) -> Result<
    slot::Occupied<'a, Body<'d, C, I, R, admit::Finished, A>>,
    Rejected<slot::Occupied<'a, Body<'d, C, I, R, admit::Open, A, B>>, crate::body::Error>,
> {
    const {
        assert!(
            mem::offset_of!(Body<'d, C, I, R, admit::Open, A, B>, source)
                == mem::offset_of!(Body<'d, C, I, R, admit::Finished, A>, source)
        );
    }
    if let Some(len) = exact
        && let Err(error) = owner.get_mut().length.try_exact(len)
    {
        return Err(Rejected::new(owner, error));
    }
    if let Err(error) = owner.length.try_check() {
        return Err(Rejected::new(owner, error));
    }
    let len = owner.length.len();
    let mut vacant = mem::ManuallyDrop::new(owner.into_uninit());
    let pointer = vacant.get_mut().as_mut_ptr();
    // Copy fields leave the source's expansion region before the phase change.
    let (account, scan) = unsafe {
        (
            ptr::read(ptr::addr_of!((*pointer).account)),
            ptr::read(ptr::addr_of!((*pointer).scan)),
        )
    };
    let source = unsafe { ptr::addr_of_mut!((*pointer).source) };
    // SAFETY: the old parent destructor was consumed and this is its sole initialized codec.
    let codec = unsafe {
        slot::raw::Vacant::new(&mut *source.cast::<MaybeUninit<C::Open<I, R>>>()).assume_init()
    };
    let destination = output.cast::<Body<'d, C, I, R, admit::Finished, A>>();
    // SAFETY: the root owns both full layouts. The old track has no destructor;
    // its length is retained locally before expansion can overwrite that tail.
    let codec =
        unsafe { C::close_at::<I, R>(codec, ptr::addr_of_mut!((*destination).source).cast()) };
    drop(codec.into_uninit());
    // SAFETY: the codec occupies only its field; the finished length tail is vacant.
    unsafe {
        ptr::addr_of_mut!((*destination).length).write(len);
        ptr::addr_of_mut!((*destination).account).write(account);
        ptr::addr_of_mut!((*destination).scan).write(scan);
        ptr::addr_of_mut!((*destination).marker).write(core::marker::PhantomData);
    };
    // SAFETY: the unchanged credit/scan, closed codec and length form the finished receiver.
    Ok(unsafe { slot::raw::Vacant::new(&mut *output).assume_init() })
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>, A: credit::Balance, B: admit::Extent>
    Body<'d, C, I, R, admit::Open, A, B>
{
    /// # Safety
    /// The issuing root owns both receiver layouts at the same base and retires its old tag.
    pub unsafe fn close_at<'a, O: credit::Origin>(
        loan: credit::raw::Loan<slot::Occupied<'a, Self>, O>,
        output: *mut MaybeUninit<Body<'d, C, I, R, admit::Finished, A>>,
    ) -> Result<
        credit::raw::Loan<slot::Occupied<'a, Body<'d, C, I, R, admit::Finished, A>>, O>,
        Rejected<credit::raw::Loan<slot::Occupied<'a, Self>, O>, crate::body::Error>,
    > {
        unsafe { close_loan(loan, output, None) }
    }

    /// # Safety
    /// The issuing root owns both receiver layouts at the same base and retires its old tag.
    pub unsafe fn close_exact_at<'a, O: credit::Origin>(
        loan: credit::raw::Loan<slot::Occupied<'a, Self>, O>,
        output: *mut MaybeUninit<Body<'d, C, I, R, admit::Finished, A>>,
        len: usize,
    ) -> Result<
        credit::raw::Loan<slot::Occupied<'a, Body<'d, C, I, R, admit::Finished, A>>, O>,
        Rejected<credit::raw::Loan<slot::Occupied<'a, Self>, O>, crate::body::Error>,
    > {
        unsafe { close_loan(loan, output, Some(len)) }
    }
}

unsafe fn close_loan<
    'a,
    'd,
    I: Copy,
    R: Copy,
    C: Codec<'d>,
    A: credit::Balance,
    O: credit::Origin,
    B: admit::Extent,
>(
    loan: credit::raw::Loan<slot::Occupied<'a, Body<'d, C, I, R, admit::Open, A, B>>, O>,
    output: *mut MaybeUninit<Body<'d, C, I, R, admit::Finished, A>>,
    exact: Option<usize>,
) -> Result<
    credit::raw::Loan<slot::Occupied<'a, Body<'d, C, I, R, admit::Finished, A>>, O>,
    Rejected<
        credit::raw::Loan<slot::Occupied<'a, Body<'d, C, I, R, admit::Open, A, B>>, O>,
        crate::body::Error,
    >,
> {
    let credit::raw::Loan { value, origin } = loan;
    match unsafe { close(value, output, exact) } {
        Ok(value) => Ok(credit::raw::Loan { value, origin }),
        Err(failed) => {
            let (value, error) = failed.into_parts();
            Err(Rejected::new(credit::raw::Loan { value, origin }, error))
        }
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>, B: admit::Extent>
    Body<'d, C, I, R, admit::Open, <C::Buffer as Buffer<'d>>::Parts, B>
{
    /// # Safety
    /// The issuing root owns both receiver layouts at the same base and retires its old tag.
    pub unsafe fn close_buffered_at<'a>(
        owner: slot::Occupied<'a, Self>,
        output: *mut MaybeUninit<
            Body<'d, C, I, R, admit::Finished, <C::Buffer as Buffer<'d>>::Parts>,
        >,
    ) -> Result<
        slot::Occupied<'a, Body<'d, C, I, R, admit::Finished, <C::Buffer as Buffer<'d>>::Parts>>,
        Rejected<slot::Occupied<'a, Self>, crate::body::Error>,
    > {
        unsafe { close(owner, output, None) }
    }

    /// # Safety
    /// The issuing root owns both receiver layouts at the same base and retires its old tag.
    pub unsafe fn close_buffered_exact_at<'a>(
        owner: slot::Occupied<'a, Self>,
        output: *mut MaybeUninit<
            Body<'d, C, I, R, admit::Finished, <C::Buffer as Buffer<'d>>::Parts>,
        >,
        len: usize,
    ) -> Result<
        slot::Occupied<'a, Body<'d, C, I, R, admit::Finished, <C::Buffer as Buffer<'d>>::Parts>>,
        Rejected<slot::Occupied<'a, Self>, crate::body::Error>,
    > {
        unsafe { close(owner, output, Some(len)) }
    }
}
