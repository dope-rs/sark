use core::{mem::{self, MaybeUninit}, ptr};

use dope_core::BranchError;
use o3::mem::slot;

use crate::body::{Codec, Receiving, admit, credit};

pub(super) fn finish<'d, C: Codec<'d, Credit = A>, A: credit::Balance, O: credit::Origin>(
    loan: credit::Loan<slot::Occupied<'_, Receiving<'d, C, admit::Finished, A>>, O>,
    part: C::Part,
) -> (C::Output, C::Admitted<O>) {
    let credit::Loan { value, origin } = loan;
    let amount = value.credit;
    let len = value.len();
    let mut vacant = value.into_uninit();
    let pointer = vacant.get_mut().as_mut_ptr();
    let scan = unsafe { ptr::read(ptr::addr_of!((*pointer).scan)) };
    let codec = unsafe { ptr::addr_of_mut!((*pointer).codec) };
    drop(vacant);
    let owner = unsafe {
        slot::Vacant::new(&mut *codec.cast::<MaybeUninit<C::State<admit::Finished>>>())
            .assume_init()
    };
    (C::finish(owner, scan, part, len), C::admitted(amount, origin))
}

pub(super) fn finish_buffered<'d, C: Codec<'d>>(
    owner: slot::Occupied<'_, Receiving<'d, C, admit::Finished, C::Parts>>,
    part: C::Part,
) -> C::Output {
    let len = owner.len();
    let mut vacant = owner.into_uninit();
    let pointer = vacant.get_mut().as_mut_ptr();
    let scan = unsafe { ptr::read(ptr::addr_of!((*pointer).scan)) };
    let codec = unsafe { ptr::addr_of_mut!((*pointer).codec) };
    drop(vacant);
    let owner = unsafe {
        slot::Vacant::new(&mut *codec.cast::<MaybeUninit<C::State<admit::Finished>>>())
            .assume_init()
    };
    C::finish(owner, scan, part, len)
}

pub(super) fn into_buffered<'a, 'd, C: crate::body::Buffered<'d>, B: admit::Extent>(
    mut owner: slot::Occupied<'a, Receiving<'d, C, admit::Open, C::Parts, B>>,
    exact: usize,
) -> Result<crate::body::Body<'d, C>, Rejected<slot::Occupied<'a, Receiving<'d, C, admit::Open, C::Parts, B>>, crate::body::Error>> {
    if let Err(error) = owner.get_mut().track.try_exact(exact) {
        return Err(Rejected::new(owner, error));
    }
    if let Err(error) = owner.track.try_check() {
        return Err(Rejected::new(owner, error));
    }
    let len = owner.len();
    let mut vacant = owner.into_uninit();
    let pointer = vacant.get_mut().as_mut_ptr();
    // SAFETY: the consumed receiver is the unique owner of these disjoint fields.
    let (parts, scan, codec) = unsafe {
        (ptr::read(ptr::addr_of!((*pointer).credit)),
         ptr::read(ptr::addr_of!((*pointer).scan)), ptr::addr_of_mut!((*pointer).codec))
    };
    drop(vacant);
    // SAFETY: this is the remaining initialized field of that consumed receiver.
    let codec = unsafe { slot::Vacant::new(&mut *codec.cast::<MaybeUninit<C::State<admit::Open>>>()).assume_init() };
    Ok(crate::body::Body { source: C::into_source(codec), len, scan, parts })
}

impl<'d, C: crate::body::Buffered<'d>> crate::body::Body<'d, C, C::Credit> {
    pub fn empty<'a>(
        output: slot::Vacant<'a, Self>, _: admit::Empty,
    ) -> slot::Occupied<'a, Self> {
        output.insert(Self {
            source: Source::EMPTY, len: 0, scan: C::Scan::default(), parts: C::Credit::default(),
        })
    }

    pub fn admit<O: credit::Origin, E: credit::Evidence>(
        loan: credit::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>, event: &mut E,
    ) -> crate::body::Body<'d, C> {
        let credit::Loan { value, origin } = loan;
        let mut vacant = value.into_uninit();
        let pointer = vacant.get_mut().as_mut_ptr();
        // SAFETY: the consumed body owns these disjoint fields exactly once.
        let (source, len, scan, credit) = unsafe {
            (ptr::read(ptr::addr_of!((*pointer).source)),
             ptr::read(ptr::addr_of!((*pointer).len)),
             ptr::read(ptr::addr_of!((*pointer).scan)),
             ptr::read(ptr::addr_of!((*pointer).parts)))
        };
        drop(vacant);
        let parts = C::from_credit(&credit);
        credit::Admitted::admit(C::admitted(credit, origin), ledger, event);
        crate::body::Body { source, len, scan, parts }
    }

    pub fn release<O: credit::Origin>(
        loan: credit::Loan<slot::Occupied<'_, Self>, O>,
    ) -> credit::Release<O> {
        let credit::Loan { value, origin } = loan;
        let amount = credit::Balance::amount(value.parts);
        drop(value);
        credit::Release::new(amount, origin)
    }
}

use core::{convert::Infallible, num::NonZero, ops::ControlFlow, task::Poll};

use o3::{
    alloc,
    buffer::{resident, segments::{self, Source}, storage},
    mem::Rejected,
};
use sark_http::request::Id;
use sark_json as json;

use crate::{body::{AsciiU64, Buffered, Contiguous, Intake, Segmented, stream::sealed}, route::Reject};

unsafe fn same<'a, T>(
    owner: slot::Occupied<'a, T>,
    output: *mut MaybeUninit<T>,
) -> slot::Occupied<'a, T> {
    drop(owner.into_uninit());
    // SAFETY: the selected root proves that output is this exact occupied field.
    unsafe { slot::Vacant::new(&mut *output).assume_init() }
}

fn plain<P: admit::Phase>() -> Poll<Result<ControlFlow<(P::End, ()), P::Wait>, Infallible>> {
    Poll::Ready(Ok(match P::BOUNDARY {
        ControlFlow::Break(end) => ControlFlow::Break((end, ())),
        ControlFlow::Continue(wait) => ControlFlow::Continue(wait),
    }))
}

fn reject_assembly(error: &segments::assembly::Error) -> Reject {
    use segments::assembly::Error;
    match error {
        Error::Metadata(alloc::Error::Exhausted)
        | Error::Nodes { allocation: alloc::Error::Exhausted, .. }
        | Error::Descriptors { allocation: alloc::Error::Exhausted, .. } => Reject::Unavailable,
        Error::Metadata(alloc::Error::Overflow)
        | Error::Nodes { allocation: alloc::Error::Overflow, .. }
        | Error::Descriptors { allocation: alloc::Error::Overflow, .. }
        | Error::Total(_) => Reject::Internal,
    }
}

fn reject_segments(error: &segments::Error) -> Reject {
    match error {
        segments::Error::SegmentCapacity(_)
        | segments::Error::ChainCapacity(_)
        | segments::Error::Retain(_) => Reject::PayloadTooLarge,
        segments::Error::DifferentPool
        | segments::Error::Count(_)
        | segments::Error::Logical(_)
        | segments::Error::Resident(_)
        | segments::Error::Boundary(_) => Reject::Internal,
    }
}

fn scan_ascii(scan: &mut AsciiU64, source: Source<'_>) {
    for bytes in source.segments() { scan.push(bytes); }
}

impl sealed::Codec for () {}

impl<'d> Codec<'d> for () {
    type Credit = ();
    type Parts = ();
    type Buffer = ();
    type Admitted<O: credit::Origin> = credit::Release<O>;
    type State<P: admit::Phase> = ();
    type Scan = ();
    type Context = ();
    type Part = ();
    type Output = crate::body::Len;
    type Error = Infallible;
    type PushError = segments::assembly::Error;
    type JoinError = Infallible;
    type InitError = Infallible;
    const INTAKE: Intake = Intake::Discard;

    fn admitted<O: credit::Origin>((): (), origin: O) -> credit::Release<O> {
        credit::Release::new(credit::Amount::default(), origin)
    }
    fn context(_: Id<'d>) {}
    fn start<'a>(output: slot::Vacant<'a, ()>, _: ()) -> Result<slot::Occupied<'a, ()>, Infallible> {
        Ok(output.insert(()))
    }
    fn buffered<'a>(output: slot::Vacant<'a, ()>, _: (), source: Source<'d>, _: &mut ())
        -> Result<slot::Occupied<'a, ()>, Infallible>
    {
        drop(source);
        Ok(output.insert(()))
    }
    unsafe fn close_at<'a>(owner: slot::Occupied<'a, ()>, output: *mut MaybeUninit<()>)
        -> slot::Occupied<'a, ()>
    {
        unsafe { same(owner, output) }
    }
    fn push(_: &mut (), _: &mut (), source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, segments::assembly::Error>>
    {
        drop(source);
        Ok(())
    }
    fn join(_: &mut (), _: &mut (), source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, Infallible>>
    {
        drop(source);
        Ok(())
    }
    fn poll<P: admit::Phase>(_: &mut (), _: NonZero<usize>, _: &segments::Count)
        -> Poll<Result<ControlFlow<(P::End, ()), P::Wait>, Infallible>>
    {
        plain::<P>()
    }
    fn finish(owner: slot::Occupied<'_, ()>, _: (), _: (), len: usize) -> Self::Output {
        drop(owner);
        crate::body::Len(len)
    }
    fn reject(error: &Infallible) -> Reject { match *error {} }
    fn reject_init(error: &Infallible) -> Reject { match *error {} }
    fn reject_push(error: &Self::PushError) -> Reject { reject_assembly(error) }
    fn reject_join(error: &Infallible) -> Reject { match *error {} }

}

impl<'d> Buffered<'d> for () {
    type PageParts = ();
    fn retained<P: admit::Phase>(_: &(), _: usize, _: &()) -> credit::Amount { credit::Amount::default() }
    fn into_source(state: slot::Occupied<'_, ()>) -> Source<'d> {
        drop(state);
        Source::EMPTY
    }
    fn complete(body: crate::body::Body<'d, Self>)
        -> Result<Self::Output, Rejected<crate::body::Body<'d, Self>, Infallible>>
    {
        Ok(crate::body::Len(body.len))
    }
    fn reject_buffered(error: &Infallible) -> Reject { match *error {} }
}

impl sealed::Codec for AsciiU64 {}

impl<'d> Codec<'d> for AsciiU64 {
    type Credit = ();
    type Parts = ();
    type Buffer = Self;
    type Admitted<O: credit::Origin> = ();
    type State<P: admit::Phase> = ();
    type Scan = Self;
    type Context = ();
    type Part = ();
    type Output = crate::body::ascii_u64::Ready;
    type Error = Infallible;
    type PushError = segments::assembly::Error;
    type JoinError = Infallible;
    type InitError = Infallible;
    const INTAKE: Intake = Intake::Scan;

    fn admitted<O: credit::Origin>((): (), _: O) {}
    fn context(_: Id<'d>) {}
    fn start<'a>(output: slot::Vacant<'a, ()>, _: ()) -> Result<slot::Occupied<'a, ()>, Infallible> {
        Ok(output.insert(()))
    }
    fn buffered<'a>(output: slot::Vacant<'a, ()>, _: (), source: Source<'d>, scan: &mut Self)
        -> Result<slot::Occupied<'a, ()>, Infallible>
    {
        scan_ascii(scan, source);
        Ok(output.insert(()))
    }
    fn scan(scan: &mut Self, bytes: &[u8]) { scan.push(bytes); }
    unsafe fn close_at<'a>(owner: slot::Occupied<'a, ()>, output: *mut MaybeUninit<()>)
        -> slot::Occupied<'a, ()>
    {
        unsafe { same(owner, output) }
    }
    fn push(_: &mut (), scan: &mut Self, source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, segments::assembly::Error>>
    {
        scan_ascii(scan, source);
        Ok(())
    }
    fn join(_: &mut (), scan: &mut Self, source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, Infallible>>
    {
        scan_ascii(scan, source);
        Ok(())
    }
    fn poll<P: admit::Phase>(_: &mut (), _: NonZero<usize>, _: &segments::Count)
        -> Poll<Result<ControlFlow<(P::End, ()), P::Wait>, Infallible>>
    {
        plain::<P>()
    }
    fn finish(owner: slot::Occupied<'_, ()>, scan: Self, _: (), _: usize) -> Self::Output {
        drop(owner);
        scan.into_ready()
    }
    fn reject(error: &Infallible) -> Reject { match *error {} }
    fn reject_init(error: &Infallible) -> Reject { match *error {} }
    fn reject_push(error: &Self::PushError) -> Reject { reject_assembly(error) }
    fn reject_join(error: &Infallible) -> Reject { match *error {} }

}

impl<'d> Buffered<'d> for AsciiU64 {
    type PageParts = ();
    fn retained<P: admit::Phase>(_: &(), _: usize, _: &()) -> credit::Amount { credit::Amount::default() }
    fn into_source(state: slot::Occupied<'_, ()>) -> Source<'d> {
        drop(state);
        Source::EMPTY
    }
    fn complete(body: crate::body::Body<'d, Self>)
        -> Result<Self::Output, Rejected<crate::body::Body<'d, Self>, Infallible>>
    {
        Ok(body.scan.into_ready())
    }
    fn reject_buffered(error: &Infallible) -> Reject { match *error {} }
}

impl sealed::Codec for Segmented {}

impl<'d> Codec<'d> for Segmented {
    type Credit = credit::Amount;
    type Parts = ();
    type Buffer = Self;
    type Admitted<O: credit::Origin> = credit::Release<O>;
    type State<P: admit::Phase> = Source<'d>;
    type Scan = ();
    type Context = ();
    type Part = ();
    type Output = Source<'d>;
    type Error = Infallible;
    type PushError = segments::assembly::Error;
    type JoinError = segments::Error;
    type InitError = Infallible;
    const INTAKE: Intake = Intake::Retain;

    fn admitted<O: credit::Origin>(amount: credit::Amount, origin: O) -> credit::Release<O> {
        credit::Release::new(amount, origin)
    }
    fn context(_: Id<'d>) {}
    fn start<'a>(output: slot::Vacant<'a, Source<'d>>, _: ())
        -> Result<slot::Occupied<'a, Source<'d>>, Infallible>
    {
        Ok(output.insert(Source::EMPTY))
    }
    fn buffered<'a>(output: slot::Vacant<'a, Source<'d>>, _: (), source: Source<'d>, _: &mut ())
        -> Result<slot::Occupied<'a, Source<'d>>, Infallible>
    {
        Ok(output.insert(source))
    }
    unsafe fn close_at<'a>(owner: slot::Occupied<'a, Source<'d>>, output: *mut MaybeUninit<Source<'d>>)
        -> slot::Occupied<'a, Source<'d>>
    {
        unsafe { same(owner, output) }
    }
    fn push(state: &mut Source<'d>, _: &mut (), source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, segments::assembly::Error>>
    {
        state.try_append(source)
    }
    fn join(state: &mut Source<'d>, _: &mut (), mut source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, segments::Error>>
    {
        state.try_join(&mut source).map_err(|error| Rejected::new(source, error))
    }
    fn poll<P: admit::Phase>(_: &mut Source<'d>, _: NonZero<usize>, _: &segments::Count)
        -> Poll<Result<ControlFlow<(P::End, ()), P::Wait>, Infallible>>
    {
        plain::<P>()
    }
    fn finish(owner: slot::Occupied<'_, Source<'d>>, _: (), _: (), _: usize) -> Source<'d> { owner.into_inner() }
    fn reject(error: &Infallible) -> Reject { match *error {} }
    fn reject_init(error: &Infallible) -> Reject { match *error {} }
    fn reject_push(error: &Self::PushError) -> Reject { reject_assembly(error) }
    fn reject_join(error: &segments::Error) -> Reject { reject_segments(error) }

}

impl<'d> Buffered<'d> for Segmented {
    type PageParts = ();
    fn retained<P: admit::Phase>(state: &Source<'d>, _: usize, _: &()) -> credit::Amount {
        credit::Amount::new(state.len(), state.count())
    }
    fn into_source(state: slot::Occupied<'_, Source<'d>>) -> Source<'d> {
        state.into_inner()
    }
    fn complete(body: crate::body::Body<'d, Self>)
        -> Result<Source<'d>, Rejected<crate::body::Body<'d, Self>, Infallible>>
    {
        Ok(body.source)
    }
    fn reject_buffered(error: &Infallible) -> Reject { match *error {} }
}

impl sealed::Codec for Contiguous {}

impl<'d> Codec<'d> for Contiguous {
    type Credit = credit::Amount;
    type Parts = segments::Count;
    type Buffer = Self;
    type Admitted<O: credit::Origin> = credit::Release<O>;
    type State<P: admit::Phase> = P::Contiguous<'d>;
    type Scan = ();
    type Context = ();
    type Part = resident::Shared<'d>;
    type Output = resident::Shared<'d>;
    type Error = storage::AllocError;
    type PushError = segments::assembly::Error;
    type JoinError = segments::Error;
    type InitError = Infallible;
    const INTAKE: Intake = Intake::Retain;

    fn source_parts(source: &Source<'d>) -> segments::Count { source.count() }
    fn parts(parts: &segments::Count) -> &segments::Count { parts }
    fn from_credit(amount: &credit::Amount) -> segments::Count { *credit::Balance::parts(amount) }
    fn add_parts(current: segments::Count, added: segments::Count)
        -> Result<segments::Count, segments::assembly::Error>
    {
        current.checked_add(added).ok_or(segments::assembly::Error::Total(
            segments::assembly::total::Error::Count(segments::assembly::Overflow { current, added }),
        ))
    }
    fn measure(source: &Source<'d>, parts: &segments::Count) -> credit::Amount {
        credit::Amount::new(source.len(), *parts)
    }

    fn admitted<O: credit::Origin>(amount: credit::Amount, origin: O) -> credit::Release<O> {
        credit::Release::new(amount, origin)
    }
    fn context(_: Id<'d>) {}
    fn start<'a>(output: slot::Vacant<'a, Source<'d>>, _: ())
        -> Result<slot::Occupied<'a, Source<'d>>, Infallible>
    {
        Ok(output.insert(Source::EMPTY))
    }
    fn buffered<'a>(output: slot::Vacant<'a, segments::Normalize<'d>>, _: (), source: Source<'d>, _: &mut ())
        -> Result<slot::Occupied<'a, segments::Normalize<'d>>, Infallible>
    {
        Ok(output.insert(source.normalize()))
    }
    unsafe fn close_at<'a>(owner: slot::Occupied<'a, Source<'d>>, output: *mut MaybeUninit<segments::Normalize<'d>>)
        -> slot::Occupied<'a, segments::Normalize<'d>>
    {
        let source = owner.into_inner();
        // SAFETY: consuming the old source ended its loan; the root owns the complete destination.
        unsafe { slot::Vacant::new(&mut *output) }.insert(source.normalize())
    }
    fn push(state: &mut Source<'d>, _: &mut (), source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, segments::assembly::Error>>
    {
        state.try_append(source)
    }
    fn join(state: &mut Source<'d>, _: &mut (), mut source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, segments::Error>>
    {
        state.try_join(&mut source).map_err(|error| Rejected::new(source, error))
    }
    fn poll<P: admit::Phase>(state: &mut P::Contiguous<'d>, budget: NonZero<usize>, parts: &segments::Count)
        -> Poll<Result<ControlFlow<(P::End, resident::Shared<'d>), P::Wait>, storage::AllocError>>
    {
        P::contiguous(state, budget, parts)
    }
    fn finish(owner: slot::Occupied<'_, segments::Normalize<'d>>, _: (), part: resident::Shared<'d>, _: usize)
        -> resident::Shared<'d>
    {
        drop(owner);
        part
    }
    fn reject(error: &storage::AllocError) -> Reject {
        match error {
            storage::AllocError::Capacity(_) => Reject::Internal,
            storage::AllocError::Exhausted(_) => Reject::Unavailable,
        }
    }
    fn reject_init(error: &Infallible) -> Reject { match *error {} }
    fn reject_push(error: &Self::PushError) -> Reject { reject_assembly(error) }
    fn reject_join(error: &segments::Error) -> Reject { reject_segments(error) }

}

impl<'d> Buffered<'d> for Contiguous {
    type PageParts = u16;
    fn retained<P: admit::Phase>(_: &P::Contiguous<'d>, len: usize, parts: &segments::Count) -> credit::Amount {
        credit::Amount::new(len, *parts)
    }
    fn into_source(state: slot::Occupied<'_, Source<'d>>) -> Source<'d> {
        state.into_inner()
    }
    fn complete(body: crate::body::Body<'d, Self>)
        -> Result<resident::Shared<'d>, Rejected<crate::body::Body<'d, Self>, storage::AllocError>>
    {
        let crate::body::Body { source, len, scan, parts } = body;
        let mut normalize = source.normalize();
        loop {
            match normalize.try_step::<false>(NonZero::<usize>::MAX, &parts) {
                Ok(ControlFlow::Continue(())) => {}
                Ok(ControlFlow::Break(value)) => return Ok(value),
                Err(error) => return Err(Rejected::new(crate::body::Body {
                    source: normalize.into_source(), len, scan, parts,
                }, error)),
            }
        }
    }
    fn reject_buffered(_: &storage::AllocError) -> Reject { Reject::Unavailable }
    fn range_count(parts: &u16, _: &crate::body::ingress::Ranges) -> usize { usize::from(*parts) }
    fn clear_ranges(parts: &mut u16, _: &mut crate::body::ingress::Ranges) { *parts = 0; }
    fn push_range(parts: &mut u16, _: &mut crate::body::ingress::Ranges, start: u16, end: u16)
        -> Result<(), crate::body::ingress::Error>
    {
        if start != end { *parts += 1; }
        Ok(())
    }
    fn page_parts(parts: &u16, _: &crate::body::ingress::Ranges) -> segments::Count {
        segments::Count::new(u32::from(*parts).max(1))
    }
    fn flush_page(parts: &mut u16, _: &mut crate::body::ingress::Ranges, page: storage::Shared)
        -> Result<Source<'d>, crate::body::ingress::Error>
    {
        *parts = 0;
        Ok(Source::from(resident::Shared::from(page)))
    }
}

impl<'d, T: json::segment::Decode<Id<'d>>> sealed::Codec for json::segment::Decoder<'d, T, Id<'d>> {}

impl<'d, T: json::segment::Decode<Id<'d>>> Codec<'d> for json::segment::Decoder<'d, T, Id<'d>> {
    type Credit = credit::Amount;
    type Parts = ();
    type Buffer = Segmented;
    type Admitted<O: credit::Origin> = credit::Release<O>;
    type State<P: admit::Phase> = json::segment::Decoder<'d, T, Id<'d>, P::End, P::Wait>;
    type Scan = ();
    type Context = Id<'d>;
    type Part = T;
    type Output = T;
    type Error = json::parsing::Error<'d>;
    type PushError = json::segment::PushError;
    type JoinError = json::segment::PushError;
    type InitError = json::segment::Create;
    const INTAKE: Intake = Intake::Retain;

    fn admitted<O: credit::Origin>(amount: credit::Amount, origin: O) -> credit::Release<O> {
        credit::Release::new(amount, origin)
    }
    fn context(id: Id<'d>) -> Id<'d> { id }
    fn start<'a>(output: slot::Vacant<'a, Self::State<admit::Open>>, context: Id<'d>)
        -> Result<slot::Occupied<'a, Self::State<admit::Open>>, Self::InitError>
    {
        Self::try_feed(context, output)
    }
    fn buffered<'a>(output: slot::Vacant<'a, Self>, context: Id<'d>, source: Source<'d>, _: &mut ())
        -> Result<slot::Occupied<'a, Self>, Self::InitError>
    {
        Self::try_scoped(source, context, output)
    }
    unsafe fn close_at<'a>(owner: slot::Occupied<'a, Self::State<admit::Open>>, output: *mut MaybeUninit<Self>)
        -> slot::Occupied<'a, Self>
    {
        // SAFETY: Decoder::close preserves the exact codec address and initialized prefix.
        unsafe { same(Self::close(owner), output) }
    }
    fn push(state: &mut Self::State<admit::Open>, _: &mut (), source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, Self::PushError>>
    {
        state.try_push(source)
    }
    fn join(state: &mut Self::State<admit::Open>, _: &mut (), source: Source<'d>)
        -> Result<(), Rejected<Source<'d>, Self::JoinError>>
    {
        state.try_push(source)
    }
    fn poll<P: admit::Phase>(state: &mut Self::State<P>, budget: NonZero<usize>, _: &segments::Count)
        -> Poll<Result<ControlFlow<(P::End, T), P::Wait>, Self::Error>>
    {
        state.poll(budget, P::BOUNDARY)
    }
    fn take_released<P: admit::Phase>(state: &mut Self::State<P>) -> (usize, segments::Count) {
        (state.take_bytes(), state.take_chunks())
    }
    fn finish(owner: slot::Occupied<'_, Self>, _: (), part: T, _: usize) -> T { drop(owner); part }
    fn reject(error: &Self::Error) -> Reject {
        match error {
            json::parsing::Error::Missing(_) => Reject::BadRequest,
            json::parsing::Error::Parse(json::Error::Invalid | json::Error::Depth | json::Error::Token(_)) => Reject::BadRequest,
            json::parsing::Error::Parse(
                json::Error::Storage(json::Storage::Exhausted(_))
                | json::Error::Allocation(alloc::Error::Exhausted)
                | json::Error::Exhausted(_) | json::Error::Retain(_),
            ) => Reject::Unavailable,
            json::parsing::Error::Parse(
                json::Error::Storage(json::Storage::Capacity(_))
                | json::Error::Allocation(alloc::Error::Overflow)
                | json::Error::InputLength { .. } | json::Error::InputSegments { .. }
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
    fn reject_join(error: &Self::JoinError) -> Reject { Self::reject_push(error) }

}

pub(super) fn start<'a, 'd, C: Codec<'d>, A, B: admit::Extent>(
    mut output: slot::Vacant<'a, Receiving<'d, C, admit::Open, A, B>>,
    context: C::Context,
    scan: C::Scan,
    track: admit::Track<admit::Open, B>,
    credit: A,
) -> Result<slot::Occupied<'a, Receiving<'d, C, admit::Open, A, B>>, C::InitError> {
    let pointer = output.get_mut().as_mut_ptr();
    // SAFETY: this vacancy owns the whole uninitialized receiver; codec is one disjoint field.
    let codec = unsafe {
        slot::Vacant::new(&mut *ptr::addr_of_mut!((*pointer).codec).cast::<MaybeUninit<C::State<admit::Open>>>())
    };
    let codec = C::start(codec, context)?;
    // SAFETY: codec initialized its supplied field; the remaining prefix is disjoint and vacant.
    unsafe {
        ptr::addr_of_mut!((*pointer).track).write(track);
        ptr::addr_of_mut!((*pointer).credit).write(credit);
        ptr::addr_of_mut!((*pointer).scan).write(scan);
    }
    drop(codec.into_uninit());
    // SAFETY: every field of this exact receiver is now initialized once.
    Ok(unsafe { output.assume_init() })
}

pub(super) fn buffered<'a, 'd, C: Codec<'d>, A>(
    mut output: slot::Vacant<'a, Receiving<'d, C, admit::Finished, A>>,
    context: C::Context,
    source: Source<'d>,
    track: usize,
    mut scan: C::Scan,
    credit: A,
) -> Result<slot::Occupied<'a, Receiving<'d, C, admit::Finished, A>>, C::InitError> {
    let pointer = output.get_mut().as_mut_ptr();
    // SAFETY: the selected root retains the full final receiver vacancy.
    let codec = unsafe {
        slot::Vacant::new(&mut *ptr::addr_of_mut!((*pointer).codec).cast::<MaybeUninit<C::State<admit::Finished>>>())
    };
    let codec = C::buffered(codec, context, source, &mut scan)?;
    // SAFETY: initialized codec and these vacant fields are disjoint.
    unsafe {
        ptr::addr_of_mut!((*pointer).track).write(track);
        ptr::addr_of_mut!((*pointer).credit).write(credit);
        ptr::addr_of_mut!((*pointer).scan).write(scan);
    }
    drop(codec.into_uninit());
    // SAFETY: all fields are initialized in this original final destination.
    Ok(unsafe { output.assume_init() })
}

impl<'d, C: Buffered<'d>, B: admit::Extent> Receiving<'d, C, admit::Open, C::Credit, B> {
    /// # Safety
    /// The issuing root retires the old tag and owns both complete layouts at the destination.
    pub unsafe fn into_body_at<'a, O: credit::Origin>(
        loan: credit::Loan<slot::Occupied<'a, Self>, O>,
        output: *mut MaybeUninit<crate::body::Body<'d, C, C::Credit>>,
    ) -> Result<
        credit::Loan<slot::Occupied<'a, crate::body::Body<'d, C, C::Credit>>, O>,
        Rejected<credit::Loan<slot::Occupied<'a, Self>, O>, crate::body::Error>,
    > {
        if let Err(error) = loan.value.track.try_check() {
            return Err(Rejected::new(loan, error));
        }
        let credit::Loan { value, origin } = loan;
        let len = value.len();
        let mut vacant = value.into_uninit();
        let pointer = vacant.get_mut().as_mut_ptr();
        // SAFETY: this consumed receiver is the unique owner of the selected fields.
        let (parts, scan, codec) = unsafe {
            (ptr::read(ptr::addr_of!((*pointer).credit)),
             ptr::read(ptr::addr_of!((*pointer).scan)), ptr::addr_of_mut!((*pointer).codec))
        };
        drop(vacant);
        // SAFETY: the open codec is initialized and is the remaining owned field.
        let codec = unsafe {
            slot::Vacant::new(&mut *codec.cast::<MaybeUninit<C::State<admit::Open>>>()).assume_init()
        };
        let source = C::into_source(codec);
        // SAFETY: all old fields were consumed before the same root opens its destination.
        let value = unsafe { slot::Vacant::new(&mut *output) }
            .insert(crate::body::Body { source, len, scan, parts });
        Ok(credit::Loan { value, origin })
    }
}

impl<'d, C: Codec<'d>, B: admit::Extent>
    Receiving<'d, C, admit::Open, C::Credit, B>
{
    /// # Safety
    /// The issuing root retires the old tag and owns both complete receiver layouts,
    /// including the target codec's open and finished layouts at this destination.
    pub unsafe fn seed_at<'a, O: credit::Origin>(
        loan: credit::Loan<
            slot::Occupied<'a, Receiving<'d, C::Buffer, admit::Open, C::Credit, B>>, O,
        >,
        output: *mut MaybeUninit<Self>,
        context: C::Context,
    ) -> Result<
        credit::Loan<slot::Occupied<'a, Self>, O>,
        (credit::Release<O>, BranchError<C::InitError, C::JoinError>),
    > {
        let credit::Loan { value, origin } = loan;
        let mut vacant = value.into_uninit();
        let previous = vacant.get_mut().as_mut_ptr();
        // SAFETY: the consumed root owns each initialized field exactly once.
        let (credit, scan, track, codec) = unsafe {
            (
                ptr::read(ptr::addr_of!((*previous).credit)),
                ptr::read(ptr::addr_of!((*previous).scan)),
                ptr::read(ptr::addr_of!((*previous).track)),
                ptr::addr_of_mut!((*previous).codec),
            )
        };
        drop(vacant);
        // SAFETY: the parent no longer has a destructor; this is its remaining codec.
        let codec = unsafe {
            slot::Vacant::new(&mut *codec.cast::<MaybeUninit<<C::Buffer as Codec<'d>>::State<admit::Open>>>())
                .assume_init()
        };
        let source = C::Buffer::into_source(codec);
        // SAFETY: the source receiver is consumed and the issuing root owns this target.
        unsafe { seed(output, source, scan, credit, track, origin, context) }
    }
}

impl<'d, C: Codec<'d>> Receiving<'d, C, admit::Finished, C::Credit> {
    /// # Safety
    /// The issuing root retires the old tag and owns the body and both codec phase layouts.
    pub unsafe fn seed_at<'a, O: credit::Origin>(
        loan: credit::Loan<
            slot::Occupied<'a, crate::body::Body<'d, C::Buffer, C::Credit>>, O,
        >,
        output: *mut MaybeUninit<Self>,
        context: C::Context,
    ) -> Result<
        credit::Loan<slot::Occupied<'a, Self>, O>,
        (credit::Release<O>, BranchError<C::InitError, C::JoinError>),
    > {
        let credit::Loan { value, origin } = loan;
        let mut vacant = value.into_uninit();
        let pointer = vacant.get_mut().as_mut_ptr();
        // SAFETY: the consumed complete input owns these exact initialized fields.
        let (source, scan, credit, len) = unsafe {
            (ptr::read(ptr::addr_of!((*pointer).source)),
             ptr::read(ptr::addr_of!((*pointer).scan)),
             ptr::read(ptr::addr_of!((*pointer).parts)),
             ptr::read(ptr::addr_of!((*pointer).len)))
        };
        drop(vacant);
        // SAFETY: the original body is consumed before the full root target is opened.
        unsafe { seed(output, source, scan, credit, len, origin, context) }
    }
}

unsafe fn seed<'a, 'd, C: Codec<'d>, P: admit::Phase, B: admit::Extent, O: credit::Origin>(
    output: *mut MaybeUninit<Receiving<'d, C, P, C::Credit, B>>,
    source: Source<'d>, mut scan: C::Scan, credit: C::Credit,
    track: P::Track<B>, origin: O, context: C::Context,
) -> Result<
    credit::Loan<slot::Occupied<'a, Receiving<'d, C, P, C::Credit, B>>, O>,
    (credit::Release<O>, BranchError<C::InitError, C::JoinError>),
> {
    let target = output.cast::<Receiving<'d, C, P, C::Credit, B>>();
    // SAFETY: the issuing root consumed the previous owner and owns this full destination.
    let destination = unsafe { ptr::addr_of_mut!((*target).codec) };
    let vacant = unsafe {
        slot::Vacant::new(&mut *destination.cast::<MaybeUninit<C::State<admit::Open>>>())
    };
    let mut codec = match C::start(vacant, context) {
        Ok(codec) => codec,
        Err(error) => {
            drop(source);
            return Err((
                credit::Release::new(credit::Balance::amount(credit), origin),
                BranchError::First(error),
            ));
        }
    };
    if let Err(failed) = C::join(codec.get_mut(), &mut scan, source) {
        let (source, error) = failed.into_parts();
        drop(source);
        drop(codec);
        return Err((
            credit::Release::new(credit::Balance::amount(credit), origin),
            BranchError::Second(error),
        ));
    }
    // SAFETY: the root supplies both phase layouts at the same codec destination.
    let codec = unsafe { P::seeded_at::<C>(codec, destination.cast()) };
    drop(codec.into_uninit());
    // SAFETY: initialized codec is disjoint from these transferred fields.
    unsafe {
        ptr::addr_of_mut!((*target).credit).write(credit);
        ptr::addr_of_mut!((*target).scan).write(scan);
        ptr::addr_of_mut!((*target).track).write(track);
    }
    // SAFETY: all fields are initialized in the original root under the same origin.
    Ok(credit::Loan {
        value: unsafe { slot::Vacant::new(&mut *output).assume_init() }, origin,
    })
}

unsafe fn close<'a, 'd, C: Codec<'d>, A, B: admit::Extent>(
    mut owner: slot::Occupied<'a, Receiving<'d, C, admit::Open, A, B>>,
    output: *mut MaybeUninit<Receiving<'d, C, admit::Finished, A>>,
    exact: Option<usize>,
) -> Result<
    slot::Occupied<'a, Receiving<'d, C, admit::Finished, A>>,
    Rejected<slot::Occupied<'a, Receiving<'d, C, admit::Open, A, B>>, crate::body::Error>,
> {
    const {
        assert!(mem::offset_of!(Receiving<'d, C, admit::Open, A, B>, codec)
            == mem::offset_of!(Receiving<'d, C, admit::Finished, A>, codec));
    }
    if let Some(len) = exact
        && let Err(error) = owner.get_mut().track.try_exact(len)
    {
        return Err(Rejected::new(owner, error));
    }
    if let Err(error) = owner.track.try_check() {
        return Err(Rejected::new(owner, error));
    }
    let len = owner.track.len();
    let mut vacant = owner.into_uninit();
    let pointer = vacant.get_mut().as_mut_ptr();
    let codec = unsafe { ptr::addr_of_mut!((*pointer).codec) };
    drop(vacant);
    // SAFETY: the old parent destructor was consumed and this is its sole initialized codec.
    let codec = unsafe {
        slot::Vacant::new(&mut *codec.cast::<MaybeUninit<C::State<admit::Open>>>()).assume_init()
    };
    let destination = output.cast::<Receiving<'d, C, admit::Finished, A>>();
    // SAFETY: the root owns both full layouts. The old track has no destructor;
    // its length is retained locally before expansion can overwrite that tail.
    let codec = unsafe {
        C::close_at(codec, ptr::addr_of_mut!((*destination).codec).cast())
    };
    drop(codec.into_uninit());
    // SAFETY: the codec occupies only its field; the finished length tail is vacant.
    unsafe { ptr::addr_of_mut!((*destination).track).write(len) };
    // SAFETY: the unchanged credit/scan, closed codec and length form the finished receiver.
    Ok(unsafe { slot::Vacant::new(&mut *output).assume_init() })
}

impl<'d, C: Codec<'d>, A: credit::Balance, B: admit::Extent> Receiving<'d, C, admit::Open, A, B> {
    /// # Safety
    /// The issuing root owns both receiver layouts at the same base and retires its old tag.
    pub unsafe fn close_at<'a, O: credit::Origin>(
        loan: credit::Loan<slot::Occupied<'a, Self>, O>,
        output: *mut MaybeUninit<Receiving<'d, C, admit::Finished, A>>,
    ) -> Result<
        credit::Loan<slot::Occupied<'a, Receiving<'d, C, admit::Finished, A>>, O>,
        Rejected<credit::Loan<slot::Occupied<'a, Self>, O>, crate::body::Error>,
    > {
        unsafe { close_loan(loan, output, None) }
    }

    /// # Safety
    /// The issuing root owns both receiver layouts at the same base and retires its old tag.
    pub unsafe fn close_exact_at<'a, O: credit::Origin>(
        loan: credit::Loan<slot::Occupied<'a, Self>, O>,
        output: *mut MaybeUninit<Receiving<'d, C, admit::Finished, A>>,
        len: usize,
    ) -> Result<
        credit::Loan<slot::Occupied<'a, Receiving<'d, C, admit::Finished, A>>, O>,
        Rejected<credit::Loan<slot::Occupied<'a, Self>, O>, crate::body::Error>,
    > {
        unsafe { close_loan(loan, output, Some(len)) }
    }
}

unsafe fn close_loan<'a, 'd, C: Codec<'d>, A: credit::Balance, O: credit::Origin, B: admit::Extent>(
    loan: credit::Loan<slot::Occupied<'a, Receiving<'d, C, admit::Open, A, B>>, O>,
    output: *mut MaybeUninit<Receiving<'d, C, admit::Finished, A>>,
    exact: Option<usize>,
) -> Result<
    credit::Loan<slot::Occupied<'a, Receiving<'d, C, admit::Finished, A>>, O>,
    Rejected<credit::Loan<slot::Occupied<'a, Receiving<'d, C, admit::Open, A, B>>, O>, crate::body::Error>,
> {
    let credit::Loan { value, origin } = loan;
    match unsafe { close(value, output, exact) } {
        Ok(value) => Ok(credit::Loan { value, origin }),
        Err(failed) => {
            let (value, error) = failed.into_parts();
            Err(Rejected::new(credit::Loan { value, origin }, error))
        }
    }
}

impl<'d, C: Codec<'d>, B: admit::Extent> Receiving<'d, C, admit::Open, C::Parts, B> {
    /// # Safety
    /// The issuing root owns both receiver layouts at the same base and retires its old tag.
    pub unsafe fn close_buffered_at<'a>(
        owner: slot::Occupied<'a, Self>,
        output: *mut MaybeUninit<Receiving<'d, C, admit::Finished, C::Parts>>,
    ) -> Result<
        slot::Occupied<'a, Receiving<'d, C, admit::Finished, C::Parts>>,
        Rejected<slot::Occupied<'a, Self>, crate::body::Error>,
    > {
        unsafe { close(owner, output, None) }
    }

    /// # Safety
    /// The issuing root owns both receiver layouts at the same base and retires its old tag.
    pub unsafe fn close_buffered_exact_at<'a>(
        owner: slot::Occupied<'a, Self>,
        output: *mut MaybeUninit<Receiving<'d, C, admit::Finished, C::Parts>>,
        len: usize,
    ) -> Result<
        slot::Occupied<'a, Receiving<'d, C, admit::Finished, C::Parts>>,
        Rejected<slot::Occupied<'a, Self>, crate::body::Error>,
    > {
        unsafe { close(owner, output, Some(len)) }
    }
}

use crate::body::admit::{Extent, Finished, Open, Phase, Track};

impl Phase for Open {
    type End = core::convert::Infallible;
    type Wait = ();
    type Contiguous<'d> = o3::buffer::segments::Source<'d>;
    type Track<B: Extent> = Track<Open, B>;

    const BOUNDARY: core::ops::ControlFlow<Self::End, Self::Wait> =
        core::ops::ControlFlow::Continue(());

    fn len<B: Extent>(track: &Self::Track<B>) -> usize { track.len() }

    unsafe fn seeded_at<'a, 'd, C: Codec<'d>>(
        owner: slot::Occupied<'a, C::State<Open>>,
        _: *mut MaybeUninit<C::State<Open>>,
    ) -> slot::Occupied<'a, C::State<Open>> {
        owner
    }

    fn contiguous<'d>(
        _: &mut Self::Contiguous<'d>,
        _: core::num::NonZero<usize>,
        _: &segments::Count,
    ) -> core::task::Poll<Result<
        core::ops::ControlFlow<(Self::End, o3::buffer::resident::Shared<'d>), ()>,
        o3::buffer::storage::AllocError,
    >> {
        core::task::Poll::Ready(Ok(core::ops::ControlFlow::Continue(())))
    }
}

impl Phase for Finished {
    type End = ();
    type Wait = core::convert::Infallible;
    type Contiguous<'d> = o3::buffer::segments::Normalize<'d>;
    type Track<B: Extent> = usize;

    const BOUNDARY: core::ops::ControlFlow<Self::End, Self::Wait> =
        core::ops::ControlFlow::Break(());

    fn len<B: Extent>(track: &usize) -> usize { *track }

    unsafe fn seeded_at<'a, 'd, C: Codec<'d>>(
        owner: slot::Occupied<'a, C::State<Open>>,
        output: *mut MaybeUninit<C::State<Finished>>,
    ) -> slot::Occupied<'a, C::State<Finished>> {
        // SAFETY: the issuing root owns the exact open and finished codec field.
        unsafe { C::close_at(owner, output) }
    }

    fn contiguous<'d>(
        state: &mut Self::Contiguous<'d>,
        budget: core::num::NonZero<usize>,
        original_parts: &segments::Count,
    ) -> core::task::Poll<Result<
        core::ops::ControlFlow<((), o3::buffer::resident::Shared<'d>), Self::Wait>,
        o3::buffer::storage::AllocError,
    >> {
        match state.try_step::<false>(budget, original_parts) {
            Ok(core::ops::ControlFlow::Continue(())) => core::task::Poll::Pending,
            Ok(core::ops::ControlFlow::Break(value)) => {
                core::task::Poll::Ready(Ok(core::ops::ControlFlow::Break(((), value))))
            }
            Err(error) => core::task::Poll::Ready(Err(error)),
        }
    }
}
