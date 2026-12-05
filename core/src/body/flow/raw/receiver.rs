use crate::body::{
    self, Intake, admit,
    credit::{self, Balance},
    flow::{self, PushError},
};
use core::{
    convert::Infallible,
    marker::PhantomData,
    mem::{MaybeUninit, align_of, offset_of, size_of},
    num::NonZero,
    ops::Deref,
    ptr,
    task::Poll,
};
use o3::{
    buffer::{resident, segments, storage},
    mem::{self, Rejected, slot},
};
use sark_http::request::Id;
use sark_json::segment;

#[repr(C)]
pub struct Receiver<
    'd,
    C: flow::raw::Codec<'d>,
    I: Copy = (),
    R: Copy = (),
    P: admit::Phase = admit::Open,
    A = <<C as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Credit,
    B: admit::Extent = usize,
> {
    pub(in crate::body) source: P::Storage<'d, C, I, R>,
    pub scan: <C::Buffer as flow::raw::Buffer<'d>>::Scan,
    pub(in crate::body) length: P::Track<B>,
    pub(in crate::body) account: A,
    pub(in crate::body) marker: PhantomData<
        fn(C, segments::raw::Data<'d, I, R>, P, B) -> (C, segments::raw::Data<'d, I, R>, P, B),
    >,
}

impl<'d, C: flow::raw::Codec<'d>, I: Copy, R: Copy, P: admit::Phase, A, B: admit::Extent> Deref
    for Receiver<'d, C, I, R, P, A, B>
{
    type Target = P::Track<B>;

    fn deref(&self) -> &Self::Target {
        &self.length
    }
}

impl<
    'd,
    C: flow::raw::Codec<'d>,
    I: Copy,
    R: Copy,
    P: admit::Phase,
    A: credit::Balance,
    B: admit::Extent,
> body::Release for Receiver<'d, C, I, R, P, A, B>
{
    fn amount(&self) -> credit::Amount {
        self.account.into()
    }
}

impl<'d, C: flow::raw::Buffer<'d>, I: Copy, R: Copy, A: Default> From<admit::Empty>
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

impl<'d, C: flow::raw::Buffer<'d>, I: Copy, R: Copy, P, B: admit::Extent>
    Receiver<'d, C, I, R, P, C::Parts, B>
where
    P: admit::Phase<Storage<'d, C, I, R> = C::Storage<I, R>>,
{
    pub fn retained(&self) -> credit::Amount {
        C::retained::<I, R>(&self.source, *self.length.as_ref(), &self.account)
    }
}

impl<'d, I: Copy, R: Copy, C: flow::raw::Buffer<'d>, A: Default, B: admit::Extent>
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
            Self::write_tail(pointer, track, scan, credit);
        }
        // SAFETY: all fields were initialized once in this original final destination.
        unsafe { output.assume_init() }
    }
}

impl<'d, C: flow::raw::Buffer<'d>, I: Copy, R: Copy>
    Receiver<'d, C, I, R, admit::Buffered, C::Parts>
{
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

impl<'d, C: flow::raw::Buffer<'d>, B: admit::Extent>
    Receiver<'d, C, (), (), admit::Open, C::Parts, B>
{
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

impl<'d, I: Copy, R: Copy, C: flow::raw::Codec<'d>>
    Receiver<'d, C, I, R, admit::Finished, <C::Buffer as flow::raw::Buffer<'d>>::Parts>
{
    pub fn poll(&mut self, budget: NonZero<usize>) -> Poll<Result<C::Part, C::Error>> {
        C::poll_closed::<I, R>(
            &mut self.source,
            budget,
            <C::Buffer as flow::raw::Buffer<'d>>::parts(&self.account),
        )
    }
}

impl<'d, I: Copy + mem::raw::Convert<()>, C, A: Balance, B: admit::Extent>
    Receiver<'d, C, I, Infallible, admit::Open, A, B>
where
    C: flow::raw::Codec<'d, Buffer: flow::raw::Buffer<'d, Credit = A>>,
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
                match (
                    <C::Buffer as flow::raw::Buffer<'d>>::INTAKE,
                    source.as_ref(),
                ) {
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

impl<'d, I: Copy, R: Copy, C: flow::raw::Codec<'d>, A> Receiver<'d, C, I, R, admit::Finished, A> {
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
            Self::write_tail(pointer, track, scan, credit);
        }
        drop(codec.into_uninit());
        // SAFETY: all fields are initialized in this original final destination.
        Ok(unsafe { output.assume_init() })
    }
}

impl<'d, I: Copy, R: Copy, C: flow::raw::Buffer<'d>, A: Copy, B: admit::Extent>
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

impl<'d, C: flow::raw::Codec<'d>, I: Copy, R: Copy, P: admit::Phase, A, B: admit::Extent>
    Receiver<'d, C, I, R, P, A, B>
{
    // SAFETY: the target owns all four vacant fields disjoint from its source.
    pub(super) unsafe fn write_tail(
        target: *mut Self,
        length: P::Track<B>,
        scan: <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        account: A,
    ) {
        unsafe {
            ptr::addr_of_mut!((*target).length).write(length);
            ptr::addr_of_mut!((*target).account).write(account);
            ptr::addr_of_mut!((*target).scan).write(scan);
            ptr::addr_of_mut!((*target).marker).write(PhantomData);
        }
    }
}

impl<'d, C: flow::raw::Codec<'d>, I: Copy, R: Copy, P: admit::Phase, B: admit::Extent>
    Receiver<'d, C, I, R, P, <C::Buffer as flow::raw::Buffer<'d>>::Credit, B>
{
    // SAFETY: the two offsets designate these exact receiver layouts, with one live source and
    // no other loans. The target source field also has room for the codec's open state.
    unsafe fn seed_from<S, T, O: credit::Origin>(
        loan: &mut credit::raw::Loan<slot::raw::Vacant<'_, T>, O>,
        previous: usize,
        output: usize,
        context: Id<'d>,
    ) -> Result<*mut MaybeUninit<P::Storage<'d, C, I, R>>, (credit::Release<O>, C::SeedError)>
    where
        S: admit::Phase<
                Track<B> = P::Track<B>,
                Storage<'d, C::Buffer, I, R> = <C::Buffer as flow::raw::Buffer<'d>>::Storage<I, R>,
            >,
    {
        let base = loan.value.get_mut().as_mut_ptr().cast::<u8>();
        // SAFETY: both offsets were admitted for their respective full receiver.
        let previous = unsafe {
            base.add(previous).cast::<Receiver<
                'd,
                C::Buffer,
                I,
                R,
                S,
                <C::Buffer as flow::raw::Buffer<'d>>::Credit,
                B,
            >>()
        };
        let target = unsafe { base.add(output).cast::<Self>() };
        // SAFETY: the old receiver is retired. Read every live field before writing overlapping storage.
        let (source, mut scan, credit, length) = unsafe {
            (
                ptr::read(ptr::addr_of!((*previous).source)),
                ptr::read(ptr::addr_of!((*previous).scan)),
                ptr::read(ptr::addr_of!((*previous).account)),
                ptr::read(ptr::addr_of!((*previous).length)),
            )
        };
        let field = unsafe { ptr::addr_of_mut!((*target).source) };
        // SAFETY: the target field is exclusively owned and admits the open codec.
        let vacant =
            unsafe { slot::raw::Vacant::new(&mut *field.cast::<MaybeUninit<C::Open<I, R>>>()) };
        match C::seed::<I, R>(vacant, context, source, &mut scan) {
            Ok(codec) => drop(codec.into_uninit()),
            Err(error) => return Err((credit::Release::new(credit.into(), loan.origin), error)),
        }
        // SAFETY: both phases put the saved fields outside the whole destination codec.
        unsafe { Self::write_tail(target, length, scan, credit) };
        Ok(field.cast())
    }
}

impl<'d, I: Copy, R: Copy, C: flow::raw::Codec<'d>, B: admit::Extent>
    Receiver<'d, C, I, R, admit::Open, <C::Buffer as flow::raw::Buffer<'d>>::Credit, B>
{
    /// # Safety
    /// Both offsets select admitted layouts in this backing. The previous open buffer is its
    /// sole initialized source and all other live fields are disjoint from the destination.
    pub unsafe fn seed_at<T, O: credit::Origin>(
        loan: &mut credit::raw::Loan<slot::raw::Vacant<'_, T>, O>,
        previous: usize,
        output: usize,
        context: Id<'d>,
    ) -> Result<(), (credit::Release<O>, C::SeedError)> {
        unsafe { Self::seed_from::<admit::Open, _, _>(loan, previous, output, context) }?;
        Ok(())
    }
}

impl<'d, I: Copy, R: Copy, C: flow::raw::Codec<'d>> Receiver<'d, C, I, R, admit::Finished> {
    /// # Safety
    /// Both offsets select admitted layouts in this backing. The previous buffered body is its
    /// sole initialized source, and the destination admits both phases of the codec.
    pub unsafe fn seed_at<T, O: credit::Origin>(
        loan: &mut credit::raw::Loan<slot::raw::Vacant<'_, T>, O>,
        previous: usize,
        output: usize,
        context: Id<'d>,
    ) -> Result<(), (credit::Release<O>, C::SeedError)> {
        let field =
            unsafe { Self::seed_from::<admit::Buffered, _, _>(loan, previous, output, context) }?;
        // SAFETY: seed_from left the sole open codec in the finished field, disjoint from its initialized tail.
        let codec = unsafe { C::close_at::<I, R>(slot::raw::Vacant::new(&mut *field)) };
        drop(codec.into_uninit());
        Ok(())
    }
}

impl<'d, I: Copy, R: Copy, C: flow::raw::Codec<'d>, A: Copy, B: admit::Extent>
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
            Receiver::<'d, C, I, R, admit::Finished, A>::write_tail(
                target,
                body::Len(len),
                scan,
                account,
            );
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

impl<'d, T: segment::Decode<Id<'d>>, I: Copy, R: Copy, P: admit::Phase, B: admit::Extent>
    Receiver<'d, segment::Decoder<'d, T, Id<'d>>, I, R, P, credit::Amount, B>
{
    pub(super) fn release<F: Copy, W: Copy, O: credit::Origin, E: credit::Evidence>(
        &mut self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) where
        P: admit::Phase<
                Storage<'d, segment::Decoder<'d, T, Id<'d>>, I, R> = segment::Decoder<
                    'd,
                    T,
                    Id<'d>,
                    F,
                    W,
                >,
            >,
    {
        let amount = credit::Amount::new(self.source.take_bytes(), self.source.take_chunks());
        Balance::retire(&mut self.account, ledger.amount(), amount)
            .released(event, credit::Disposition::Discarded);
    }
}
