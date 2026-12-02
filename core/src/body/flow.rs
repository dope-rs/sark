use crate::body::{
    self, Body, Buffer, Codec, admit, credit,
    credit::{Balance, raw::Loan},
};
use core::{num::NonZero, task::Poll};
use o3::{
    buffer::segments,
    mem::{Rejected, slot},
};
pub mod raw;
impl<'d, I: Copy, R: Copy, C: Codec<'d>, A: Default, B: admit::Extent>
    Body<'d, C, I, R, admit::Open, A, B>
{
    pub fn start<'a>(
        output: slot::raw::Vacant<'a, Self>,
        context: C::Context,
        scan: <C::Buffer as Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, B>,
    ) -> Result<slot::Occupied<'a, Self>, C::InitError> {
        raw::start(output, context, scan, track, A::default())
    }
}

impl<
    'd,
    I: Copy,
    R: Copy,
    C: Codec<'d, Buffer: Buffer<'d, Credit = A>>,
    A: Balance,
    B: admit::Extent,
> Body<'d, C, I, R, admit::Open, A, B>
{
    pub fn step_open<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<(), C::Error>> {
        let Self {
            source, account, ..
        } = loan.value;
        let progress = C::poll_open::<I, R>(source, budget, account.parts());
        let (bytes, chunks) = C::take_open::<I, R>(source);
        account.retire(ledger.amount(), credit::Amount::new(bytes, chunks), event);
        progress
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>, A: Default> Body<'d, C, I, R, admit::Finished, A> {
    pub fn empty<'a>(
        output: slot::raw::Vacant<'a, Self>,
        context: C::Context,
        _: admit::Empty,
    ) -> Result<slot::Occupied<'a, Self>, C::InitError> {
        raw::buffered(
            output,
            context,
            <C::Buffer as Buffer<'d>>::empty::<I, R>(),
            0,
            <C::Buffer as Buffer<'d>>::Scan::default(),
            A::default(),
        )
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d, Buffer: Buffer<'d, Credit = A>>, A: Balance>
    Body<'d, C, I, R, admit::Finished, A>
{
    pub fn step_finished<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Poll<Result<C::Part, C::Error>> {
        let Self {
            source, account, ..
        } = loan.value;
        let progress = C::poll_finished::<I, R>(source, budget, account.parts());
        let (bytes, chunks) = C::take_finished::<I, R>(source);
        account.retire(ledger.amount(), credit::Amount::new(bytes, chunks), event);
        progress
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d, Buffer: Buffer<'d, Credit = A>>, A: Balance>
    Body<'d, C, I, R, admit::Finished, A>
{
    pub fn request<Q, O: credit::Origin, E: credit::Evidence>(
        loan: Loan<slot::Occupied<'_, Self>, O>,
        part: C::Part,
        fields: Q::Fields,
        id: sark_http::request::Id<'d>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) -> Q::Ready
    where
        Q: crate::route::Own<'d, I, R, Codec = C>,
    {
        let Loan { value, origin } = loan;
        let amount = value.account;
        let len = value.len();
        let body = raw::finish(value, part);
        let input = Q::finish(fields, body, len, id);
        event.build_ready();
        <C::Buffer as Buffer<'d>>::admit(amount, origin, ledger, event);
        input
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>, B: admit::Extent>
    Body<'d, C, I, R, admit::Open, <C::Buffer as Buffer<'d>>::Parts, B>
{
    pub fn poll_open(&mut self, budget: NonZero<usize>) -> Poll<Result<(), C::Error>> {
        C::poll_open::<I, R>(
            &mut self.source,
            budget,
            <C::Buffer as Buffer<'d>>::parts(&self.account),
        )
    }
}

impl<'d, C: Buffer<'d>, B: admit::Extent> Body<'d, C, (), (), admit::Open, C::Parts, B> {
    pub fn append_buffered<E: credit::Evidence>(
        &mut self,
        source: Option<segments::raw::Data<'d>>,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, o3::buffer::segments::assembly::Error>>
    {
        let parts = source
            .as_ref()
            .map_or_else(C::Parts::default, C::source_parts);
        self.append_parts(source, parts, event)
    }

    pub(super) fn append_parts<E: credit::Evidence>(
        &mut self,
        source: Option<segments::raw::Data<'d>>,
        parts: C::Parts,
        event: &mut E,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, o3::buffer::segments::assembly::Error>>
    {
        let next = self
            .length
            .try_advance(source.as_ref().map_or(0, |source| source.len().get()))
            .map_err(PushError::Body)?;
        let total = match C::add_parts(self.account, parts) {
            Ok(total) => total,
            Err(error) => return Err(PushError::Codec(Rejected::new(source, error))),
        };
        let amount = source
            .as_ref()
            .map_or_else(credit::Amount::default, |source| C::measure(source, &parts));
        let amount = E::credit(amount.bytes(), amount.chunks());
        <C as Buffer<'d>>::push(&mut self.source, &mut self.scan, source)
            .map_err(PushError::Codec)?;
        self.account = total;
        event.reserved(amount);
        next.commit();
        Ok(())
    }

    pub fn into_buffered<'a>(
        owner: slot::Occupied<'a, Self>,
        exact: usize,
    ) -> Result<
        slot::Occupied<'a, body::Body<'d, C, (), (), admit::Buffered, C::Parts>>,
        Rejected<slot::Occupied<'a, Self>, body::Error>,
    > {
        raw::into_buffered(owner, exact)
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>>
    Body<'d, C, I, R, admit::Finished, <C::Buffer as Buffer<'d>>::Parts>
{
    pub fn buffered<'a>(
        output: slot::raw::Vacant<'a, Self>,
        context: C::Context,
        body: body::Body<
            'd,
            <C as Codec<'d>>::Buffer,
            I,
            R,
            admit::Buffered,
            <C::Buffer as Buffer<'d>>::Parts,
        >,
    ) -> Result<slot::Occupied<'a, Self>, C::InitError> {
        let body::Body {
            source,
            length: len,
            scan,
            account: parts,
            ..
        } = body;
        raw::buffered(output, context, source, len, scan, parts)
    }

    pub fn poll_finished(&mut self, budget: NonZero<usize>) -> Poll<Result<C::Part, C::Error>> {
        C::poll_finished::<I, R>(
            &mut self.source,
            budget,
            <C::Buffer as Buffer<'d>>::parts(&self.account),
        )
    }

    pub fn finish_buffered(owner: slot::Occupied<'_, Self>, part: C::Part) -> C::Output<I, R> {
        raw::finish(owner, part)
    }
}

impl<'d, I: Copy, R: Copy, C: Codec<'d>> dope_core::executor::task::Fiber<'d>
    for &mut Body<'d, C, I, R, admit::Finished, <C::Buffer as Buffer<'d>>::Parts>
{
    type Output = Result<C::Part, C::Error>;

    fn poll(call: dope_core::executor::task::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (current, context) = call.into_parts();
        let this = &mut **current.get_mut();
        match this.poll_finished(body::DEFAULT_BUILD_STEP_BUDGET) {
            Poll::Pending => {
                context.wake();
                Poll::Pending
            }
            Poll::Ready(value) => Poll::Ready(value),
        }
    }
}

impl<'d, C: Codec<'d, Buffer: Buffer<'d, Credit = A>>, A: Balance, B: admit::Extent>
    Body<'d, C, (), (), admit::Open, A, B>
{
    pub fn push<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        source: Option<segments::raw::Data<'d>>,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, C::PushError>> {
        let parts = source.as_ref().map_or_else(
            <C::Buffer as Buffer<'d>>::Parts::default,
            <C::Buffer as Buffer<'d>>::source_parts,
        );
        Self::push_parts(loan, ledger, event, source, parts, rmax, cmax)
    }

    pub(super) fn push_parts<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        source: Option<segments::raw::Data<'d>>,
        parts: <C::Buffer as Buffer<'d>>::Parts,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, C::PushError>> {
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
                source
                    .as_ref()
                    .map_or_else(credit::Amount::default, |source| {
                        <C::Buffer as Buffer<'d>>::measure(source, &parts)
                    }),
                rmax,
                cmax,
            )
            .map_err(body::Error::Credit)
            .map_err(PushError::Body)?;
        A::commit(change, event);
        C::push(codec, scan, source).map_err(PushError::Codec)?;
        next.commit();
        Ok(())
    }

    pub fn append<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        source: Option<segments::raw::Data<'d>>,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<(), PushError<Option<segments::raw::Data<'d>>, C::PushError>> {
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
                source
                    .as_ref()
                    .map_or_else(credit::Amount::default, |source| {
                        <C::Buffer as Buffer<'d>>::measure(
                            source,
                            &<C::Buffer as Buffer<'d>>::source_parts(source),
                        )
                    }),
                rmax,
                cmax,
            )
            .map_err(body::Error::Credit)
            .map_err(PushError::Body)?;
        C::push(codec, scan, source).map_err(PushError::Codec)?;
        A::commit(change, event);
        next.commit();
        Ok(())
    }
}

impl<'d, I: Copy + o3::mem::raw::Convert<()>, C, A: Balance, B: admit::Extent>
    Body<'d, C, I, core::convert::Infallible, admit::Open, A, B>
where
    C: Codec<'d, Buffer: Buffer<'d, Credit = A>>,
{
    /// # Safety
    /// This receiver and source belong to the supplied original native root.
    pub unsafe fn push_fixed<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        source: Option<segments::raw::Data<'d, I, core::convert::Infallible>>,
        root: &o3::buffer::segments::raw::Header<
            o3::buffer::storage::NonEmpty<
                o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            >,
        >,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<
        (),
        PushError<Option<segments::raw::Data<'d, I, core::convert::Infallible>>, C::JoinError>,
    > {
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
                source
                    .as_ref()
                    .map_or_else(credit::Amount::default, |source| {
                        <C::Buffer as Buffer<'d>>::measure(
                            source,
                            &<C::Buffer as Buffer<'d>>::source_parts(source),
                        )
                    }),
                rmax,
                cmax,
            )
            .map_err(body::Error::Credit)
            .map_err(PushError::Body)?;
        A::commit(change, event);
        unsafe { C::join(codec, scan, source, root) }.map_err(PushError::Codec)?;
        next.commit();
        Ok(())
    }

    /// # Safety
    /// This receiver and source belong to the supplied original native root.
    pub unsafe fn join<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        source: Option<segments::raw::Data<'d, I, core::convert::Infallible>>,
        root: &o3::buffer::segments::raw::Header<
            o3::buffer::storage::NonEmpty<
                o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            >,
        >,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Result<
        (),
        PushError<Option<segments::raw::Data<'d, I, core::convert::Infallible>>, C::JoinError>,
    > {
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
                source
                    .as_ref()
                    .map_or_else(credit::Amount::default, |source| {
                        <C::Buffer as Buffer<'d>>::measure(
                            source,
                            &<C::Buffer as Buffer<'d>>::source_parts(source),
                        )
                    }),
                rmax,
                cmax,
            )
            .map_err(body::Error::Credit)
            .map_err(PushError::Body)?;
        unsafe { C::join(codec, scan, source, root) }.map_err(PushError::Codec)?;
        A::commit(change, event);
        next.commit();
        Ok(())
    }
}

#[derive(Debug)]
pub enum PushError<O, E> {
    Body(body::Error),
    Codec(Rejected<O, E>),
}

impl<O, E> PushError<O, E> {
    pub fn discard(self) -> PushError<(), E> {
        match self {
            Self::Body(error) => PushError::Body(error),
            Self::Codec(rejected) => {
                let (source, error) = rejected.into_parts();
                drop(source);
                PushError::Codec(Rejected::new((), error))
            }
        }
    }
}
