use core::{num::NonZero, ops::ControlFlow, task::Poll};

use o3::{buffer::segments::Source, mem::{Rejected, slot}};

use crate::body::{self, Buffered, Codec, admit, credit, credit::{Balance, Loan}};

mod raw;

#[repr(C)]
pub struct Receiving<'d, C: Codec<'d>, P: admit::Phase = admit::Open, A = <C as Codec<'d>>::Credit, B: admit::Extent = usize> {
    credit: A,
    scan: C::Scan,
    codec: C::State<P>,
    track: P::Track<B>,
}

impl<'d, C: Codec<'d>, P: admit::Phase, A, B: admit::Extent> Receiving<'d, C, P, A, B> {
    pub fn len(&self) -> usize { P::len::<B>(&self.track) }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
    pub fn scan(&mut self) -> &mut C::Scan { &mut self.scan }
}

impl<'d, C: Codec<'d>, A, B: admit::Extent> Receiving<'d, C, admit::Open, A, B> {
    pub fn max_body(&self) -> usize { self.track.bound() }

    pub fn discard(&mut self, len: usize) -> Result<(), body::Error> {
        self.track.try_advance(len)?.commit();
        Ok(())
    }

    pub fn push_borrowed(&mut self, input: sark_http::request::body::Ref<'_, 'd>)
        -> Result<(), body::Error>
    {
        let next = self.track.try_advance(input.len())?;
        for bytes in input.segments() { C::scan(&mut self.scan, bytes); }
        next.commit();
        Ok(())
    }
}

impl<'d, C: Codec<'d>, A> Receiving<'d, C, admit::Open, A, NonZero<usize>> {
    pub const fn declared(&self) -> NonZero<usize> { self.track.declared() }
}

impl<'d, C: Codec<'d>, A: Default, B: admit::Extent> Receiving<'d, C, admit::Open, A, B> {
    pub fn start<'a>(
        output: slot::Vacant<'a, Self>, context: C::Context,
        scan: C::Scan, track: admit::Track<admit::Open, B>,
    ) -> Result<slot::Occupied<'a, Self>, C::InitError> {
        raw::start(output, context, scan, track, A::default())
    }
}

impl<'d, C: Codec<'d, Credit = A>, A: Balance, B: admit::Extent> Receiving<'d, C, admit::Open, A, B> {
    pub fn push<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>, ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E, source: Source<'d>, rmax: credit::Limits, cmax: credit::Limits,
    ) -> Result<(), PushError<Source<'d>, C::PushError>> {
        let parts = C::source_parts(&source);
        Self::push_parts(loan, ledger, event, source, parts, rmax, cmax)
    }

    pub(super) fn push_parts<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>, ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E, source: Source<'d>, parts: C::Parts,
        rmax: credit::Limits, cmax: credit::Limits,
    ) -> Result<(), PushError<Source<'d>, C::PushError>> {
        let Self { track, credit, scan, codec } = loan.value;
        let next = track.try_advance(source.len()).map_err(PushError::Body)?;
        let change = credit.reserve(ledger.amount(), C::measure(&source, &parts), rmax, cmax)
            .map_err(body::Error::Credit).map_err(PushError::Body)?;
        A::commit(change, event);
        C::push(codec, scan, source).map_err(PushError::Codec)?;
        next.commit();
        Ok(())
    }

    pub fn push_fixed<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>, ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E, source: Source<'d>, rmax: credit::Limits, cmax: credit::Limits,
    ) -> Result<(), PushError<Source<'d>, C::JoinError>> {
        let Self { track, credit, scan, codec } = loan.value;
        let next = track.try_advance(source.len()).map_err(PushError::Body)?;
        let change = credit.reserve(ledger.amount(), C::measure(&source, &C::source_parts(&source)), rmax, cmax)
            .map_err(body::Error::Credit).map_err(PushError::Body)?;
        A::commit(change, event);
        C::join(codec, scan, source).map_err(PushError::Codec)?;
        next.commit();
        Ok(())
    }

    pub fn append<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>, ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E, source: Source<'d>, rmax: credit::Limits, cmax: credit::Limits,
    ) -> Result<(), PushError<Source<'d>, C::PushError>> {
        let Self { track, credit, scan, codec } = loan.value;
        let next = track.try_advance(source.len()).map_err(PushError::Body)?;
        let change = credit.reserve(ledger.amount(), C::measure(&source, &C::source_parts(&source)), rmax, cmax)
            .map_err(body::Error::Credit).map_err(PushError::Body)?;
        C::push(codec, scan, source).map_err(PushError::Codec)?;
        A::commit(change, event);
        next.commit();
        Ok(())
    }

    pub fn join<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>, ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E, source: Source<'d>, rmax: credit::Limits, cmax: credit::Limits,
    ) -> Result<(), PushError<Source<'d>, C::JoinError>> {
        let Self { track, credit, scan, codec } = loan.value;
        let next = track.try_advance(source.len()).map_err(PushError::Body)?;
        let change = credit.reserve(ledger.amount(), C::measure(&source, &C::source_parts(&source)), rmax, cmax)
            .map_err(body::Error::Credit).map_err(PushError::Body)?;
        C::join(codec, scan, source).map_err(PushError::Codec)?;
        A::commit(change, event);
        next.commit();
        Ok(())
    }

    pub fn step_open<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<&mut Self, O>, ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E, budget: NonZero<usize>,
    ) -> Poll<Result<(), C::Error>> {
        match Self::step(loan, ledger, event, budget) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(ControlFlow::Continue(()))) => Poll::Ready(Ok(())),
            Poll::Ready(Ok(ControlFlow::Break((never, _)))) => match never {},
        }
    }
}

impl<'d, C: Codec<'d, Credit = A>, P: admit::Phase, A: Balance, B: admit::Extent> Receiving<'d, C, P, A, B> {
    pub fn release<O: credit::Origin>(loan: Loan<slot::Occupied<'_, Self>, O>) -> credit::Release<O> {
        let Loan { value, origin } = loan;
        let amount = value.credit.amount();
        drop(value);
        credit::Release::new(amount, origin)
    }

    fn step<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<&mut Self, O>, ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E, budget: NonZero<usize>,
    ) -> Poll<Result<ControlFlow<(P::End, C::Part), P::Wait>, C::Error>> {
        let Self { codec, credit, .. } = loan.value;
        let progress = C::poll::<P>(codec, budget, credit.parts());
        let (bytes, chunks) = C::take_released::<P>(codec);
        credit.retire(ledger.amount(), credit::Amount::new(bytes, chunks), event);
        progress
    }
}

impl<'d, C: Codec<'d>, A: Default> Receiving<'d, C, admit::Finished, A> {
    pub fn empty<'a>(
        output: slot::Vacant<'a, Self>, context: C::Context, _: admit::Empty,
    ) -> Result<slot::Occupied<'a, Self>, C::InitError> {
        raw::buffered(output, context, Source::EMPTY, 0, C::Scan::default(), A::default())
    }
}

impl<'d, C: Codec<'d, Credit = A>, A: Balance> Receiving<'d, C, admit::Finished, A> {
    pub fn step_finished<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<&mut Self, O>, ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E, budget: NonZero<usize>,
    ) -> Poll<Result<C::Part, C::Error>> {
        match Self::step(loan, ledger, event, budget) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(ControlFlow::Break(((), part)))) => Poll::Ready(Ok(part)),
            Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
        }
    }
}

impl<'d, C: Codec<'d, Credit = A>, A: Balance> Receiving<'d, C, admit::Finished, A> {
    pub fn finish<O: credit::Origin>(
        loan: Loan<slot::Occupied<'_, Self>, O>, part: C::Part,
    ) -> (C::Output, C::Admitted<O>) {
        raw::finish(loan, part)
    }
}

impl<'d, C: Codec<'d>, B: admit::Extent> Receiving<'d, C, admit::Open, C::Parts, B> {
    pub fn poll_open(&mut self, budget: NonZero<usize>) -> Poll<Result<(), C::Error>> {
        match C::poll::<admit::Open>(&mut self.codec, budget, C::parts(&self.credit)) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(ControlFlow::Continue(()))) => Poll::Ready(Ok(())),
            Poll::Ready(Ok(ControlFlow::Break((never, _)))) => match never {},
        }
    }
}

impl<'d, C: Buffered<'d>, B: admit::Extent> Receiving<'d, C, admit::Open, C::Parts, B> {
    pub fn append_buffered<E: credit::Evidence>(
        &mut self, source: Source<'d>, event: &mut E,
    ) -> Result<(), PushError<Source<'d>, o3::buffer::segments::assembly::Error>> {
        let parts = C::source_parts(&source);
        self.append_parts(source, parts, event)
    }

    pub(super) fn append_parts<E: credit::Evidence>(
        &mut self, source: Source<'d>, parts: C::Parts, event: &mut E,
    ) -> Result<(), PushError<Source<'d>, o3::buffer::segments::assembly::Error>> {
        let next = self.track.try_advance(source.len()).map_err(PushError::Body)?;
        let total = match C::add_parts(self.credit, parts) {
            Ok(total) => total,
            Err(error) => return Err(PushError::Codec(Rejected::new(source, error))),
        };
        let amount = C::measure(&source, &parts);
        let amount = E::credit(amount.bytes(), amount.chunks());
        C::push(&mut self.codec, &mut self.scan, source).map_err(PushError::Codec)?;
        self.credit = total;
        event.reserved(amount);
        next.commit();
        Ok(())
    }

    pub fn into_buffered(
        owner: slot::Occupied<'_, Self>, exact: usize,
    ) -> Result<body::Body<'d, C>, Rejected<slot::Occupied<'_, Self>, body::Error>> {
        raw::into_buffered(owner, exact)
    }
}

impl<'d, C: Buffered<'d>, P: admit::Phase, B: admit::Extent> Receiving<'d, C, P, C::Parts, B> {
    pub fn retained(&self) -> credit::Amount { C::retained::<P>(&self.codec, self.len(), &self.credit) }

    pub fn release_buffered(owner: slot::Occupied<'_, Self>) -> credit::Amount {
        let amount = owner.retained();
        drop(owner);
        amount
    }
}

impl<'d, C: Codec<'d>> Receiving<'d, C, admit::Finished, C::Parts> {
    pub fn buffered<'a>(
        output: slot::Vacant<'a, Self>, context: C::Context, body: body::Body<'d, C>,
    ) -> Result<slot::Occupied<'a, Self>, C::InitError> {
        let body::Body { source, len, scan, parts } = body;
        raw::buffered(output, context, source, len, scan, parts)
    }

    pub fn poll_finished(&mut self, budget: NonZero<usize>) -> Poll<Result<C::Part, C::Error>> {
        match C::poll::<admit::Finished>(&mut self.codec, budget, C::parts(&self.credit)) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(ControlFlow::Break(((), part)))) => Poll::Ready(Ok(part)),
            Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
        }
    }

    pub fn finish_buffered(owner: slot::Occupied<'_, Self>, part: C::Part) -> C::Output {
        raw::finish_buffered(owner, part)
    }
}

impl<'d, C: Codec<'d>> dope_fiber::abi::Fiber<'d> for &mut Receiving<'d, C, admit::Finished, C::Parts> {
    type Output = Result<C::Part, C::Error>;

    fn poll(call: dope_fiber::context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (current, context) = call.into_parts();
        let this = &mut **current.get_mut();
        match this.poll_finished(body::DEFAULT_BUILD_STEP_BUDGET) {
            Poll::Pending => { context.wake(); Poll::Pending }
            Poll::Ready(value) => Poll::Ready(value),
        }
    }
}

#[derive(Debug)]
pub enum PushError<O, E> {
    Body(body::Error),
    Codec(Rejected<O, E>),
}
