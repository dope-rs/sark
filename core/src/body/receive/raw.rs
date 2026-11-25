use crate::body::{
    self, admit, buffered, credit,
    receive::{Data, FinishError, Scalar},
};

pub trait Receive<'d, D: Data<'d>>: Sized {
    type Output;
    type Rejected<O: credit::Origin>;

    fn new(open: admit::Track<admit::Open>) -> Self;
    fn finished(done: admit::Track<admit::Finished>) -> Self;
    fn max_body(&self) -> usize;
    fn into_release(self) -> credit::Release<credit::raw::Stored>;

    /// # Safety
    /// This carrier owns the receiver and its exact issuing account.
    unsafe fn try_push<O: credit::Origin, E: credit::Evidence>(
        &mut self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        evidence: E,
        data: D,
        request: credit::Limits,
        connection: credit::Limits,
    ) -> buffered::Push<D, D::Error>;

    /// # Safety
    /// This carrier owns the receiver and its exact issuing account.
    unsafe fn try_finish<O: credit::Origin, E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        evidence: &mut E,
    ) -> Result<Self::Output, Self::Rejected<O>>;

    fn reject<O: credit::Origin, E: credit::Evidence>(
        rejected: Self::Rejected<O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        evidence: &mut E,
    ) -> FinishError;
}

impl<'d, D: Data<'d>> Receive<'d, D> for buffered::State<D::Storage> {
    type Output = body::Body<<D::Storage as buffered::Store<'d>>::Output>;
    type Rejected<O: credit::Origin> =
        buffered::Rejected<D::Storage, <D::Storage as buffered::Store<'d>>::Output, O>;

    fn new(open: admit::Track<admit::Open>) -> Self { Self::new(open) }
    fn finished(done: admit::Track<admit::Finished>) -> Self { Self::finished(done) }
    fn max_body(&self) -> usize { self.max_body() }
    fn into_release(self) -> credit::Release<credit::raw::Stored> { self.into_release() }

    unsafe fn try_push<O: credit::Origin, E: credit::Evidence>(
        &mut self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        evidence: E,
        data: D,
        request: credit::Limits,
        connection: credit::Limits,
    ) -> buffered::Push<D, D::Error> {
        // SAFETY: the carrier retains this receiver and its issuing account.
        let mut body = unsafe { ledger.bind_mut(self) };
        body.try_push(ledger, evidence, data, request, connection)
    }

    unsafe fn try_finish<O: credit::Origin, E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        evidence: &mut E,
    ) -> Result<Self::Output, Self::Rejected<O>> {
        // SAFETY: the carrier consumes this receiver under its issuing account.
        let body = unsafe { ledger.bind(self) };
        body.try_finish(ledger, evidence)
    }

    fn reject<O: credit::Origin, E: credit::Evidence>(
        rejected: Self::Rejected<O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        evidence: &mut E,
    ) -> FinishError {
        let body = *rejected.error();
        match rejected.try_release(ledger, evidence) {
            Ok(_) => FinishError::Body(body),
            Err(failure) => FinishError::Release { body, release: *failure.error() },
        }
    }
}

impl<'d, D: Data<'d>> Receive<'d, D> for Scalar {
    type Output = body::ascii_u64::Ready;
    type Rejected<O: credit::Origin> = body::Error;

    fn new(open: admit::Track<admit::Open>) -> Self {
        Self { track: open.into_flow(), value: body::AsciiU64::new() }
    }
    fn finished(done: admit::Track<admit::Finished>) -> Self {
        Self { track: done.into_flow(), value: body::AsciiU64::new() }
    }
    fn max_body(&self) -> usize { self.track.bound() }
    fn into_release(self) -> credit::Release<credit::raw::Stored> {
        credit::Release::new(credit::Amount::new(0, o3::buffer::segments::Count::EMPTY), credit::raw::Stored::new())
    }

    unsafe fn try_push<O: credit::Origin, E: credit::Evidence>(
        &mut self,
        _: &mut credit::raw::Ledger<'_, O>,
        _: E,
        data: D,
        _: credit::Limits,
        _: credit::Limits,
    ) -> buffered::Push<D, D::Error> {
        let next = match self.track.try_advance(data.len()) {
            Ok(next) => next,
            Err(error) => return buffered::Push::Rejected { input: data, error: buffered::Error::Body(error) },
        };
        for bytes in data.slices() { self.value.push(bytes); }
        next.commit();
        buffered::Push::Discarded(data)
    }

    unsafe fn try_finish<O: credit::Origin, E: credit::Evidence>(
        self,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
    ) -> Result<Self::Output, Self::Rejected<O>> {
        let track = self.track.try_complete().map_err(|failure| failure.discard())?;
        Ok(self.value.finish(track))
    }

    fn reject<O: credit::Origin, E: credit::Evidence>(
        rejected: Self::Rejected<O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
    ) -> FinishError {
        FinishError::Body(rejected)
    }
}

impl<'d, D: Data<'d>> Receive<'d, D> for admit::Track<crate::manifold::stream::Boundary> {
    type Output = body::Body<()>;
    type Rejected<O: credit::Origin> = body::Error;

    fn new(open: admit::Track<admit::Open>) -> Self {
        open.into_flow()
    }

    fn finished(done: admit::Track<admit::Finished>) -> Self {
        done.into_flow()
    }

    fn max_body(&self) -> usize {
        self.bound()
    }

    fn into_release(self) -> credit::Release<credit::raw::Stored> {
        credit::Release::new(credit::Amount::default(), credit::raw::Stored::new())
    }

    unsafe fn try_push<O: credit::Origin, E: credit::Evidence>(
        &mut self,
        _: &mut credit::raw::Ledger<'_, O>,
        _: E,
        data: D,
        _: credit::Limits,
        _: credit::Limits,
    ) -> buffered::Push<D, D::Error> {
        let next = match self.try_advance(data.len()) {
            Ok(next) => next,
            Err(error) => return buffered::Push::Rejected {
                input: data,
                error: buffered::Error::Body(error),
            },
        };
        next.commit();
        buffered::Push::Discarded(data)
    }

    unsafe fn try_finish<O: credit::Origin, E: credit::Evidence>(
        self,
        _: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) -> Result<Self::Output, Self::Rejected<O>> {
        let done = self.try_complete().map_err(|failure| failure.discard())?;
        let body = body::Body::try_new(done, ()).map_err(|failure| failure.discard())?;
        event.released(credit::Amount::default(), credit::Disposition::Admitted);
        Ok(body)
    }

    fn reject<O: credit::Origin, E: credit::Evidence>(
        error: Self::Rejected<O>,
        _: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) -> FinishError {
        event.released(credit::Amount::default(), credit::Disposition::Discarded);
        FinishError::Body(error)
    }
}
