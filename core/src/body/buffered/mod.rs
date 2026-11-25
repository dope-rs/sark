use core::{convert::Infallible, num::NonZero};
use o3::{
    buffer::{resident, segments::{self, Shape}, storage},
    mem::{self, slot},
};
use sark_http::request::Id;
use crate::{
    body::{self, admit, credit::{self, Loan}, flow, ingress, stream, Ready},
    body::stream::Drive,
    request, route,
};

mod loan;
mod receive;
mod rejected;
mod store;

pub use rejected::Rejected;
pub use store::{Store, try_retain};

/// Logical body state and its retained transport storage.
#[derive(Debug)]
pub struct State<S, O: credit::Origin = credit::raw::Stored> {
    pub(in crate::body) state: ingress::State<O>,
    pub(in crate::body) storage: Option<S>,
}

/// Exact failure of one buffered body-input transition.
#[derive(Debug)]
pub enum Error<E> {
    Body(body::Error),
    Retain(E),
}

/// Exact failure of buffered-to-stream ownership transfer.
#[derive(Debug)]
pub enum Transition<E> {
    Body(body::Error),
    Build(E),
}

/// Input ownership after one buffered body transition.
#[must_use = "accepted discarded input still belongs to the caller"]
pub enum Push<D, E> {
    Accepted,
    Discarded(D),
    Rejected { input: D, error: Error<E> },
}

impl<S> State<S> {
    pub fn new(open: admit::Track<admit::Open>) -> Self {
        Self {
            state: ingress::State::new(admit::Start::Open(open), credit::raw::Stored::new()),
            storage: None,
        }
    }

    pub fn finished(done: admit::Track<admit::Finished>) -> Self {
        Self {
            state: ingress::State::new(admit::Start::Finished(done), credit::raw::Stored::new()),
            storage: None,
        }
    }
}

impl<S, O: credit::Origin> State<S, O> {
    pub fn start(open: admit::Track<admit::Open>, ledger: &credit::raw::Ledger<'_, O>) -> Self {
        Self {
            state: ingress::State::new(admit::Start::Open(open), ledger.origin()),
            storage: None,
        }
    }

    pub fn ended(done: admit::Track<admit::Finished>, ledger: &credit::raw::Ledger<'_, O>) -> Self {
        Self {
            state: ingress::State::new(admit::Start::Finished(done), ledger.origin()),
            storage: None,
        }
    }

    pub const fn max_body(&self) -> usize {
        self.state.max_body()
    }

    pub const fn retention(&self) -> admit::Retention {
        self.state.retention()
    }

    pub const fn len(&self) -> usize {
        self.state.logical_len()
    }

    pub const fn is_empty(&self) -> bool {
        self.state.logical_len() == 0
    }

    pub fn try_push<'d, D: body::receive::Data<'d, Storage = S>, E: credit::Evidence>(
        &mut self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: E,
        input: D,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Push<D, D::Error> {
        let turn = ingress::Turn::new(&mut self.state, ledger, event);
        receive::try_push(turn, &mut self.storage, input, rmax, cmax)
    }

    pub fn try_discard(&mut self, bytes: usize) -> Result<(), body::Error> {
        self.state.track.try_discard(bytes)
    }

    pub fn try_exact(&mut self, len: usize) -> Result<(), body::Error> {
        self.state.try_exact(len)?;
        self.state.track.try_end::<false>()?;
        Ok(())
    }

    pub fn into_parts(self) -> (ingress::State<O>, Option<S>) {
        (self.state, self.storage)
    }

    pub fn try_finish<'d, E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) -> Result<body::Body<S::Output>, Rejected<S, S::Output, O>>
    where
        S: Store<'d>,
    {
        let Self { state, storage } = self;
        let (track, mut release) = match state.try_finish() {
            Ok(finished) => finished,
            Err(failure) => {
                let (state, error) = failure.into_parts();
                return Err(Rejected::Admission {
                    state: Self { state, storage },
                    error,
                });
            }
        };
        let source = S::finish(storage);
        let body = match body::Body::try_new(track, source) {
            Ok(body) => body,
            Err(failure) => {
                return Err(Rejected::Storage { failure, release });
            }
        };
        let freed = match ledger.amount().try_drain(&mut release.amount) {
            Ok(change) => change.commit(),
            Err(error) => {
                return Err(Rejected::Credit {
                    body,
                    release,
                    error: body::Error::Credit(error),
                });
            }
        };
        event.released(freed, credit::Disposition::Admitted);
        Ok(body)
    }

    pub fn discard<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
    ) -> credit::Discard<O> {
        self.into_release().try_discard(ledger, event)
    }

    pub fn abandon<E: credit::Evidence>(self, event: E) {
        self.into_release().discard(event);
    }

    pub fn into_release(self) -> credit::Release<O> {
        self.state.abandon()
    }
}

pub struct BufferedRequest<'d, R: route::Own> {
    pub(in crate::body) head: <R::Head as request::raw::Projection<R>>::Data<storage::Shared>,
    pub(in crate::body) id: Id<'d>,
    pub(in crate::body) body: State<Shape<resident::Shared<'d>>>,
}

impl<'d, R: route::Own> BufferedRequest<'d, R> {
    pub fn new(
        head: <R::Head as request::raw::Projection<R>>::Data<storage::Shared>,
        id: Id<'d>,
        open: admit::Track<admit::Open>,
    ) -> Self {
        Self { head, id, body: State::new(open) }
    }
}

impl<'d, R: route::Own> body::Build<'d> for BufferedRequest<'d, R> {
    type Output = R::Input<'d>;
    type StepError = Infallible;

    fn reject(error: Self::StepError) -> route::Reject {
        match error {}
    }

    fn max_body(&self) -> usize {
        self.body.state.max_body()
    }

    fn try_discard(&mut self, bytes: usize) -> Result<(), body::Error> {
        self.body.try_discard(bytes)
    }

    fn try_end(&mut self) -> Result<(), body::Error> {
        self.body.state.track.try_end::<false>()?;
        Ok(())
    }

    fn try_exact(&mut self, len: usize) -> Result<(), body::Error> {
        self.body.state.try_exact(len)?;
        self.body.state.track.try_end::<false>()?;
        Ok(())
    }

    fn try_step<'a, O: credit::Origin, E: credit::Evidence>(
        loan: Loan<&'a mut Self, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut E,
        _: NonZero<usize>,
    ) -> Drive<Loan<&'a mut Self, O>, Self::StepError> {
        let body = &loan.value.body;
        if !body.state.is_finished() {
            return Drive::NeedInput;
        }
        let seen = match &body.storage {
            Some(source) => source.len(),
            None => 0,
        };
        if let Err(error) = body.state.track.try_storage(seen) {
            return Drive::Rejected { loan, error };
        }
        Drive::Ready(Ready(loan))
    }

    fn try_admit<'a, O: credit::Origin, E: credit::Evidence>(
        ready: Ready<Loan<&'a mut Self, O>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut event: E,
    ) -> Result<Ready<&'a mut Self, true>, (Loan<&'a mut Self, O>, E, body::Error)> {
        let Ready(Loan { value, origin }) = ready;
        match ingress::Turn::from_account(
            &mut value.body.state, ledger.amount(), &mut event,
        ).try_drain(credit::Disposition::Admitted) {
            Ok(()) => Ok(Ready(value)),
            Err(error) => Err((Loan { value, origin }, event, error)),
        }
    }

    fn into_output(ready: Ready<slot::Occupied<'_, Self>, true>) -> Self::Output {
        flow::raw::buffered_output(ready)
    }

    fn drop_ready(ready: Ready<slot::Occupied<'_, Self>, true>) {
        drop(ready.0);
    }

    fn cancel<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<slot::Occupied<'_, Self>, O>,
        event: E,
    ) {
        let Loan { mut value, origin } = loan;
        let this = value.get_mut();
        drop(this.body.storage.take());
        credit::Release::new(this.body.state.credit, origin).discard(event);
        drop(value);
    }

    fn abandon<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: E,
    ) -> Result<(), credit::Error> {
        let Loan { mut value, origin } = loan;
        let this = value.get_mut();
        drop(this.body.storage.take());
        let release = credit::Release::new(this.body.state.credit, origin);
        let result = release.try_abandon(ledger, event);
        drop(value);
        result
    }
}

impl<'d, R: route::Own> body::Push<'d, Shape<resident::Shared<'d>>> for BufferedRequest<'d, R> {
    type Error = mem::Rejected<Shape<resident::Shared<'d>>, segments::assembly::Error>;

    fn reject_push(error: Self::Error) -> route::Reject {
        use o3::{alloc, buffer::segments::assembly::{Error, total}};
        match error.discard() {
            Error::Metadata(alloc::Error::Exhausted)
            | Error::Nodes { allocation: alloc::Error::Exhausted, .. }
            | Error::Descriptors { allocation: alloc::Error::Exhausted, .. }
            | Error::Total(total::Error::Resident(_)) => route::Reject::Unavailable,
            Error::Metadata(alloc::Error::Overflow)
            | Error::Nodes { allocation: alloc::Error::Overflow, .. }
            | Error::Descriptors { allocation: alloc::Error::Overflow, .. } => route::Reject::Internal,
            Error::Total(total::Error::Count(_) | total::Error::Logical(_)) => route::Reject::PayloadTooLarge,
        }
    }

    fn try_push<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        input: Shape<resident::Shared<'d>>,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> stream::Push<Shape<resident::Shared<'d>>, Self::Error> {
        let body = &mut loan.value.body;
        let turn = ingress::Turn::from_account(&mut body.state, ledger.amount(), event);
        match receive::try_retain(turn, &mut body.storage, input, rmax, cmax) {
            Ok(()) => stream::Push::Accepted,
            Err(rejected) => {
                let (input, error) = rejected.into_parts();
                match error {
                    Error::Body(error) => stream::Push::Refused { input, error },
                    Error::Retain(error) => {
                        stream::Push::Rejected(mem::Rejected::new(input, error))
                    }
                }
            }
        }
    }
}
