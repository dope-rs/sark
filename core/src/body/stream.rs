use core::num::NonZero;
use o3::{buffer::{resident, segments::Shape}, mem::slot};
use crate::{
    body::{
        self, admit, buffered, credit::{self, Loan}, flow,
        flow::{Construction, Progress}, ingress, Ready,
    },
    manifold::stream::Boundary,
    route,
};

pub enum Drive<L, E> {
    NeedInput,
    Pending,
    Ready(Ready<L>),
    Failed { loan: L, error: flow::Error<E> },
    Rejected { loan: L, error: body::Error },
}

pub struct Stream<C> {
    pub(in crate::body) state: ingress::State,
    pub(in crate::body) build: C,
}

impl<C> Stream<C> {
    pub fn new(open: admit::Track<admit::Open>, build: C) -> Self {
        Self {
            state: ingress::State::new(admit::Start::Open(open), credit::raw::Stored::new()),
            build,
        }
    }

    pub fn into_release<O: credit::Origin>(
        loan: Loan<slot::Occupied<'_, Self>, O>,
    ) -> credit::Release<O> {
        let Loan { value, origin } = loan;
        let amount = value.state.credit;
        drop(value);
        credit::Release::new(amount, origin)
    }
}

impl<'d, B: route::TaskBuild<'d>> body::Build<'d> for Stream<Construction<'d, B>> {
    type Output = B::Output;
    type StepError = B::StepError;

    fn reject(error: Self::StepError) -> route::Reject {
        B::reject(error)
    }

    fn max_body(&self) -> usize {
        self.state.max_body()
    }

    fn try_discard(&mut self, bytes: usize) -> Result<(), body::Error> {
        self.state.track.try_discard(bytes)
    }

    fn try_end(&mut self) -> Result<(), body::Error> {
        self.build.finish_input::<false>(&mut self.state.track)
    }

    fn try_exact(&mut self, len: usize) -> Result<(), body::Error> {
        self.state.try_exact(len)?;
        self.build.finish_input::<false>(&mut self.state.track)
    }

    fn try_step<'a, O: credit::Origin, E: credit::Evidence>(
        loan: Loan<&'a mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> Drive<Loan<&'a mut Self, O>, Self::StepError> {
        let Loan { value, origin } = loan;
        let Stream { state, build } = &mut *value;
        let ready = match build.step(budget, state.track.boundary()) {
            Progress::NeedInput { released } => {
                let result = ingress::Turn::from_account(
                    state, ledger.amount(), &mut *event,
                ).try_release(released, credit::Disposition::Discarded);
                return match result {
                    Ok(()) if state.is_finished() => Drive::Failed {
                        loan: Loan { value, origin },
                        error: flow::Error::LengthMismatch,
                    },
                    Ok(()) => Drive::NeedInput,
                    Err(error) => Drive::Failed {
                        loan: Loan { value, origin },
                        error: flow::Error::Credit(error),
                    },
                };
            }
            Progress::Pending { released } => {
                let result = ingress::Turn::from_account(
                    state, ledger.amount(), &mut *event,
                ).try_release(released, credit::Disposition::Discarded);
                return match result {
                    Ok(()) => Drive::Pending,
                    Err(error) => Drive::Failed {
                        loan: Loan { value, origin },
                        error: flow::Error::Credit(error),
                    },
                };
            }
            Progress::Failed { error, released } => {
                let result = ingress::Turn::from_account(
                    state, ledger.amount(), &mut *event,
                ).try_release(released, credit::Disposition::Discarded);
                return Drive::Failed {
                    loan: Loan { value, origin },
                    error: match result {
                        Ok(()) => flow::Error::Build(error),
                        Err(release) => flow::Error::Release { build: error, error: release },
                    },
                };
            }
            Progress::Built { ready, released } => {
                if let Err(error) = ingress::Turn::from_account(
                    state, ledger.amount(), &mut *event,
                ).try_release(released, credit::Disposition::Discarded) {
                    return Drive::Failed {
                        loan: Loan { value, origin },
                        error: flow::Error::Credit(error),
                    };
                }
                ready
            }
            Progress::Ready(ready) => ready,
        };
        let Ready(_) = ready;
        if !state.is_finished() {
            return Drive::Rejected {
                loan: Loan { value, origin },
                error: body::Error::InputIncomplete,
            };
        }
        event.build_ready();
        Drive::Ready(Ready(Loan { value, origin }))
    }

    fn try_admit<'a, O: credit::Origin, E: credit::Evidence>(
        ready: Ready<Loan<&'a mut Self, O>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut event: E,
    ) -> Result<Ready<&'a mut Self, true>, (Loan<&'a mut Self, O>, E, body::Error)> {
        let Ready(Loan { value, origin }) = ready;
        match ingress::Turn::from_account(
            &mut value.state, ledger.amount(), &mut event,
        ).try_drain(credit::Disposition::Admitted) {
            Ok(()) => Ok(Ready(value)),
            Err(error) => Err((Loan { value, origin }, event, error)),
        }
    }

    fn into_output(ready: Ready<slot::Occupied<'_, Self>, true>) -> Self::Output {
        flow::raw::output_slot(ready).into_inner()
    }

    fn drop_ready(ready: Ready<slot::Occupied<'_, Self>, true>) {
        drop(flow::raw::output_slot(ready));
    }

    fn cancel<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<slot::Occupied<'_, Self>, O>,
        event: E,
    ) {
        Self::into_release(loan).discard(event);
    }

    fn abandon<O: credit::Origin, E: credit::Evidence>(
        loan: Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: E,
    ) -> Result<(), credit::Error> {
        Self::into_release(loan).try_abandon(ledger, event)
    }
}

impl<'d, B: route::TaskBuild<'d>> Stream<Construction<'d, B>> {
    pub fn finished(done: admit::Track<admit::Finished>, mut build: B) -> Self {
        build.finish_input(done.len());
        Self {
            state: ingress::State::new(
                admit::Start::Finished(done), credit::raw::Stored::new(),
            ),
            build: Construction::new(build),
        }
    }

    pub fn from_parts(state: ingress::State, build: Construction<'d, B>) -> Self {
        Self { state, build }
    }

    pub fn finish_seed(&mut self, boundary: Boundary) -> Result<(), body::Error> {
        if matches!(boundary, Boundary::End) {
            self.build.finish_input::<true>(&mut self.state.track)?;
        }
        Ok(())
    }
}

impl<'d, B: route::Push<'d>> Stream<Construction<'d, B>> {
    pub fn try_seed<S: buffered::Store<'d, Output = Shape<resident::Shared<'d>>>>(
        &mut self,
        storage: Option<S>,
        boundary: Boundary,
    ) -> Result<(), buffered::Transition<B::Error>> {
        let flow::State::Building(build) = &mut self.build.state else {
            return Err(buffered::Transition::Body(body::Error::InputFinished));
        };
        match storage {
            Some(storage) => {
                let input = S::finish(Some(storage));
                if input.len() != self.state.logical_len() {
                    return Err(buffered::Transition::Body(body::Error::SegmentMismatch));
                }
                if !input.is_empty() {
                    build.push(input).map_err(buffered::Transition::Build)?;
                }
            }
            None if self.state.retention() == admit::Retention::Retained
                && self.state.logical_len() != 0 =>
            {
                return Err(buffered::Transition::Body(body::Error::SegmentMismatch));
            }
            None => {}
        }
        self.finish_seed(boundary).map_err(buffered::Transition::Body)
    }
}

pub enum Push<D, E, C = core::convert::Infallible> {
    Accepted,
    Discarded(C),
    Refused { input: D, error: body::Error },
    Failed(body::Error),
    Rejected(E),
}

impl<'d, B, D> body::Push<'d, D> for Stream<Construction<'d, B>>
where
    B: route::Push<'d>,
    D: body::receive::Data<'d, Storage: buffered::Store<'d, Output = Shape<resident::Shared<'d>>>>,
{
    type Error = B::Error;

    fn reject_push(error: Self::Error) -> route::Reject {
        B::reject_push(error)
    }

    fn try_push<O: credit::Origin, E: credit::Evidence>(
        loan: &mut Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        input: D,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> Push<D, Self::Error> {
        let input = input.into_output();
        let bytes = input.len();
        let chunks = input.count();
        let Stream { state, build } = &mut *loan.value;
        let flow::State::Building(build) = &mut build.state else {
            return Push::Failed(body::Error::InputFinished);
        };
        let mut turn = ingress::Turn::from_account(state, ledger.amount(), event);
        let next = match turn.try_advance(bytes) {
            Ok(next) => next,
            Err(error) => return Push::Failed(error),
        };
        let amount = credit::Amount::new(bytes, chunks);
        let next = match next.try_reserve(amount, rmax, cmax) {
            Ok(next) => next.commit(),
            Err(error) => return Push::Failed(body::Error::Credit(error)),
        };
        if !input.is_empty() && let Err(error) = build.push(input) {
            return Push::Rejected(error);
        }
        next.commit();
        Push::Accepted
    }
}
