use std::{convert::Infallible, mem::replace};

use dope::core::{Errno, driver::schedule::app};
use dope::manifold::{
    app::creation,
    client::{close, conn::Transmit},
    network::wire::{self, failure, terminal},
};
use dope_fiber::reply::{self, store, usage::Footprint};
use o3::{
    base::cell::region,
    depot::{
        arena::pool::{self, recycle, shared},
        capacity::Count,
    },
};

use crate::{
    config,
    conn::{self, Cause, Error},
    exchange::capacity,
};

#[derive(Clone, Copy)]
pub struct Never;

pub enum Retain {}

#[doc(hidden)]
pub trait Class: config::Guard {
    fn capacity(live: usize, retained: usize) -> Result<Count, config::Error>;
}

impl Class for Never {
    fn capacity(_: usize, _: usize) -> Result<Count, config::Error> {
        Ok(Count::EMPTY)
    }
}

impl Class for Retain {
    fn capacity(live: usize, retained: usize) -> Result<Count, config::Error> {
        let total = live
            .checked_add(retained)
            .ok_or(config::Error::FailureReports { live, retained })?;
        Count::try_from(total).map_err(config::Error::FailureReportCapacity)
    }
}

#[doc(hidden)]
pub enum Arm<D> {
    Ready,
    Exhausted,
    Failed(Error<D>),
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[doc(hidden)]
pub enum Disarm {
    Vacant,
    Detailed,
}

#[doc(hidden)]
pub enum Failure<E> {
    Wire(E),
    Receive(Errno),
    Transmit(Transmit),
}

#[derive(Clone, Copy, Default)]
pub struct Native {
    receive: Option<Errno>,
    transmit: Option<Transmit>,
}

impl Native {
    fn error<D>(self) -> Option<Error<D>> {
        match self.transmit {
            Some(error) => Some(Error::Transmit {
                error,
                receive: self.receive,
                wire: None,
            }),
            None => self.receive.map(Error::receive),
        }
    }
}

#[doc(hidden)]
pub trait Policy<E>: config::Guard {
    type Stored: conn::Detail;
    type Detail<'a>: conn::Detail + 'a
    where
        E: 'a,
        Self: 'a;
    type Storage;
    type Pool;
    type State<'d>;

    fn try_pool(capacity: Count, storage: Self::Storage) -> Result<Self::Pool, creation::Error>;
    fn vacant<'d>(token: &region::Token<region::Identity<'d>>) -> Self::State<'d>;
    fn arm<'a, 'd>(
        pool: &'a Self::Pool,
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Arm<Self::Detail<'a>>
    where
        E: 'a,
        Self: 'a;
    fn disarm<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Disarm;
    fn failed<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        cause: Failure<E>,
    );
    fn retire<'d, D: Footprint, C, K, P>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        lane: store::Lane<'_, 'd, D, D::Amount, C, K, false, 1, P>,
        work: app::Work<'_, 'd>,
        reason: close::Reason,
    ) -> reply::Progress
    where
        C: for<'a> From<&'a Error<Self::Stored>> + for<'a> From<&'a capacity::Error>;
    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>);
    fn scoped<'a>(error: Error<Self::Stored>) -> Error<Self::Detail<'a>>
    where
        E: 'a,
        Self: 'a;
}

enum Record<'r, E> {
    Vacant,
    Armed(pool::raw::Unique<'r, shared::Resident<E>>, Native),
    Detailed(Error<Cause<'r, E>>),
}

#[doc(hidden)]
pub struct State<'d, 'r, E>(region::Value<region::Identity<'d>, Record<'r, E>>);

impl<'r, E: 'r> Policy<E> for &'r Retain {
    type Stored = Cause<'r, E>;
    type Detail<'a>
        = Cause<'a, E>
    where
        E: 'a,
        Self: 'a;
    type Storage = &'r mut Option<recycle::Store<shared::Resident<E>>>;
    type Pool = &'r recycle::Header<shared::Resident<E>>;
    type State<'d> = State<'d, 'r, E>;

    fn try_pool(capacity: Count, storage: Self::Storage) -> Result<Self::Pool, creation::Error> {
        let store = recycle::Store::try_new(capacity).map_err(creation::Error::Allocation)?;
        Ok(storage.insert(store).vacancies())
    }

    fn vacant<'d>(token: &region::Token<region::Identity<'d>>) -> Self::State<'d> {
        State(token.bind(Record::Vacant))
    }

    fn arm<'a, 'd>(
        pool: &'a Self::Pool,
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Arm<Self::Detail<'a>>
    where
        E: 'a,
        Self: 'a,
    {
        let report = token.borrow_mut(&state.0);
        match report {
            Record::Armed(..) => Arm::Ready,
            Record::Detailed(error) => Arm::Failed(match error.try_clone() {
                Ok(error) => <Self as Policy<E>>::scoped(error),
                Err(error) => Error::Retain(error),
            }),
            Record::Vacant => match (*pool).take() {
                Some(slot) => {
                    *report = Record::Armed(slot, Native::default());
                    Arm::Ready
                }
                None => Arm::Exhausted,
            },
        }
    }

    fn disarm<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Disarm {
        let report = token.borrow_mut(&state.0);
        match report {
            Record::Vacant => Disarm::Vacant,
            Record::Detailed(_) => Disarm::Detailed,
            Record::Armed(_, native) => match native.error() {
                Some(error) => {
                    *report = Record::Detailed(error);
                    Disarm::Detailed
                }
                None => {
                    *report = Record::Vacant;
                    Disarm::Vacant
                }
            },
        }
    }

    fn failed<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        cause: Failure<E>,
    ) {
        let report = token.borrow_mut(&state.0);
        match cause {
            Failure::Receive(errno) => match report {
                Record::Vacant => *report = Record::Detailed(Error::receive(errno)),
                Record::Armed(_, Native { receive, .. })
                | Record::Detailed(Error::Wire { receive, .. } | Error::Transmit { receive, .. }) =>
                {
                    receive.get_or_insert(errno);
                }
                Record::Detailed(_) => {}
            },
            Failure::Transmit(error) => match report {
                Record::Vacant => *report = Record::Detailed(Error::transmit(error)),
                Record::Armed(_, native) => {
                    native.transmit.get_or_insert(error);
                }
                Record::Detailed(cause) => {
                    *cause = match replace(cause, Error::transmit(error)) {
                        Error::Wire { detail, receive } => Error::Transmit {
                            error,
                            receive,
                            wire: Some(detail),
                        },
                        Error::Receive { errno } => Error::Transmit {
                            error,
                            receive: Some(errno),
                            wire: None,
                        },
                        prior => prior,
                    };
                }
            },
            Failure::Wire(cause) => {
                *report = match replace(report, Record::Vacant) {
                    Record::Armed(slot, Native { receive, transmit }) => {
                        let detail = Cause::new(slot.commit(cause));
                        Record::Detailed(match transmit {
                            Some(error) => Error::Transmit {
                                error,
                                receive,
                                wire: Some(detail),
                            },
                            None => Error::Wire { detail, receive },
                        })
                    }
                    prior => prior,
                };
            }
        }
    }

    fn retire<'d, D: Footprint, C, K, P>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        lane: store::Lane<'_, 'd, D, D::Amount, C, K, false, 1, P>,
        work: app::Work<'_, 'd>,
        reason: close::Reason,
    ) -> reply::Progress
    where
        C: for<'a> From<&'a Error<Self::Stored>> + for<'a> From<&'a capacity::Error>,
    {
        let record = replace(token.borrow_mut(&state.0), Record::Vacant);
        let native;
        let cause = match &record {
            Record::Detailed(error) => Some(error),
            Record::Armed(_, pending) => {
                native = pending.error();
                native.as_ref()
            }
            Record::Vacant => None,
        };
        let progress = Error::<Self::Stored>::retire(cause, lane, work, token, reason);
        if matches!(progress, reply::Progress::Pending(_)) {
            *token.borrow_mut(&state.0) = record;
        }
        progress
    }

    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>) {
        *token.borrow_mut(&state.0) = Record::Vacant;
    }

    fn scoped<'a>(error: Error<Self::Stored>) -> Error<Self::Detail<'a>>
    where
        E: 'a,
        Self: 'a,
    {
        match error {
            Error::Classified(kind) => Error::Classified(kind),
            Error::Park(error) => Error::Park(error),
            Error::Retain(error) => Error::Retain(error),
            Error::Ingress(error) => Error::Ingress(error),
            Error::Egress(error) => Error::Egress(error),
            Error::Receive { errno } => Error::Receive { errno },
            Error::Wire { detail, receive } => Error::Wire {
                detail: detail.shorten(),
                receive,
            },
            Error::Transmit {
                error,
                receive,
                wire,
            } => Error::Transmit {
                error,
                receive,
                wire: wire.map(Cause::shorten),
            },
        }
    }
}

trait Impossible {
    fn eliminate<T>(self) -> T;
}

impl Impossible for Infallible {
    fn eliminate<T>(self) -> T {
        match self {}
    }
}

impl<'d, W: wire::Spec<TerminalFailure = failure::Never> + 'd> Impossible
    for terminal::Error<'d, W>
{
    fn eliminate<T>(self) -> T {
        match *self.causes().0 {}
    }
}

impl<E: Impossible> Policy<E> for Never {
    type Stored = Infallible;
    type Detail<'a>
        = Infallible
    where
        E: 'a,
        Self: 'a;
    type Storage = ();
    type Pool = Self;
    type State<'d> = region::Value<region::Identity<'d>, Native>;

    fn try_pool(_: Count, (): ()) -> Result<Self::Pool, creation::Error> {
        Ok(Self)
    }

    fn vacant<'d>(token: &region::Token<region::Identity<'d>>) -> Self::State<'d> {
        token.bind(Native::default())
    }

    fn arm<'a, 'd>(
        _: &'a Self::Pool,
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Arm<Self::Detail<'a>>
    where
        E: 'a,
        Self: 'a,
    {
        match token.borrow(state).error() {
            None => Arm::Ready,
            Some(error) => Arm::Failed(error),
        }
    }

    fn disarm<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Disarm {
        match token.borrow(state) {
            Native {
                receive: None,
                transmit: None,
            } => Disarm::Vacant,
            _ => Disarm::Detailed,
        }
    }

    fn failed<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        cause: Failure<E>,
    ) {
        let native = token.borrow_mut(state);
        match cause {
            Failure::Wire(cause) => cause.eliminate(),
            Failure::Receive(errno) => {
                native.receive.get_or_insert(errno);
            }
            Failure::Transmit(failure) => {
                native.transmit.get_or_insert(failure);
            }
        }
    }

    fn retire<'d, D: Footprint, C, K, P>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        lane: store::Lane<'_, 'd, D, D::Amount, C, K, false, 1, P>,
        work: app::Work<'_, 'd>,
        reason: close::Reason,
    ) -> reply::Progress
    where
        C: for<'a> From<&'a Error<Self::Stored>> + for<'a> From<&'a capacity::Error>,
    {
        let cause = token.borrow(state).error();
        let progress = Error::<Self::Stored>::retire(cause.as_ref(), lane, work, token, reason);
        if matches!(progress, reply::Progress::Complete(_)) {
            *token.borrow_mut(state) = Native::default();
        }
        progress
    }

    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>) {
        *token.borrow_mut(state) = Native::default();
    }

    fn scoped<'a>(error: Error<Self::Stored>) -> Error<Self::Detail<'a>>
    where
        E: 'a,
        Self: 'a,
    {
        error
    }
}
