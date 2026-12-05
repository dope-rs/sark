use std::{
    mem::{ManuallyDrop, replace},
    ptr::NonNull,
};

use dope::core::driver::schedule::app;
use dope::manifold::{app::creation, client::close};
use dope_fiber::reply::{self, usage::Footprint};
use o3::{
    base::cell::region,
    depot::{
        arena::pool::{self, recycle::Store, shared},
        capacity::Count,
    },
    mem::{self, rc},
};

use crate::{
    capacity,
    config::{
        self,
        report::{Arm, Disarm, Failure, Native, Retain},
    },
    conn::{self, Cause, Error},
};

#[doc(hidden)]
pub trait Policy<E>: config::Guard {
    type Stored: conn::Detail;
    type Detail<'a>: conn::Detail + 'a
    where
        E: 'a;
    type Pool;
    type State<'d>;

    fn try_pool(capacity: Count) -> Result<Self::Pool, creation::Error>;
    fn vacant<'d>(token: &region::Token<region::Identity<'d>>) -> Self::State<'d>;
    /// # Safety
    /// This pool owns the state and outlives it and all of its published edges.
    unsafe fn arm<'d>(
        pool: &Self::Pool,
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Arm<Self::Stored>;
    fn disarm<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Disarm;
    fn failed<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        cause: Failure<E>,
    );
    fn retire<'d, D: Footprint, C, K>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        lane: reply::raw::Lane<'_, 'd, D, D::Amount, C, K>,
        work: app::Work<'_, 'd>,
        reason: close::Reason,
    ) -> reply::Progress
    where
        C: for<'a> From<&'a Error<Self::Stored>> + for<'a> From<&'a capacity::Error>;
    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>);
    /// # Safety
    /// The original pool owns this edge and remains alive throughout 'a.
    unsafe fn scoped<'a>(error: Error<Self::Stored>) -> Error<Self::Detail<'a>>
    where
        E: 'a;
}

#[repr(transparent)]
pub struct Stored<E>(mem::raw::Owner<pool::raw::Counted<E>>);

impl<E> conn::Detail for Stored<E> {
    fn try_clone(&self) -> Result<Self, rc::Error> {
        self.0.try_clone().map(Self)
    }
}

#[repr(transparent)]
struct Reservation<E>(NonNull<pool::raw::Entry<shared::Resident<E>>>);

impl<E> Reservation<E> {
    fn commit(self, value: E) -> Stored<E> {
        let slot = ManuallyDrop::new(self).0;
        // SAFETY: this owns the sole reservation in the original live pool.
        let entry = unsafe { pool::raw::Unique::from_raw(slot) }
            .commit(value)
            .into_raw();
        // SAFETY: commit transferred exactly one counted edge.
        Stored(unsafe { mem::raw::Owner::from_raw(entry.cast()) })
    }
}

impl<E> Drop for Reservation<E> {
    fn drop(&mut self) {
        // SAFETY: this owns the sole reservation in the original live pool.
        drop(unsafe { pool::raw::Unique::from_raw(self.0) });
    }
}

enum Record<E> {
    Vacant,
    Armed(Reservation<E>, Native),
    Detailed(Error<Stored<E>>),
}

impl<E> Stored<E> {
    unsafe fn scope<'a>(self) -> Cause<'a, E> {
        // SAFETY: the original pool remains borrowed throughout the returned lifetime.
        Cause::new(unsafe { pool::raw::Shared::from_raw(self.0.into_raw().cast()) })
    }
}

#[doc(hidden)]
pub struct State<'d, E>(region::Value<region::Identity<'d>, Record<E>>);

impl<E> Policy<E> for Retain {
    type Stored = Stored<E>;
    type Detail<'a>
        = Cause<'a, E>
    where
        E: 'a;
    type Pool = Store<shared::Resident<E>>;
    type State<'d> = State<'d, E>;

    fn try_pool(capacity: Count) -> Result<Self::Pool, creation::Error> {
        Store::try_new(capacity).map_err(creation::Error::Allocation)
    }

    fn vacant<'d>(token: &region::Token<region::Identity<'d>>) -> Self::State<'d> {
        State(token.bind(Record::Vacant))
    }

    unsafe fn arm<'d>(
        pool: &Self::Pool,
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Arm<Self::Stored> {
        let report = token.borrow_mut(&state.0);
        match report {
            Record::Armed(..) => Arm::Ready,
            Record::Detailed(error) => Arm::Failed(match error.try_clone() {
                Ok(error) => error,
                Err(error) => Error::Retain(error),
            }),
            Record::Vacant => match pool.take() {
                Some(slot) => {
                    *report = Record::Armed(Reservation(slot.into_raw()), Native::default());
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
                        let detail = slot.commit(cause);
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

    fn retire<'d, D: Footprint, C, K>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        lane: reply::raw::Lane<'_, 'd, D, D::Amount, C, K>,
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
        let progress = Error::<Self::Stored>::retire::<D, C, K>(cause, lane, work, token, reason);
        if matches!(progress, reply::Progress::Pending(_)) {
            *token.borrow_mut(&state.0) = record;
        }
        progress
    }

    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>) {
        *token.borrow_mut(&state.0) = Record::Vacant;
    }

    unsafe fn scoped<'a>(error: Error<Self::Stored>) -> Error<Self::Detail<'a>>
    where
        E: 'a,
    {
        match error {
            Error::Classified(kind) => Error::Classified(kind),
            Error::Park(error) => Error::Park(error),
            Error::Ready(error) => Error::Ready(error),
            Error::Retain(error) => Error::Retain(error),
            Error::Ingress(error) => Error::Ingress(error),
            Error::Egress(error) => Error::Egress(error),
            Error::Receive { errno } => Error::Receive { errno },
            Error::Wire { detail, receive } => Error::Wire {
                detail: unsafe { detail.scope() },
                receive,
            },
            Error::Transmit {
                error,
                receive,
                wire,
            } => Error::Transmit {
                error,
                receive,
                wire: match wire {
                    Some(detail) => Some(unsafe { detail.scope() }),
                    None => None,
                },
            },
        }
    }
}
