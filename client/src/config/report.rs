use std::{convert::Infallible, mem, ptr::NonNull};

use crate::{
    capacity as client_capacity, conn,
    conn::{Cause, Error},
};
use dope::core::Errno;
use dope::core::driver::schedule::app;
use dope::manifold::client::close;
use dope::manifold::client::conn::Transmit;
use dope::manifold::network::wire;
use dope::manifold::network::wire::{failure, terminal};
use dope_fiber::reply::{self, usage::Footprint};
use o3::{
    alloc,
    base::cell::region,
    depot::{
        arena::pool::{self, shared},
        capacity,
    },
    mem::raw::Owner,
};

use crate::{config, exchange::net};

pub(crate) mod raw;

#[derive(Clone, Copy)]
pub struct Never;

pub enum Retain {}

#[doc(hidden)]
pub type Stored<E> = Owner<pool::raw::Counted<E>>;

#[doc(hidden)]
pub trait Class: config::Guard {
    fn capacity(live: usize, retained: usize) -> Result<capacity::Count, config::Error>;
}

impl Class for Never {
    fn capacity(_: usize, _: usize) -> Result<capacity::Count, config::Error> {
        Ok(capacity::Count::EMPTY)
    }
}

impl Class for Retain {
    fn capacity(live: usize, retained: usize) -> Result<capacity::Count, config::Error> {
        let total = live
            .checked_add(retained)
            .ok_or(config::Error::FailureReports { live, retained })?;
        capacity::Count::try_from(total).map_err(config::Error::FailureReportCapacity)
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

fn native<D>(receive: Option<Errno>, transmit: Option<Transmit>) -> Option<Error<D>> {
    match transmit {
        Some(error) => Some(Error::Transmit {
            error,
            receive,
            wire: None,
        }),
        None => receive.map(Error::receive),
    }
}

#[doc(hidden)]
pub trait Policy<E>: config::Guard {
    type Stored: conn::Detail;
    type Detail<'a>: conn::Detail + 'a
    where
        E: 'a;
    type Pool;
    type State<'d>;

    fn try_pool(capacity: capacity::Count) -> Result<Self::Pool, alloc::Error>;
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
        C: for<'a> From<&'a Error<Self::Stored>> + for<'a> From<&'a client_capacity::Error>;
    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>);
    /// # Safety
    /// The original pool owns this edge and remains alive throughout 'a.
    unsafe fn scoped<'a>(value: Self::Stored) -> Self::Detail<'a>
    where
        E: 'a;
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

fn retire<'d, D: Footprint, E: conn::Detail, C, K>(
    cause: Option<&Error<E>>,
    lane: reply::raw::Lane<'_, 'd, D, D::Amount, C, K>,
    work: app::Work<'_, 'd>,
    token: &mut region::Token<region::Identity<'d>>,
    reason: close::Reason,
) -> reply::Progress
where
    C: for<'a> From<&'a Error<E>> + for<'a> From<&'a client_capacity::Error>,
{
    match cause {
        Some(error) => lane.fail(work, token, error),
        None => match net::Close::<E>::from(reason) {
            net::Close::Capacity(cause) => lane.fail(work, token, &cause),
            net::Close::Transport(error) => lane.fail(work, token, &error),
        },
    }
}

impl<E: Impossible> Policy<E> for Never {
    type Stored = Infallible;
    type Detail<'a>
        = Infallible
    where
        E: 'a;
    type Pool = Self;
    type State<'d> = region::Value<region::Identity<'d>, (Option<Errno>, Option<Transmit>)>;

    fn try_pool(_: capacity::Count) -> Result<Self::Pool, alloc::Error> {
        Ok(Self)
    }

    fn vacant<'d>(token: &region::Token<region::Identity<'d>>) -> Self::State<'d> {
        token.bind((None, None))
    }

    unsafe fn arm<'d>(
        _: &Self::Pool,
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Arm<Self::Stored> {
        let (receive, transmit) = *token.borrow(state);
        match native(receive, transmit) {
            None => Arm::Ready,
            Some(error) => Arm::Failed(error),
        }
    }

    fn disarm<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Disarm {
        match token.borrow(state) {
            (None, None) => Disarm::Vacant,
            _ => Disarm::Detailed,
        }
    }

    fn failed<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        cause: Failure<E>,
    ) {
        let (receive, transmit) = token.borrow_mut(state);
        match cause {
            Failure::Wire(cause) => cause.eliminate(),
            Failure::Receive(errno) => {
                receive.get_or_insert(errno);
            }
            Failure::Transmit(failure) => {
                transmit.get_or_insert(failure);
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
        C: for<'a> From<&'a Error<Self::Stored>> + for<'a> From<&'a client_capacity::Error>,
    {
        let (receive, transmit) = mem::take(token.borrow_mut(state));
        let cause = native::<Self::Stored>(receive, transmit);
        let progress = retire::<D, Self::Stored, C, K>(cause.as_ref(), lane, work, token, reason);
        if matches!(progress, reply::Progress::Pending(_)) {
            *token.borrow_mut(state) = (receive, transmit);
        }
        progress
    }

    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>) {
        *token.borrow_mut(state) = (None, None);
    }

    unsafe fn scoped<'a>(value: Self::Stored) -> Self::Detail<'a>
    where
        E: 'a,
    {
        match value {}
    }
}

enum Record<E> {
    Vacant,
    Armed {
        slot: NonNull<pool::raw::Entry<shared::Resident<E>>>,
        receive: Option<Errno>,
        transmit: Option<Transmit>,
    },
    Detailed(Error<Stored<E>>),
}

#[doc(hidden)]
pub struct State<'d, E>(region::Value<region::Identity<'d>, Record<E>>);

impl<E> Drop for State<'_, E> {
    fn drop(&mut self) {
        raw::release(mem::replace(self.0.get_mut(), Record::Vacant));
    }
}

impl<E> Policy<E> for Retain {
    type Stored = Stored<E>;
    type Detail<'a>
        = Cause<'a, E>
    where
        E: 'a;
    type Pool = pool::recycle::Store<shared::Resident<E>>;
    type State<'d> = State<'d, E>;

    fn try_pool(capacity: capacity::Count) -> Result<Self::Pool, alloc::Error> {
        pool::recycle::Store::try_new(capacity)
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
            Record::Armed { .. } => Arm::Ready,
            Record::Detailed(error) => Arm::Failed(match error.try_clone() {
                Ok(error) => error,
                Err(error) => Error::Retain(error),
            }),
            Record::Vacant => match pool.vacancies().vacancy() {
                Some(vacancy) => {
                    *report = Record::Armed {
                        slot: vacancy.reserve().into_raw(),
                        receive: None,
                        transmit: None,
                    };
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
        match mem::replace(report, Record::Vacant) {
            Record::Vacant => Disarm::Vacant,
            Record::Armed {
                slot,
                receive,
                transmit,
            } => {
                raw::release_slot(slot);
                match native(receive, transmit) {
                    Some(error) => {
                        *report = Record::Detailed(error);
                        Disarm::Detailed
                    }
                    None => Disarm::Vacant,
                }
            }
            record @ Record::Detailed(_) => {
                *report = record;
                Disarm::Detailed
            }
        }
    }

    fn failed<'d>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        cause: Failure<E>,
    ) {
        let report = token.borrow_mut(&state.0);
        *report = match (mem::replace(report, Record::Vacant), cause) {
            (Record::Vacant, Failure::Wire(_)) => Record::Vacant,
            (Record::Vacant, Failure::Receive(errno)) => Record::Detailed(Error::receive(errno)),
            (Record::Vacant, Failure::Transmit(error)) => Record::Detailed(Error::transmit(error)),
            (
                Record::Armed {
                    slot,
                    mut receive,
                    transmit,
                },
                Failure::Receive(errno),
            ) => {
                receive.get_or_insert(errno);
                Record::Armed {
                    slot,
                    receive,
                    transmit,
                }
            }
            (
                Record::Armed {
                    slot,
                    receive,
                    mut transmit,
                },
                Failure::Transmit(error),
            ) => {
                transmit.get_or_insert(error);
                Record::Armed {
                    slot,
                    receive,
                    transmit,
                }
            }
            (
                Record::Armed {
                    slot,
                    receive,
                    transmit,
                },
                Failure::Wire(cause),
            ) => {
                let cause = raw::commit(slot, cause);
                let error = match receive {
                    Some(errno) => Error::wire_receive(cause, errno),
                    None => Error::wire(cause),
                };
                let error = match transmit {
                    Some(transmit) => error.with_transmit(transmit),
                    None => error,
                };
                Record::Detailed(error)
            }
            (Record::Detailed(error), Failure::Receive(errno)) => {
                Record::Detailed(error.with_receive(errno))
            }
            (Record::Detailed(error), Failure::Transmit(transmit)) => {
                Record::Detailed(error.with_transmit(transmit))
            }
            (detailed @ Record::Detailed(_), Failure::Wire(_)) => detailed,
        };
    }

    fn retire<'d, D: Footprint, C, K>(
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
        lane: reply::raw::Lane<'_, 'd, D, D::Amount, C, K>,
        work: app::Work<'_, 'd>,
        reason: close::Reason,
    ) -> reply::Progress
    where
        C: for<'a> From<&'a Error<Self::Stored>> + for<'a> From<&'a client_capacity::Error>,
    {
        let record = mem::replace(token.borrow_mut(&state.0), Record::Vacant);
        let progress = match &record {
            Record::Detailed(error) => {
                retire::<D, Self::Stored, C, K>(Some(error), lane, work, token, reason)
            }
            Record::Armed {
                receive, transmit, ..
            } => retire::<D, Self::Stored, C, K>(
                native::<Self::Stored>(*receive, *transmit).as_ref(),
                lane,
                work,
                token,
                reason,
            ),
            Record::Vacant => retire::<D, Self::Stored, C, K>(None, lane, work, token, reason),
        };
        if matches!(progress, reply::Progress::Pending(_)) {
            *token.borrow_mut(&state.0) = record;
        } else {
            raw::release(record);
        }
        progress
    }

    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>) {
        raw::release(mem::replace(token.borrow_mut(&state.0), Record::Vacant));
    }

    unsafe fn scoped<'a>(value: Self::Stored) -> Self::Detail<'a>
    where
        E: 'a,
    {
        unsafe { raw::scoped(value) }
    }
}
