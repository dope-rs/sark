use std::convert::Infallible;

use dope::core::{Errno, driver::schedule::app};
use dope::manifold::{
    app::creation,
    client::{close, conn::Transmit},
    network::wire::{self, failure, terminal},
};
use dope_fiber::reply::{self, usage::Footprint};
use o3::{base::cell::region, depot::capacity::Count};

use crate::{config, conn::Error, exchange::capacity};

pub mod raw;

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

impl<E: Impossible> raw::Policy<E> for Never {
    type Stored = Infallible;
    type Detail<'a>
        = Infallible
    where
        E: 'a;
    type Pool = Self;
    type State<'d> = region::Value<region::Identity<'d>, Native>;

    fn try_pool(_: Count) -> Result<Self::Pool, creation::Error> {
        Ok(Self)
    }

    fn vacant<'d>(token: &region::Token<region::Identity<'d>>) -> Self::State<'d> {
        token.bind(Native::default())
    }

    unsafe fn arm<'a, 'd>(
        _: &'a Self::Pool,
        state: &Self::State<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Arm<Self::Detail<'a>>
    where
        E: 'a,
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
        let cause = token.borrow(state).error();
        let progress =
            Error::<Self::Stored>::retire::<D, C, K>(cause.as_ref(), lane, work, token, reason);
        if matches!(progress, reply::Progress::Complete(_)) {
            *token.borrow_mut(state) = Native::default();
        }
        progress
    }

    fn clear<'d>(state: &Self::State<'d>, token: &mut region::Token<region::Identity<'d>>) {
        *token.borrow_mut(state) = Native::default();
    }

    unsafe fn scoped<'a>(error: Error<Self::Stored>) -> Error<Self::Detail<'a>>
    where
        E: 'a,
    {
        error
    }
}
