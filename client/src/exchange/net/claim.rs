use std::{convert::Infallible, mem};

use crate::{Error, capacity, conn};
use dope::{
    core::{
        driver,
        driver::route::{Identity, KeyTag},
    },
    manifold::client::{conn::Id, port},
};
use dope_fiber::reply::recv::attach;
use net::pools;
use o3::{base::cell::region, buffer::pool};

use crate::{
    config::report,
    exchange::net,
};

pub(super) enum Acquire<T, D> {
    Ready(T),
    Pending,
    FailureReport,
    Failed(conn::Error<D>),
    Reply(attach::Error),
}

pub(super) enum Arm<T, D> {
    Ready(T),
    Missing,
    FailureReport(T),
    Failed(conn::Error<D>),
    Reply(attach::Error),
}

/// One connection owned for exactly one application poll.
#[repr(C)]
pub(crate) struct Claim<'s, 'turn, 'd, ID: Identity, Tag = (), E = Infallible, F = report::Never>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::raw::Policy<E>,
    E: 's,
{
    driver: &'turn mut driver::Local<'d>,
    current: pools::Bound<'s, 'd, ID, Tag, E, F>,
    owner: &'s net::Transport<'d, ID, Tag, E, F>,
}

impl<'s, 'turn, 'd, ID: Identity, Tag, E, F> Claim<'s, 'turn, 'd, ID, Tag, E, F>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::raw::Policy<E>,
    E: 's,
{
    pub(crate) fn try_acquire(
        owner: &'s net::Transport<'d, ID, Tag, E, F>,
        driver: &'turn mut driver::Local<'d>,
        tag: Tag,
        io: &port::Port<'d, pool::Cursor, ID>,
    ) -> Result<Option<Self>, Error<F::Detail<'s>>> {
        match owner.pool.acquire(driver, tag, io) {
            Acquire::Ready(current) => Ok(Some(Self {
                driver,
                current,
                owner,
            })),
            Acquire::Pending => Ok(None),
            Acquire::FailureReport => Err(Error::Capacity(capacity::Error::FailureReport)),
            Acquire::Failed(error) => Err(Error::Transport(unsafe {
                F::scoped(error)
            })),
            Acquire::Reply(error) => {
                owner.waiters.begin_drain();
                Err(Error::Reply(error))
            }
        }
    }

    pub(crate) fn try_new(
        owner: &'s net::Transport<'d, ID, Tag, E, F>,
        driver: &'turn mut driver::Local<'d>,
        conn: Id<'d, ID>,
    ) -> Result<Self, Error<F::Detail<'s>>> {
        match owner.pool.arm(driver.region_token(), conn) {
            Arm::Ready(current) => Ok(Self {
                driver,
                current,
                owner,
            }),
            Arm::Missing => Err(Error::NotConnected),
            Arm::FailureReport(current) => {
                Self {
                    driver,
                    current,
                    owner,
                }
                .release();
                Err(Error::Capacity(capacity::Error::FailureReport))
            }
            Arm::Failed(error) => Err(Error::Transport(unsafe {
                F::scoped(error)
            })),
            Arm::Reply(error) => {
                owner.waiters.begin_drain();
                Err(Error::Reply(error))
            }
        }
    }

    pub(crate) fn connection(&self) -> Id<'d, ID> {
        self.current.connection()
    }

    pub(crate) fn lane(&self) -> net::Lane<'s, 'd, F::Stored> {
        self.current.lane()
    }

    pub(crate) fn region(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.driver.region_token()
    }

    pub(crate) fn commit(self) {
        let Self {
            driver,
            current,
            owner,
        } = self;
        if let Some(tag) = current.submit(driver.region_token(), owner.idle_policy)
        {
            owner.waiters.wake(tag);
        }
    }

    pub(crate) fn release(self) {
        let Self {
            driver,
            current,
            owner,
        } = self;
        if let Some(tag) = current.release(driver, owner.idle_policy) {
            owner.waiters.wake(tag);
        }
    }

    pub(crate) fn retire(self) {
        self.current.close(self.driver.region_token());
    }
}

const _: () = {
    assert!(
        mem::size_of::<pools::Bound<'static, 'static, KeyTag<0>, ()>>()
            == mem::size_of::<&()>() + mem::size_of::<Id<'static, KeyTag<0>>>()
    );
    assert!(
        mem::size_of::<Option<pools::Bound<'static, 'static, KeyTag<0>, ()>>>()
            == mem::size_of::<pools::Bound<'static, 'static, KeyTag<0>, ()>>()
    );
    assert!(
        mem::size_of::<Claim<'static, 'static, 'static, KeyTag<0>>>()
            == mem::size_of::<&mut driver::Local<'static>>()
                + mem::size_of::<pools::Bound<'static, 'static, KeyTag<0>, ()>>()
                + mem::size_of::<&net::Transport<'static, KeyTag<0>>>()
    );
};
