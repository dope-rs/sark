use std::{convert::Infallible, mem, mem::MaybeUninit};

use crate::{
    Error,
    config::report,
    exchange::{
        Stream, capacity,
        net::{self, pools, reuse},
        request::Encoded,
        timeout,
    },
};
use dope::{
    core::{
        client, driver,
        driver::route::{Identity, KeyTag},
        driver::schedule::clock::Check,
        executor::task::time::budget,
    },
    manifold::client::{
        close,
        conn::Id,
        deadline,
        port::{self, Slot, error::Write},
    },
};
use dope_fiber::reply::{
    self,
    recv::{self, attach, groups},
};
use o3::{
    base::cell::region,
    buffer::pool,
    depot::{self, arena::slab},
    mem::slot,
};

/// One connection owned for exactly one application poll.
#[repr(C)]
pub(crate) struct Claim<
    's,
    'turn,
    'd,
    ID: Identity,
    Tag = (),
    E = Infallible,
    F = report::Never,
    const POOLED: bool = false,
> where
    Tag: net::PoolTag<'d, ID>,
    F: report::raw::Policy<E>,
    E: 's,
{
    token: &'turn mut region::Token<region::Identity<'d>>,
    owner: &'s net::Transport<'d, ID, Tag, E, F>,
    route: (Id<'d, ID>, Tag),
    admission: groups::raw::Registration<
        net::Lane<'s, 'd, F::Stored>,
        groups::raw::Issuer<'turn, 'd>,
        POOLED,
    >,
}

impl<'s, 'turn, 'd, ID: Identity, Tag, E, F> Claim<'s, 'turn, 'd, ID, Tag, E, F, true>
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
        let pool = &owner.pool;
        let clock = driver.driver_ref().clock();
        let (token, issue) = driver.regions_mut();
        let mut vacant = match groups::raw::Registration::try_new(&pool.responses, issue) {
            Ok(vacant) => Some(vacant),
            Err(slab::Vacancy::IdentityExhausted) => return Err(Self::exhausted(owner)),
            Err(slab::Vacancy::Full) => None,
        };
        let mut now = None;
        let mut first = None;
        let head = tag.head(&pool.origins);
        while let Some(index) = head.first() {
            if first == Some(index) {
                break;
            }
            let entry = unsafe { pool.entries.get_unchecked(index.get()) };
            unsafe { head.detach_hook::<true, 0, _>(&pool.entries[..], index, entry.hook()) }
                .0
                .idle();
            // SAFETY: the FIFO links only admitted rows in the original reply arena extent.
            let lane = unsafe { depot::raw::Compact::from_raw(index.raw()) };
            let Some((id, tag)) = entry.ready() else {
                continue;
            };
            let current = pool.bind(lane, tag);
            match entry.admission.get().claim(&mut now, clock) {
                reuse::Claim::Ready => {}
                reuse::Claim::Expired => {
                    current.close(token);
                    io.close(
                        id,
                        close::Directive::reconnect(close::Reason::Timeout(
                            deadline::Kind::Lifetime,
                        )),
                    );
                    continue;
                }
                reuse::Claim::Unavailable => continue,
            }
            let Some(ready) = vacant else {
                continue;
            };
            // SAFETY: this pool owns the selected FIFO row and the arena that admitted it.
            let grant = match groups::raw::Registration::probe(unsafe {
                depot::raw::Proof::new((ready, lane))
            }) {
                Ok(grant) => grant,
                Err(ready) => {
                    vacant = Some(ready);
                    continue;
                }
            };
            match current.arm(token) {
                report::Arm::Ready => {
                    return Ok(Some(Self {
                        owner,
                        token,
                        route: (id, tag),
                        admission: grant,
                    }));
                }
                report::Arm::Failed(error) => return Err(Error::Transport(error)),
                report::Arm::Exhausted => {
                    vacant = Some(grant.cancel());
                    current.enqueue();
                    first.get_or_insert(index);
                }
            }
        }
        if first.is_some() {
            Err(Error::Capacity(capacity::Error::FailureReport))
        } else {
            Ok(None)
        }
    }
}

impl<'s, 'turn, 'd, ID: Identity, Tag, E, F> Claim<'s, 'turn, 'd, ID, Tag, E, F, false>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::raw::Policy<E>,
    E: 's,
{
    pub(crate) fn try_new(
        owner: &'s net::Transport<'d, ID, Tag, E, F>,
        driver: &'turn mut driver::Local<'d>,
        conn: Id<'d, ID>,
    ) -> Result<Self, Error<F::Detail<'s>>> {
        let pool = &owner.pool;
        if pool.responses.is_exhausted() {
            return Err(Self::exhausted(owner));
        }
        let index = reply::raw::LaneIndex::from_conn(conn.lane());
        let (_, tag) = pool
            .entries
            .get(index.get())
            .and_then(|row| row.ready())
            .filter(|(id, _tag)| *id == conn)
            .ok_or(Error::NotConnected)?;
        let current = pool.bind(index, tag);
        let clock = driver.driver_ref().clock();
        let (token, issue) = driver.regions_mut();
        match current.arm(token) {
            report::Arm::Ready => Ok(Self {
                owner,
                token,
                route: (conn, tag),
                admission: groups::raw::Registration::new(current.lane(), issue),
            }),
            report::Arm::Exhausted => {
                let access = &current.entry().admission;
                access.set(access.get().released(owner.idle_policy, clock));
                current.release(token, owner);
                Err(Error::Capacity(capacity::Error::FailureReport))
            }
            report::Arm::Failed(error) => Err(Error::Transport(error)),
        }
    }
}

impl<'s, 'turn, 'd, ID: Identity, Tag, E, F, const POOLED: bool>
    Claim<'s, 'turn, 'd, ID, Tag, E, F, POOLED>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::raw::Policy<E>,
    E: 's,
{
    pub(crate) fn submit<B: ?Sized>(
        self,
        io: &'s port::Port<'d, pool::Cursor, ID>,
        bound: client::Bound<'s, 'd, B>,
        req: Encoded,
        check: Check<'d, budget::Elapsed>,
    ) -> Result<Stream<'s, 'd, B, ID, E, F>, Error<F::Detail<'s>>> {
        let (conn, tag) = self.route;
        let current = self.owner.pool.bind(self.admission.index(), tag);
        let error = 'submit: {
            let (wire, kind) = req.into_parts();
            let mut storage = MaybeUninit::uninit();
            let mut item = match Slot::try_new(
                io,
                self.token,
                conn,
                wire,
                (),
                slot::Vacant::new(&mut storage),
            ) {
                Ok(Ok(item)) => item,
                Ok(Err(_wire)) => break 'submit Error::NotConnected,
                Err(rejected) => {
                    break 'submit match rejected.into_parts().1 {
                        Write::Unknown | Write::Inactive => Error::NotConnected,
                        Write::Rejected(cause) => {
                            Error::Capacity(capacity::Error::RequestEgress(cause))
                        }
                    };
                }
            };
            if let Err(elapsed) = check.check() {
                break 'submit Error::Timeout(timeout::Phase::Dispatch.expire(elapsed));
            }
            let reply = match self.admission.try_register(
                item.get_mut().token(),
                [recv::Accepted::Payload],
                (kind, None),
            ) {
                Ok(reply) => reply,
                Err(error) => break 'submit Error::Reply(error),
            };
            Slot::publish(item);
            if let Some(tag) = current.submit(self.owner.idle_policy) {
                self.owner.waiters.wake(tag);
            }
            return Ok(Stream::new(conn, reply, io, bound));
        };
        if !POOLED || matches!(error, Error::NotConnected) {
            current.close(self.token);
        } else {
            current.release(self.token, self.owner);
        }
        Err(error)
    }

    fn exhausted(owner: &net::Transport<'d, ID, Tag, E, F>) -> Error<F::Detail<'s>> {
        owner.waiters.begin_drain();
        Error::Reply(attach::Error::IdentityExhausted)
    }
}

const _: () = {
    assert!(
        mem::size_of::<pools::Bound<'static, 'static, KeyTag<0>, ()>>()
            == 2 * mem::size_of::<&()>()
    );
    assert!(
        mem::size_of::<Option<pools::Bound<'static, 'static, KeyTag<0>, ()>>>()
            == mem::size_of::<pools::Bound<'static, 'static, KeyTag<0>, ()>>()
    );
    assert!(
        mem::size_of::<Claim<'static, 'static, 'static, KeyTag<0>>>()
            == mem::size_of::<&mut region::Token<region::Identity<'static>>>()
                + mem::size_of::<Id<'static, KeyTag<0>>>()
                + mem::size_of::<&net::Transport<'static, KeyTag<0>>>()
                + mem::size_of::<net::Lane<'static, 'static, Infallible>>()
    );
};
