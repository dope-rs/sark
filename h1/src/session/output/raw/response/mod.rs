mod finish;

use core::{
    mem::MaybeUninit,
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
    task::Poll,
};
use dope::{
    core::{
        driver::{self, route::Identity},
        executor::task::{
            Fiber, context,
            storage::{
                Scope,
                fixed::{Id, Slab},
            },
        },
    },
    manifold::network::{
        conn::egress::{self, Failure, exec, reserve},
        listener::conn::{
            self,
            write::{self, HEADER_CAPACITY, error},
        },
        wire::Spec,
    },
    net::link::egress::data,
};
use o3::{buffer::resident::bound::Bound, depot::arena::slab, mem::slot};
use sark_core::{
    life::{self, exchange, sequence},
    manifold::{Content, task::response::StreamSlot},
};
use sark_http::{
    h1::head::response::Date,
    payload::{fixed, response::dispatch},
    request,
};

use crate::{
    route::PolicyOf,
    server::date,
    session::output::{Activity, Frame, ready},
    wire::{
        head::Connection,
        output::{self, Headers},
        response::Context,
    },
};

pub struct Response<'d, A, S> {
    pub active: A,
    pub session: S,
    pub reason: Option<fixed::Body<'d>>,
    pub connection: Connection,
}

impl<'d, A, S> Response<'d, A, S> {
    pub(in crate::session) fn send<'w, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        B: data::raw::Payload<'d> + 'd,
        K: Copy + Default + 'd,
        M: exec::Mode,
    {
        use dope::manifold::network::listener::conn::write::body;

        let Some(reason) = self.reason else {
            return ControlFlow::Continue(());
        };
        self.connection = Connection::Close;
        let failure = 'write: {
            if reason.is_empty() {
                break 'write None;
            }
            let value = match egress::NonEmpty::<_, M::Bound>::try_bound(reason.as_slice()) {
                Ok(value) => value,
                Err(error) => {
                    let (_, cause) = error.into_parts();
                    break 'write Some(cause);
                }
            };
            let mut pending = MaybeUninit::uninit();
            let value = slot::raw::Vacant::new(&mut pending).insert((value, K::default()));
            match ctx.try_send(value, driver) {
                Ok(()) => None,
                Err(error) => {
                    let (value, cause) = error.into_parts();
                    drop(value);
                    match cause {
                        body::Error::Deferred(_) => return ControlFlow::Break(()),
                        body::Error::Closed => None,
                        body::Error::Rejected(cause) => Some(egress::Failure::Capacity(cause)),
                        body::Error::Unavailable(cause) => Some(egress::Failure::Reserve(cause)),
                    }
                }
            }
        };
        self.reason = None;
        match failure {
            Some(cause) => ctx.reject(conn::Failure::Write(cause)),
            None => ctx.close_after(),
        }
        ControlFlow::Break(())
    }

    pub fn poll<'s, 'w, const ACTIVATE: bool, const N: usize, ID, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, slab::Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: crate::session::Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity<Key = Id<'s, 'd, ID>>,
    {
        let Some(exchange) = life.current(&self.session, ctx.id()) else {
            return ControlFlow::Break(());
        };
        let Some(key) = <A as Activity>::key(&self.active) else {
            return ControlFlow::Continue(());
        };
        let Some(member) = pool.entry(key) else {
            ctx.close_after();
            life.observe(life::Event::TaskCancelled(exchange));
            exchange.retire(life, life::Outcome::Cancelled);
            return ControlFlow::Break(());
        };
        D::poll_slot::<ACTIVATE>(
            member, self, quotas, life, clock, ctx, driver, polling, exchange,
        )
    }

    fn discard<'s, const N: usize, ID, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, slab::Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    ) where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: crate::session::Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity<Key = Id<'s, 'd, ID>>,
    {
        let Some(key) = <A as Activity>::key(&self.active) else {
            return;
        };
        match pool.entry(key) {
            Some(member) => D::cancel_slot(member, &mut self.active, quotas, life, exchange),
            None => {
                self.active = Default::default();
                if let Some(exchange) = exchange {
                    life.observe(life::Event::TaskCancelled(exchange));
                    exchange.retire(life, life::Outcome::Cancelled);
                }
            }
        }
    }
}

impl<'s, 'd, ID: Identity, S> Response<'d, Option<Id<'s, 'd, ID>>, S> {
    pub fn cancel<const N: usize, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, slab::Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: crate::session::Dispatch<'d, ID, W, L, Activity = Option<Id<'s, 'd, ID>>>,
    {
        let exchange = life.current(&self.session, id);
        self.discard::<N, ID, W, L, D>(pool, quotas, life, exchange);
    }
}

impl<'s, 'd, ID: Identity, B: Bound, K: Copy, S>
    Response<
        'd,
        super::Active<Id<'s, 'd, ID>, (egress::NonEmpty<Content<'d, Frame<'d>>, B>, K)>,
        S,
    >
{
    pub fn cancel<const N: usize, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, slab::Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag = K>,
        D: crate::session::Dispatch<
                'd,
                ID,
                W,
                L,
                Activity = super::Active<
                    Id<'s, 'd, ID>,
                    (egress::NonEmpty<Content<'d, Frame<'d>>, B>, K),
                >,
            >,
        D::Mode: exec::Mode<Bound = B>,
    {
        let exchange = life.current(&self.session, id);
        self.active.cancel(life, &mut self.session, id);
        self.discard::<N, ID, W, L, D>(pool, quotas, life, exchange);
    }
}

impl<'d, A, S> Response<'d, A, S> {
    /// # Safety
    /// Child is the selected Future or completed Reply, according to FRESH.
    /// Member exclusively owns that phase; id and response are its disjoint fields.
    pub unsafe fn complete<
        'slot,
        'w,
        const ACTIVATE: bool,
        const FRESH: bool,
        const STREAM: bool,
        const Q: usize,
        ID,
        W,
        L,
        D,
        F,
        Reply,
        R,
        Case,
        Marker,
        Key,
        Member,
    >(
        &mut self,
        member: slab::raw::Anchored<'slot, D::Task, ID>,
        child: NonNull<()>,
        id: *const request::Id<'d>,
        response: *const Context,
        parent: NonNull<D::Task>,
        case: Case,
        stream: Marker,
        quota: [&mut u32; Q],
        life: &mut L,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: crate::session::Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
        R: PolicyOf,
        F: Fiber<'d, Output = Reply>,
        Reply: dispatch::Emit<'d, 'd, R>,
        Case: crate::session::raw::Install<'d, D::Task, Reply = Reply>,
        (slot::raw::Vacant<'slot, D::Task>, Marker):
            StreamSlot<crate::Counted<Reply::Stream, Reply::Kind>, Owner = Option<(Key, Member)>>,
    {
        const {
            assert!(Q <= 1);
        }
        let Response {
            active,
            session,
            reason: action,
            connection: connect,
        } = self;
        if !ACTIVATE && action.is_some() {
            return ControlFlow::Continue(());
        }
        let mut storage = MaybeUninit::uninit();
        let reply = if FRESH {
            if !polling {
                return ControlFlow::Break(());
            }
            if L::ENABLED && ctx.work().remaining() == 0 {
                ctx.control().wake_target().wake();
                return ControlFlow::Break(());
            }
            let selected = child.cast::<F>().as_ptr();
            let polled = {
                let mut cx = context::Context::new(ctx.control().wake_target(), ctx.work(), driver);
                let future = unsafe { Pin::new_unchecked(&mut *selected) };
                unsafe { context::raw::Admission::budgeted(future, &mut cx) }
            };
            let Poll::Ready(value) = polled else {
                life.observe(life::Event::TaskPollPending(exchange));
                return ControlFlow::Break(());
            };
            let reply = slot::raw::Vacant::new(&mut storage).insert(value);
            unsafe {
                ptr::drop_in_place(selected);
            }
            reply
        } else {
            if !polling && ctx.pending() == egress::Pending::Present {
                return ControlFlow::Break(());
            }
            unsafe {
                slot::raw::Vacant::new(&mut *child.cast::<MaybeUninit<Reply>>().as_ptr())
                    .assume_init()
            }
        };
        let mut out_slot = MaybeUninit::uninit();
        let native = 'admitted: {
            let cause = match write::raw::Output::try_new(ctx, driver, &mut out_slot) {
                Ok(native) => break 'admitted native,
                Err(cause) => cause,
            };
            let cause = match cause {
                error::Admission::Deferred(_) => {
                    if FRESH {
                        let (id, response) = unsafe { (*id, *response) };
                        let place = unsafe { slot::raw::Vacant::new(&mut *parent.as_ptr().cast()) };
                        case.defer(place, reply, id, response).into_uninit();
                    } else {
                        reply.into_uninit();
                    }
                    ready::<_, _, FRESH, 1>(life, exchange);
                    return ControlFlow::Break(());
                }
                error::Admission::Closed => None,
                error::Admission::Rejected(cause) => Some(Failure::Capacity(cause)),
            };
            drop(reply);
            unsafe {
                super::release([member], active, quota);
            }
            if let Some(cause) = cause {
                ctx.reject(conn::Failure::Write(cause));
            } else if matches!(*connect, Connection::Close) {
                ctx.close_after();
            }
            ready::<_, _, FRESH, 0>(life, exchange);
            exchange.retire(life, life::Outcome::Rejected);
            return ControlFlow::Break(());
        };
        let (id, response) = unsafe { (*id, *response) };
        let mark = native.written().into_usize();
        let date = match R::POLICY.date {
            Date::Include => Some(clock.load()),
            Date::Omit => None,
        };
        let response = response.with_connection(*connect);
        let mut capture = L::Response::default();
        let result = <Reply as dispatch::Emit<'d, 'd, R>>::consume(
            reply.into_inner(),
            output::Encoder::<_, _, _, _, false> {
                native,
                date: Headers {
                    value: match &date {
                        Some(date) => Some(date.as_bytes()),
                        None => None,
                    },
                    policy: R::POLICY,
                    response,
                },
                mode: output::Mode::new::<false>(R::POLICY.mode, response.coding(), &mut ()),
                id: Some(id),
                capture: &mut capture,
                stream: (
                    unsafe { slot::raw::Vacant::new(&mut *parent.as_ptr().cast()) },
                    stream,
                ),
            },
        );
        let result = if STREAM {
            unsafe {
                finish::complete::<_, _, _, _, _, _, _, _, _, _, FRESH, 1, Q>(
                    result,
                    life,
                    session,
                    exchange,
                    &mut capture,
                    connect,
                    mark,
                    [member],
                    active,
                    quota,
                )
            }
        } else {
            unsafe {
                super::release([member], active, quota);
            }
            unsafe {
                finish::complete::<
                    ID,
                    W,
                    D::Frame,
                    D::Mode,
                    L,
                    D::Task,
                    ID,
                    D::Activity,
                    Key,
                    Member,
                    FRESH,
                    0,
                    0,
                >(
                    result,
                    life,
                    session,
                    exchange,
                    &mut capture,
                    connect,
                    mark,
                    [],
                    active,
                    [],
                )
            }
        };
        if let Err(cause) = result {
            ctx.reject(conn::Failure::Write(cause));
            ready::<_, _, FRESH, 0>(life, exchange);
            exchange.retire(life, life::Outcome::Rejected);
        }
        ControlFlow::Break(())
    }
}
