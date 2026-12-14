mod finish;

use core::{mem::MaybeUninit, ops::ControlFlow, pin::Pin, task::Poll};
use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{
        conn::{
            Stated,
            egress::{self, Failure, exec, reserve},
        },
        listener::conn::{
            self,
            write::{self, HEADER_CAPACITY, error},
        },
        wire::Spec,
    },
    net::link::egress::data,
};
use o3::{buffer::resident::bound::Bound, depot::arena::slab, mem};
use sark_core::{
    http::{
        field::date::{Stamp, Value as _},
        payload::response::dispatch::{
            self,
            route::{Mounted, PolicyOf},
        },
    },
    life::{self, exchange, sequence},
    manifold::task::{
        StreamSlot,
        exec::{Invoke, Lookup},
    },
    request,
};

use crate::{
    Content,
    session::{
        Dispatch, Drive, Native, Output,
        output::{Activity, Pending, Polling, ready},
    },
    wire::{
        head::Connection,
        output::{self, Headers},
        parsing::Reason,
        response::Context,
    },
};

type Writer<'o, 't, 'a, 'w, 'd, D, ID, W, L> =
    (Native<'o, 't, 'a, 'w, 'd, D, ID, W, L>, &'a mut L, Stamp);
type Denied = ControlFlow<ControlFlow<()>, error::Admission>;
type Outcome = Result<Option<Stated>, Failure>;
type Metadata<'d> = (request::Id<'d>, Context);

pub struct Response<'d, A, S> {
    pub active: A,
    pub session: S,
    pub reason: Option<Reason<'d>>,
    pub connection: Connection,
}

impl<'d, A, S> Response<'d, A, S> {
    pub(in crate::session) fn send_reason<'w, B, X>(
        &mut self,
        reason: Reason<'d>,
        ctx: &mut conn::Ctx<'_, 'w, 'd, X>,
        driver: &mut driver::Local<'d>,
    ) where
        'd: 'w,
        B: data::Payload<'d> + 'd,
        X: conn::Spec<'d, Body = Content<'d, B>, Tag: Default + 'd>,
    {
        use dope::manifold::network::listener::conn::write::body;

        self.connection = Connection::Close;
        let failure =
            'write: {
                if reason.body.is_empty() {
                    break 'write None;
                }
                let value = match egress::NonEmpty::<_, <X::Mode as exec::Mode>::Bound>::try_bound(
                    Content::<'d, B>::Fixed(reason.body.as_slice()),
                ) {
                    Ok(value) => value,
                    Err(error) => {
                        let (_, cause) = error.into_parts();
                        break 'write Some(cause);
                    }
                };
                let mut pending = mem::raw::Storage::new(());
                let value = pending.insert((value, Default::default()));
                match ctx.try_send(value, driver) {
                    Ok(_) => None,
                    Err(error) => {
                        let (value, cause) = error.into_parts();
                        value.clear();
                        match cause {
                            body::Error::Deferred(_) => return,
                            body::Error::Closed => None,
                            body::Error::Rejected(cause) => Some(egress::Failure::Capacity(cause)),
                            body::Error::Unavailable(cause) => {
                                Some(egress::Failure::Reserve(cause))
                            }
                        }
                    }
                }
            };
        self.reason = None;
        match failure {
            Some(cause) => ctx.reject(conn::Failure::Write(cause)),
            None => ctx.close_after(reason.cause),
        }
    }

    pub fn poll<'turn, 'w, const ACTIVATE: bool, ID, W, L, D>(
        &mut self,
        pool: &mut impl Lookup<D::Task, ID, Key = A::Key>,
        quotas: &mut D::Quotas,
        turn: &mut Drive<'_, 'turn, 'w, 'd, D, ID, W, L>,
        polling: Polling<'turn, 'd>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity,
    {
        let Some(key) = <A as Activity>::key(&self.active) else {
            return ControlFlow::Continue(());
        };
        if ACTIVATE && !polling.is_enabled() && turn.ctx.pending() == egress::Pending::Present {
            return ControlFlow::Continue(());
        }
        let Some(exchange) = turn.life.current(&self.session, turn.ctx.id()) else {
            return ControlFlow::Break(());
        };
        let Some(member) = pool.entry(key) else {
            turn.ctx.close_after(Stated::Handler);
            turn.life.observe(life::Event::TaskCancelled(exchange));
            exchange.retire(turn.life, life::Outcome::Cancelled);
            return ControlFlow::Break(());
        };
        D::poll_slot::<ACTIVATE>(member, self, quotas, turn, polling, exchange)
    }

    fn discard<ID, W, L, D>(
        &mut self,
        pool: &mut impl Lookup<D::Task, ID, Key = A::Key>,
        quotas: &mut D::Quotas,
        life: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    ) where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity,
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

impl<'d, I, S> Response<'d, super::Active<I>, S> {
    pub fn cancel<ID: Identity, W, L, D>(
        &mut self,
        pool: &mut impl Lookup<D::Task, ID, Key = I>,
        quotas: &mut D::Quotas,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Activity = super::Active<I>>,
    {
        let exchange = life.current(&self.session, id);
        self.discard::<ID, W, L, D>(pool, quotas, life, exchange);
    }
}

impl<'d, I, B: Bound, K: Copy, S> Response<'d, super::Active<I, Pending<'d, B, K>>, S> {
    pub fn cancel<ID: Identity, W, L, D>(
        &mut self,
        pool: &mut impl Lookup<D::Task, ID, Key = I>,
        quotas: &mut D::Quotas,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag = K>,
        D: Dispatch<'d, ID, W, L, Activity = super::Active<I, Pending<'d, B, K>>>,
        D::Mode: exec::Mode<Bound = B>,
    {
        let exchange = life.current(&self.session, id);
        self.active.cancel(life, &mut self.session, id);
        self.discard::<ID, W, L, D>(pool, quotas, life, exchange);
    }
}

impl<'d, A, S> Response<'d, A, S> {
    pub fn poll_future<'turn, 'w, const ACTIVATE: bool, ID, W, L, D, F>(
        &mut self,
        future: F,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Drive<'_, 'turn, 'w, 'd, D, ID, W, L>,
        polling: Polling<'turn, 'd>,
    ) -> ControlFlow<ControlFlow<()>, (F::Output, Metadata<'d>)>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
        F: Invoke<'d, Metadata<'d>>,
    {
        if !ACTIVATE && self.reason.is_some() {
            return ControlFlow::Break(ControlFlow::Continue(()));
        }
        let work = turn.ctx.work();
        let permit = match polling {
            Polling::Wait => return ControlFlow::Break(ControlFlow::Break(())),
            Polling::Ready => work.permit(),
            Polling::Admitted(lease) => Some(lease.commit()),
        };
        let target = turn.ctx.control().wake_target();
        let Some(permit) = permit else {
            super::exhausted(target, turn.life, exchange);
            return ControlFlow::Break(ControlFlow::Break(()));
        };
        match future.invoke(target, work, permit, turn.driver) {
            Poll::Ready(reply) => ControlFlow::Continue(reply),
            Poll::Pending => {
                turn.life.observe(life::Event::TaskPollPending(exchange));
                ControlFlow::Break(ControlFlow::Break(()))
            }
        }
    }

    pub fn admit<'out, 'turn, 'a, 'w, const ACTIVATE: bool, const FRESH: bool, ID, W, L, D>(
        &self,
        turn: &'a mut Drive<'_, 'turn, 'w, 'd, D, ID, W, L>,
        polling: &Polling<'turn, 'd>,
        slot: &'out mut MaybeUninit<Output<'turn, 'a, 'w, 'd, D, ID, W, L>>,
    ) -> Result<Writer<'out, 'turn, 'a, 'w, 'd, D, ID, W, L>, Denied>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        if !FRESH {
            if !ACTIVATE && self.reason.is_some() {
                return Err(Denied::Break(ControlFlow::Continue(())));
            }
            if !polling.is_enabled() && turn.ctx.pending() == egress::Pending::Present {
                return Err(Denied::Break(ControlFlow::Break(())));
            }
        }
        let now = turn.driver.driver_ref().clock().now();
        let native = write::Turn::try_admit::<true>(turn.ctx, turn.driver, slot)
            .map_err(Denied::Continue)?;
        Ok((native, turn.life, turn.clock.stamp(now.into())))
    }

    pub fn denied<'turn, 'w, const FRESH: bool, const Q: usize, ID, W, L, D, H, const N: usize>(
        &mut self,
        cause: Denied,
        mut member: slab::raw::Anchored<'_, D::Task, ID>,
        quota: [&mut u32; Q],
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Drive<'_, 'turn, 'w, 'd, D, ID, W, L>,
        heads: [H; N],
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Activity = A, Task: From<H>>,
        A: Activity,
    {
        const { assert!(N == FRESH as usize) };
        let cause = match cause {
            Denied::Break(result) => return result,
            Denied::Continue(error::Admission::Deferred(_)) => {
                for head in heads {
                    member.value().set(head.into());
                }
                ready::<_, _, FRESH, 1>(turn.life, exchange);
                return ControlFlow::Break(());
            }
            Denied::Continue(error::Admission::Closed) => None,
            Denied::Continue(error::Admission::Rejected(cause)) => Some(Failure::Capacity(cause)),
        };
        drop(heads);
        super::release([member], &mut self.active, quota);
        if let Some(cause) = cause {
            turn.ctx.reject(conn::Failure::Write(cause));
        } else if matches!(self.connection, Connection::Close) {
            turn.ctx.close_after(Stated::Handler);
        }
        ready::<_, _, FRESH, 0>(turn.life, exchange);
        exchange.retire(turn.life, life::Outcome::Rejected);
        ControlFlow::Break(())
    }

    pub fn complete<
        'turn,
        'w,
        const FRESH: bool,
        const STREAM: bool,
        const METHOD: u8,
        const Q: usize,
        ID,
        W,
        L,
        D,
        Reply,
        R,
        Marker,
        Key,
        Member,
    >(
        &mut self,
        mut member: slab::raw::Anchored<'_, D::Task, ID>,
        (reply, id, response): (Reply, request::Id<'d>, Context),
        (stream, quota): (Marker, [&mut u32; Q]),
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        (native, life, stamp): Writer<'_, 'turn, '_, 'w, 'd, D, ID, W, L>,
    ) -> Outcome
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity,
        R: PolicyOf,
        Reply: dispatch::Emit<'d, 'd, R>,
        for<'slot> (Pin<&'slot mut D::Task>, Marker):
            StreamSlot<crate::Counted<Reply::Stream, Reply::Kind>, Owner = Option<(Key, Member)>>,
    {
        const {
            assert!(Q <= 1);
        }
        let response = response.persist(self.connection);
        let mut capture = L::Response::default();
        let result = <Reply as dispatch::Emit<'d, 'd, R>>::consume(
            reply,
            output::Encoder::<_, _, _, _, _, false> {
                native: crate::session::Admitted::new(native),
                date: Headers::<Mounted<R, METHOD>>::new(R::Stamp::project(&stamp), response),
                gzip: output::select_gzip::<R, true, _>(response.coding(), &mut ()),
                id: Some(id),
                capture: &mut capture,
                stream: (member.value(), stream),
            },
        );
        if STREAM {
            finish::complete::<_, _, _, _, _, _, _, _, FRESH, 1, Q>(
                result,
                self,
                life,
                exchange,
                &mut capture,
                ([member], quota),
            )
        } else {
            super::release([member], &mut self.active, quota);
            finish::complete::<_, _, L, D::Task, ID, D::Activity, Key, Member, FRESH, 0, 0>(
                result,
                self,
                life,
                exchange,
                &mut capture,
                ([], []),
            )
        }
    }

    pub fn settle<'turn, 'w, const FRESH: bool, ID, W, L, D>(
        &mut self,
        result: Outcome,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Drive<'_, 'turn, 'w, 'd, D, ID, W, L>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
    {
        match result {
            Ok(None) => return ControlFlow::Break(()),
            Ok(Some(cause)) => turn.ctx.close_after(cause),
            Err(cause) => turn.ctx.reject(conn::Failure::Write(cause)),
        }
        ready::<_, _, FRESH, 0>(turn.life, exchange);
        exchange.retire(turn.life, life::Outcome::Rejected);
        ControlFlow::Break(())
    }
}
