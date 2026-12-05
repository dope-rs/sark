use core::{
    convert::Infallible,
    fmt::Debug,
    mem::MaybeUninit,
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
    task::Poll,
};
use dope::net::link::egress::data;
use dope::{
    core::{
        driver::{self, route::Identity},
        executor::task::{Stream, context, storage::fixed::Id},
    },
    manifold::network::{
        conn::egress::{self, Failure, exec},
        listener::conn::{self, write::body},
        wire::Spec,
    },
};
use o3::{
    buffer::{resident::bound::Bound, segments},
    depot::arena::slab,
    mem::slot,
};
use sark_core::{
    life::{self, exchange, sequence},
    manifold::Content,
};
use sark_http::payload::response::dispatch::{self, chunk::Chunk};

use crate::{
    session::output,
    wire::{head::Connection, output::Error},
};

#[repr(C)]
struct Pending<I, P> {
    tag: u8,
    key: MaybeUninit<I>,
    value: MaybeUninit<P>,
}

#[derive(Default)]
#[repr(u8)]
pub enum Active<I, P> {
    #[default]
    Idle = 0,
    Task {
        key: I,
    },
    Pending {
        key: I,
        value: P,
    },
}

impl<I, P> output::Activity for Active<I, P> {
    type Key = I;

    fn key(&self) -> Option<&I> {
        match self {
            Self::Idle => None,
            Self::Task { key } | Self::Pending { key, .. } => Some(key),
        }
    }

    fn park(&mut self, never: Infallible) {
        match never {}
    }
}

impl<'s, 'd, D, P> output::Activity<Id<'s, 'd, D>> for Active<Id<'s, 'd, D>, P> {
    type Key = Id<'s, 'd, D>;

    fn key(&self) -> Option<&Self::Key> {
        <Self as output::Activity>::key(self)
    }

    fn park(&mut self, key: Self::Key) {
        *self = Self::Task { key };
    }
}

impl<I, P> Active<I, P> {
    /// # Safety
    /// Active must hold a task key. Restore its tag and field ownership before
    /// accessing the whole Active again.
    unsafe fn pending(&mut self) -> &mut Pending<I, P> {
        // SAFETY: repr(u8) fixes the tag and C-layout of the occupied variants.
        unsafe { &mut *ptr::from_mut(self).cast::<Pending<I, P>>() }
    }

    /// # Safety
    /// The task owns its key, and its pending output slot is vacant.
    unsafe fn retire<Flat, Domain, const Q: usize>(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        quota: [&mut u32; Q],
    ) {
        member.discard();
        let pending = unsafe { self.pending() };
        unsafe {
            pending.key.assume_init_drop();
        }
        output::reset(&mut pending.tag, quota);
    }
}

impl<'d, Key, B: Bound, Tag: Copy>
    Active<Key, (egress::NonEmpty<Content<'d, output::Frame<'d>>, B>, Tag)>
{
    /// # Safety
    /// No frame means the same slot owns a staged frame. A fresh frame requires vacant storage.
    unsafe fn transmit<'w, const N: usize, ID, W, M, L>(
        &mut self,
        frames: [Content<'d, output::Frame<'d>>; N],
        life: &mut L,
        session: &mut L::Session,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        connect: &mut Connection,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, output::Frame<'d>>, Tag, M>,
        driver: &mut driver::Local<'d>,
    ) -> Poll<ControlFlow<()>>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
        Tag: 'd,
    {
        const {
            assert!(N <= 1);
        }
        let pending = unsafe { self.pending() };
        let tag = 'rejected: {
            let slot = slot::raw::Vacant::new(&mut pending.value);
            let (value, charge) = match frames.into_iter().next() {
                Some(frame) => {
                    let charge = data::raw::Payload::charge(&frame);
                    let tag = life.tag(exchange, charge);
                    life.stage(session, exchange, charge);
                    match egress::NonEmpty::<_, B>::try_bound(frame) {
                        Ok(value) => (slot.insert((value, tag)), charge),
                        Err(error) => {
                            let (frame, cause) = error.into_parts();
                            ctx.reject(conn::Failure::Write(cause));
                            *connect = Connection::Close;
                            ctx.close_after();
                            drop(frame);
                            break 'rejected tag;
                        }
                    }
                }
                None => {
                    pending.tag = 1;
                    let value = unsafe { slot.assume_init() };
                    let charge = data::raw::Payload::charge(value.0.as_inner());
                    (value, charge)
                }
            };
            let error = match ctx.try_send(value, driver) {
                Ok(()) => {
                    life.accept(session, exchange, charge);
                    return Poll::Ready(ControlFlow::Continue(()));
                }
                Err(error) => error,
            };
            let (value, cause) = error.into_parts();
            match cause {
                body::Error::Deferred(_) => {
                    value.into_uninit();
                    pending.tag = 2;
                    return Poll::Pending;
                }
                body::Error::Closed => {}
                body::Error::Rejected(cause) => {
                    ctx.reject(conn::Failure::Write(Failure::Capacity(cause)))
                }
                body::Error::Unavailable(cause) => {
                    ctx.reject(conn::Failure::Write(Failure::Reserve(cause)))
                }
            }
            *connect = Connection::Close;
            ctx.close_after();
            let tag = value.1;
            drop(value);
            tag
        };
        if let Some((owner, charge)) = life.transport(ctx.id(), tag) {
            life.unstage(session, owner, charge);
        }
        Poll::Ready(ControlFlow::Break(()))
    }

    unsafe fn end<'w, Flat, Domain, ID, W, M, L, const FRESH: bool, const Q: usize, const FIXED: bool>(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        quota: [&mut u32; Q],
        left: u64,
        life: &mut L,
        session: &mut L::Session,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        connect: &mut Connection,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, output::Frame<'d>>, L::TransportTag, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
        Tag: 'd,
    {
        let sent = if FIXED {
            unsafe { self.retire(member, quota) };
            if left == 0 {
                ControlFlow::Continue(())
            } else {
                life.diagnostic(&Error::StreamLength {
                    remaining: left,
                    offered: 0,
                });
                *connect = Connection::Close;
                ctx.close_after();
                ControlFlow::Break(())
            }
        } else {
            let sent = if matches!(self, Self::Pending { .. }) {
                unsafe { self.transmit([], life, session, exchange, connect, ctx, driver) }
            } else {
                unsafe {
                    self.transmit(
                        [Content::Stream(output::Frame::terminator())],
                        life, session, exchange, connect, ctx, driver,
                    )
                }
            };
            let Poll::Ready(sent) = sent else {
                output::ready::<_, _, FRESH, 1>(life, exchange);
                return ControlFlow::Break(());
            };
            unsafe {
                self.retire(member, quota);
            }
            sent
        };
        let outcome = match sent {
            ControlFlow::Break(()) => life::Outcome::Rejected,
            ControlFlow::Continue(()) => {
                if matches!(*connect, Connection::Close) {
                    ctx.close_after();
                }
                life::Outcome::Completed
            }
        };
        output::ready::<_, _, FRESH, 0>(life, exchange);
        exchange.retire(life, outcome);
        ControlFlow::Continue(())
    }

    /// # Safety
    /// child and counter are disjoint fields of this member's stream and Active owns its key.
    /// destination installs only its typed End after the stream has been dropped.
    pub unsafe fn poll<
        'w,
        const ACTIVATE: bool,
        const FRESH: bool,
        const Q: usize,
        S,
        Kind,
        Flat,
        Domain,
        ID,
        W,
        M,
        L,
        End,
    >(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        child: NonNull<S>,
        mut counter: NonNull<S::Count>,
        parent: NonNull<Flat>,
        end: End,
        quota: [&mut u32; Q],
        life: &mut L,
        session: &mut L::Session,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        connect: &mut Connection,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, output::Frame<'d>>, L::TransportTag, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
        Tag: 'd,
        S: Stream<'d> + dispatch::Extent<Kind>,
        Flat: From<End>,
        End: Copy,
        S::Item: TryInto<Chunk<'d>, Error: Debug>,
    {
        const {
            assert!(Q <= 1);
        }
        if ACTIVATE && ctx.pending() == egress::Pending::Present {
            return ControlFlow::Break(());
        }
        let mut sent = if matches!(self, Self::Pending { .. }) {
            unsafe { self.transmit([], life, session, exchange, connect, ctx, driver) }
        } else {
            Poll::Ready(ControlFlow::Continue(()))
        };
        loop {
            match sent {
                Poll::Pending => return ControlFlow::Break(()),
                Poll::Ready(ControlFlow::Break(())) => {
                    unsafe {
                        self.retire(member, quota);
                    }
                    if FRESH {
                        life.observe(life::Event::TaskCancelled(exchange));
                    } else {
                        output::ready::<_, _, false, 0>(life, exchange);
                    }
                    exchange.retire(life, life::Outcome::Rejected);
                    return ControlFlow::Continue(());
                }
                Poll::Ready(ControlFlow::Continue(())) => {}
            }
            if L::ENABLED && ctx.work().remaining() == 0 {
                ctx.control().wake_target().wake();
                return ControlFlow::Break(());
            }
            let polled = {
                let mut cx = context::Context::new(ctx.control().wake_target(), ctx.work(), driver);
                match cx.try_continue() {
                    context::Continue::Exhausted => Poll::Pending,
                    context::Continue::Permit(permit) => {
                        let admit = cx.admitted(permit);
                        let pinned = unsafe { Pin::new_unchecked(&mut *child.as_ptr()) };
                        let polled = unsafe { admit.advance(pinned) };
                        match polled {
                            Poll::Pending => Poll::Pending,
                            Poll::Ready(Some(item)) => Poll::Ready(Some(item.try_into())),
                            Poll::Ready(None) => Poll::Ready(None),
                        }
                    }
                }
            };
            match polled {
                Poll::Pending => {
                    life.observe(life::Event::TaskPollPending(exchange));
                    return ControlFlow::Break(());
                }
                Poll::Ready(None) => {
                    if let Some(left) = S::remaining(unsafe { counter.as_mut() }) {
                        let left = *left;
                        return unsafe {
                            self.end::<_, _, _, _, _, _, FRESH, Q, true>(
                                member, quota, left, life, session, exchange, connect, ctx, driver,
                            )
                        };
                    }
                    return unsafe {
                        ptr::drop_in_place(child.as_ptr());
                        parent.as_ptr().write(Flat::from(end));
                        self.end::<_, _, _, _, _, _, FRESH, Q, false>(
                            member, quota, 0, life, session, exchange, connect, ctx, driver,
                        )
                    };
                }
                Poll::Ready(Some(Err(error))) => {
                    life.diagnostic(&error);
                    break;
                }
                Poll::Ready(Some(Ok(item))) => {
                    let frame = if let Some(left) = S::remaining(unsafe { counter.as_mut() }) {
                        let size = item.owner().len();
                        let Some(rest) = left.checked_sub(size as u64) else {
                            life.diagnostic(&Error::StreamLength {
                                remaining: *left,
                                offered: size,
                            });
                            break;
                        };
                        *left = rest;
                        Content::Retained(segments::raw::Data::from(item.into_owner()))
                    } else {
                        Content::Stream(output::Frame::chunk(item))
                    };
                    sent = unsafe {
                        self.transmit([frame], life, session, exchange, connect, ctx, driver)
                    };
                }
            }
        }
        *connect = Connection::Close;
        ctx.close_after();
        unsafe { self.retire(member, quota) };
        output::ready::<_, _, FRESH, 0>(life, exchange);
        exchange.retire(life, life::Outcome::Rejected);
        ControlFlow::Continue(())
    }

    /// # Safety
    /// The member is its exact End variant and Active owns the matching task key.
    pub unsafe fn poll_end<'w, const ACTIVATE: bool, const Q: usize, Flat, Domain, ID, W, M, L>(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        quota: [&mut u32; Q],
        life: &mut L,
        session: &mut L::Session,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        connect: &mut Connection,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, output::Frame<'d>>, L::TransportTag, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
        Tag: 'd,
    {
        const {
            assert!(Q <= 1);
        }
        if ACTIVATE && ctx.pending() == egress::Pending::Present {
            return ControlFlow::Break(());
        }
        unsafe {
            self.end::<_, _, _, _, _, _, false, Q, false>(
                member, quota, 0, life, session, exchange, connect, ctx, driver,
            )
        }
    }

    pub fn cancel<ID: Identity, L>(
        &mut self,
        life: &mut L,
        session: &mut L::Session,
        id: conn::Id<'d, ID>,
    ) where
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
    {
        if matches!(self, Self::Pending { .. }) {
            let pending = unsafe { self.pending() };
            pending.tag = 1;
            let value = unsafe { slot::raw::Vacant::new(&mut pending.value).assume_init() };
            let tag = value.1;
            drop(value);
            if let Some((owner, charge)) = life.transport(id, tag) {
                life.unstage(session, owner, charge);
            }
        }
    }
}
