use core::{
    convert::Infallible,
    fmt::Debug,
    mem::MaybeUninit,
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
    task::Poll,
};
use dope::manifold::network::conn::setup::Native;
use dope::net::link::egress::data;
use dope::{
    core::{
        driver::route::Identity,
        executor::task::{Stream, context, storage::fixed::Id},
    },
    manifold::network::{
        conn::{
            Stated,
            egress::{self, Failure, exec},
        },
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

type Turn<'a, 'ctx, 'w, 'd, ID, W, Tag, M, L, N> = super::Turn<
    'a,
    'd,
    L,
    conn::Ctx<'ctx, 'w, 'd, conn::Bundle<'d, ID, W, Content<'d, output::Frame<'d>>, Tag, M, N>>,
>;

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

impl<'d, Key, B: Bound, Tag: Copy, Session>
    super::Response<
        'd,
        Active<Key, (egress::NonEmpty<Content<'d, output::Frame<'d>>, B>, Tag)>,
        Session,
    >
{
    /// # Safety
    /// No frame means the same slot owns a staged frame. A fresh frame requires vacant storage.
    unsafe fn transmit<'w, const N: usize, ID, W, M, L>(
        &mut self,
        frames: [Content<'d, output::Frame<'d>>; N],
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Turn<'_, '_, 'w, 'd, ID, W, Tag, M, L, impl Native<'d>>,
    ) -> Poll<ControlFlow<()>>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = Session, TransportTag = Tag>,
        Tag: 'd,
    {
        const {
            assert!(N <= 1);
        }
        let pending = unsafe { self.active.pending() };
        let tag = 'rejected: {
            let slot = slot::Vacant::new(&mut pending.value);
            let (value, charge) = match frames.into_iter().next() {
                Some(frame) => {
                    let (_, charge) = data::raw::Payload::measure::<false>(&frame);
                    let tag = turn.life.tag(exchange, charge);
                    turn.life.stage(&mut self.session, exchange, charge);
                    match egress::NonEmpty::<_, B>::try_bound(frame) {
                        Ok(value) => (slot.insert((value, tag)), charge),
                        Err(error) => {
                            let (frame, cause) = error.into_parts();
                            turn.ctx.reject(conn::Failure::Write(cause));
                            self.connection = Connection::Close;
                            turn.ctx.close_after(Stated::Egress);
                            drop(frame);
                            break 'rejected tag;
                        }
                    }
                }
                None => {
                    pending.tag = 1;
                    let value = unsafe { slot::raw::Init::assume_init(slot) };
                    let (_, charge) = data::raw::Payload::measure::<false>(value.0.as_inner());
                    (value, charge)
                }
            };
            let error = match turn.ctx.try_send(value, turn.driver) {
                Ok(()) => {
                    turn.life.accept(&mut self.session, exchange, charge);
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
                body::Error::Rejected(cause) => turn
                    .ctx
                    .reject(conn::Failure::Write(Failure::Capacity(cause))),
                body::Error::Unavailable(cause) => turn
                    .ctx
                    .reject(conn::Failure::Write(Failure::Reserve(cause))),
            }
            self.connection = Connection::Close;
            turn.ctx.close_after(Stated::Egress);
            let tag = value.1;
            drop(value);
            tag
        };
        if let Some((owner, charge)) = turn.life.transport(turn.ctx.id(), tag) {
            turn.life.unstage(&mut self.session, owner, charge);
        }
        Poll::Ready(ControlFlow::Break(()))
    }

    unsafe fn end<
        'w,
        Flat,
        Domain,
        ID,
        W,
        M,
        L,
        const FRESH: bool,
        const Q: usize,
        const FIXED: bool,
    >(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        quota: [&mut u32; Q],
        left: u64,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Turn<'_, '_, 'w, 'd, ID, W, Tag, M, L, impl Native<'d>>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = Session, TransportTag = Tag>,
        Tag: 'd,
    {
        let sent = if FIXED {
            unsafe { self.active.retire(member, quota) };
            if left == 0 {
                ControlFlow::Continue(())
            } else {
                turn.life.diagnostic(&Error::StreamLength {
                    remaining: left,
                    offered: 0,
                });
                self.connection = Connection::Close;
                turn.ctx.close_after(Stated::Application);
                ControlFlow::Break(())
            }
        } else {
            let sent = if matches!(self.active, Active::Pending { .. }) {
                unsafe { self.transmit([], exchange, turn) }
            } else {
                unsafe {
                    self.transmit(
                        [Content::Stream(output::Frame::terminator())],
                        exchange,
                        turn,
                    )
                }
            };
            let Poll::Ready(sent) = sent else {
                output::ready::<_, _, FRESH, 1>(turn.life, exchange);
                return ControlFlow::Break(());
            };
            unsafe {
                self.active.retire(member, quota);
            }
            sent
        };
        let outcome = match sent {
            ControlFlow::Break(()) => life::Outcome::Rejected,
            ControlFlow::Continue(()) => {
                if matches!(self.connection, Connection::Close) {
                    turn.ctx.close_after(Stated::Handler);
                }
                life::Outcome::Completed
            }
        };
        output::ready::<_, _, FRESH, 0>(turn.life, exchange);
        exchange.retire(turn.life, outcome);
        ControlFlow::Continue(())
    }

    /// # Safety
    /// child and counter are disjoint fields of this member's stream and Active owns its key.
    /// target installs only its typed End after the stream has been dropped.
    pub unsafe fn poll_stream<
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
        stream: (NonNull<S>, NonNull<S::Count>),
        target: (NonNull<Flat>, End),
        quota: [&mut u32; Q],
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Turn<'_, '_, 'w, 'd, ID, W, Tag, M, L, impl Native<'d>>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = Session, TransportTag = Tag>,
        Tag: 'd,
        S: Stream<'d> + dispatch::Extent<Kind>,
        Flat: From<End>,
        End: Copy,
        S::Item: TryInto<Chunk<'d>, Error: Debug>,
    {
        const {
            assert!(Q <= 1);
        }
        let (child, mut counter) = stream;
        let (parent, end) = target;
        if ACTIVATE && turn.ctx.pending() == egress::Pending::Present {
            return ControlFlow::Break(());
        }
        let mut sent = if matches!(self.active, Active::Pending { .. }) {
            unsafe { self.transmit([], exchange, turn) }
        } else {
            Poll::Ready(ControlFlow::Continue(()))
        };
        loop {
            match sent {
                Poll::Pending => return ControlFlow::Break(()),
                Poll::Ready(ControlFlow::Break(())) => {
                    unsafe {
                        self.active.retire(member, quota);
                    }
                    if FRESH {
                        turn.life.observe(life::Event::TaskCancelled(exchange));
                    } else {
                        output::ready::<_, _, false, 0>(turn.life, exchange);
                    }
                    exchange.retire(turn.life, life::Outcome::Rejected);
                    return ControlFlow::Continue(());
                }
                Poll::Ready(ControlFlow::Continue(())) => {}
            }
            if L::ENABLED && turn.ctx.work().remaining() == 0 {
                turn.ctx.control().wake_target().wake();
                return ControlFlow::Break(());
            }
            let polled = {
                let mut cx = context::Context::new(
                    turn.ctx.control().wake_target(),
                    turn.ctx.work(),
                    turn.driver,
                );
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
                    turn.life.observe(life::Event::TaskPollPending(exchange));
                    return ControlFlow::Break(());
                }
                Poll::Ready(None) => {
                    if let Some(left) = S::remaining(unsafe { counter.as_mut() }) {
                        let left = *left;
                        return unsafe {
                            self.end::<_, _, _, _, _, _, FRESH, Q, true>(
                                member, quota, left, exchange, turn,
                            )
                        };
                    }
                    return unsafe {
                        ptr::drop_in_place(child.as_ptr());
                        parent.as_ptr().write(Flat::from(end));
                        self.end::<_, _, _, _, _, _, FRESH, Q, false>(
                            member, quota, 0, exchange, turn,
                        )
                    };
                }
                Poll::Ready(Some(Err(error))) => {
                    turn.life.diagnostic(&error);
                    break;
                }
                Poll::Ready(Some(Ok(item))) => {
                    let frame = if let Some(left) = S::remaining(unsafe { counter.as_mut() }) {
                        let size = item.owner().len();
                        let Some(rest) = left.checked_sub(size as u64) else {
                            turn.life.diagnostic(&Error::StreamLength {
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
                    sent = unsafe { self.transmit([frame], exchange, turn) };
                }
            }
        }
        self.connection = Connection::Close;
        turn.ctx.close_after(Stated::Application);
        unsafe { self.active.retire(member, quota) };
        output::ready::<_, _, FRESH, 0>(turn.life, exchange);
        exchange.retire(turn.life, life::Outcome::Rejected);
        ControlFlow::Continue(())
    }

    /// # Safety
    /// The member is its exact End variant and Active owns the matching task key.
    pub unsafe fn poll_end<'w, const ACTIVATE: bool, const Q: usize, Flat, Domain, ID, W, M, L>(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        quota: [&mut u32; Q],
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Turn<'_, '_, 'w, 'd, ID, W, Tag, M, L, impl Native<'d>>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = Session, TransportTag = Tag>,
        Tag: 'd,
    {
        const {
            assert!(Q <= 1);
        }
        if ACTIVATE && turn.ctx.pending() == egress::Pending::Present {
            return ControlFlow::Break(());
        }
        unsafe { self.end::<_, _, _, _, _, _, false, Q, false>(member, quota, 0, exchange, turn) }
    }
}

impl<'d, Key, B: Bound, Tag: Copy>
    Active<Key, (egress::NonEmpty<Content<'d, output::Frame<'d>>, B>, Tag)>
{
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
            let value =
                unsafe { slot::raw::Init::assume_init(slot::Vacant::new(&mut pending.value)) };
            let tag = value.1;
            drop(value);
            if let Some((owner, charge)) = life.transport(id, tag) {
                life.unstage(session, owner, charge);
            }
        }
    }
}
