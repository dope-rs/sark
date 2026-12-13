use core::{convert::Infallible, fmt::Debug, ops::ControlFlow, task::Poll};
use dope::manifold::network::conn::setup::Native;
use dope::net::link::egress::data;
use dope::{
    core::{driver::route::Identity, io::transfer},
    manifold::network::{
        conn::{
            Stated,
            egress::{self, Failure, exec},
        },
        listener::conn::{self, write::body},
        wire::Spec,
    },
};
use dope_fiber::task::{Stream, context, storage::fixed::Id};
use o3::{
    base::num,
    buffer::{resident::bound::Bound, segments},
    depot::arena::slab,
    mem::{self, slot},
};
use sark_core::life::{self, exchange, sequence};
use sark_http::payload::response::dispatch::{self, chunk::Chunk};

use crate::{
    Content,
    session::output::{self, Encode as _},
    wire::{head::Connection, output::Error},
};

type Turn<'a, 'ctx, 'w, 'd, ID, W, Tag, M, L, N> = super::Turn<
    'a,
    'd,
    L,
    conn::Ctx<'ctx, 'w, 'd, conn::Bundle<'d, ID, W, Content<'d, output::Frame<'d>>, Tag, M, N>>,
>;

type Frame<'d> = Content<'d, output::Frame<'d>>;
type Pending<'d, B, T> = (egress::NonEmpty<Frame<'d>, B>, T);
type Vacant<'a, 'd, B, T> = slot::Vacant<'a, Pending<'d, B, T>, (), slot::Tagged>;
type Staged<'a, 'd, B, T> = slot::Occupied<'a, Pending<'d, B, T>, (), slot::Tagged>;

pub struct Active<I, P> {
    key: Option<I>,
    pending: mem::raw::Storage<P>,
}

pub(super) enum Action<V> {
    Pending,
    Rejected,
    Failed,
    Fixed(u64),
    Chunked(V),
}

impl<I, P> Default for Active<I, P> {
    fn default() -> Self {
        Self {
            key: None,
            pending: mem::raw::Storage::new(()),
        }
    }
}

impl<I, P> output::Activity for Active<I, P> {
    type Key = I;

    fn key(&self) -> Option<&I> {
        self.key.as_ref()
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
        self.key = Some(key);
    }
}

impl<'d, Key, B: Bound, Tag: Copy, Session>
    super::Response<'d, Active<Key, Pending<'d, B, Tag>>, Session>
{
    fn transmit<'a, 'w, ID, W, M, L>(
        session: &mut Session,
        connect: &mut Connection,
        frame: ControlFlow<Staged<'a, 'd, B, Tag>, (Vacant<'a, 'd, B, Tag>, Frame<'d>)>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Turn<'_, '_, 'w, 'd, ID, W, Tag, M, L, impl Native<'d>>,
    ) -> ControlFlow<Poll<()>, Vacant<'a, 'd, B, Tag>>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = Session, TransportTag = Tag>,
        Tag: 'd,
    {
        let charge = 'rejected: {
            let (value, charge) = match frame {
                ControlFlow::Continue((slot, frame)) => {
                    let (_, charge) = data::Payload::measure::<false>(&frame);
                    let tag = turn.life.tag(exchange, charge);
                    turn.life.stage(session, exchange, charge);
                    match egress::NonEmpty::<_, B>::try_bound(frame) {
                        Ok(value) => (slot.insert((value, tag)), charge),
                        Err(error) => {
                            let (frame, cause) = error.into_parts();
                            turn.ctx.reject(conn::Failure::Write(cause));
                            *connect = Connection::Close;
                            drop(frame);
                            break 'rejected charge;
                        }
                    }
                }
                ControlFlow::Break(value) => {
                    let (_, charge) = data::Payload::measure::<false>(value.get().0.as_inner());
                    (value, charge)
                }
            };
            let error = match turn.ctx.try_send(value, turn.driver) {
                Ok(slot) => {
                    turn.life.accept(session, exchange, charge);
                    return ControlFlow::Continue(slot);
                }
                Err(error) => error,
            };
            let (value, cause) = error.into_parts();
            match cause {
                body::Error::Deferred(_) => return ControlFlow::Break(Poll::Pending),
                body::Error::Closed => turn.ctx.close_after(Stated::Egress),
                body::Error::Rejected(cause) => turn
                    .ctx
                    .reject(conn::Failure::Write(Failure::Capacity(cause))),
                body::Error::Unavailable(cause) => turn
                    .ctx
                    .reject(conn::Failure::Write(Failure::Reserve(cause))),
            }
            *connect = Connection::Close;
            value.clear();
            charge
        };
        turn.life.unstage(session, exchange, charge);
        ControlFlow::Break(Poll::Ready(()))
    }

    fn terminator<'a, 'w, ID, W, M, L>(
        session: &mut Session,
        connect: &mut Connection,
        slot: ControlFlow<Staged<'a, 'd, B, Tag>, Vacant<'a, 'd, B, Tag>>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Turn<'_, '_, 'w, 'd, ID, W, Tag, M, L, impl Native<'d>>,
    ) -> ControlFlow<Poll<()>, u64>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = Session, TransportTag = Tag>,
        Tag: 'd,
    {
        let frame = slot.map_continue(|slot| (slot, Content::Stream(Chunk::terminator())));
        let _ = Self::transmit(session, connect, frame, exchange, turn)?;
        ControlFlow::Continue(0)
    }

    fn end<'w, Flat, Domain, ID, W, M, L, const FRESH: bool, const Q: usize>(
        key: &mut Option<Key>,
        connect: &mut Connection,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        quota: [&mut u32; Q],
        sent: ControlFlow<Poll<()>, u64>,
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
        let left = match sent {
            ControlFlow::Break(Poll::Pending) => {
                output::ready::<_, _, FRESH, 1>(turn.life, exchange);
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(left) => Some(left),
            ControlFlow::Break(Poll::Ready(())) => None,
        };
        super::release([member], key, quota);
        let outcome = match left {
            Some(0) => {
                if matches!(connect, Connection::Close) {
                    turn.ctx.close_after(Stated::Handler);
                }
                life::Outcome::Completed
            }
            Some(left) => {
                turn.life.diagnostic(&Error::StreamLength {
                    remaining: left,
                    offered: 0,
                });
                *connect = Connection::Close;
                turn.ctx.close_after(Stated::Application);
                life::Outcome::Rejected
            }
            None => life::Outcome::Rejected,
        };
        output::ready::<_, _, FRESH, 0>(turn.life, exchange);
        exchange.retire(turn.life, outcome);
        ControlFlow::Continue(())
    }

    pub fn poll_stream<'w, const ACTIVATE: bool, S, Kind, ID, W, M, L, Index>(
        &mut self,
        mut child: super::Selected<'_, S, S::Count, Index>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Turn<'_, '_, 'w, 'd, ID, W, Tag, M, L, impl Native<'d>>,
    ) -> super::Progress<'_, Key, Session, Vacant<'_, 'd, B, Tag>>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = Session, TransportTag = Tag>,
        Tag: 'd,
        S: Stream<'d> + dispatch::Extent<Kind>,
        S::Item: TryInto<Chunk<'d>, Error: Debug>,
        Index: num::raw::Word,
    {
        let action = 'drive: {
            if ACTIVATE && turn.ctx.pending() == egress::Pending::Present {
                break 'drive Action::Pending;
            }
            let mut sent = match self.active.pending.entry() {
                ControlFlow::Break(value) => Self::transmit(
                    &mut self.session,
                    &mut self.connection,
                    ControlFlow::Break(value),
                    exchange,
                    turn,
                ),
                ControlFlow::Continue(slot) => ControlFlow::Continue(slot),
            };
            loop {
                let slot = match sent {
                    ControlFlow::Break(Poll::Pending) => break 'drive Action::Pending,
                    ControlFlow::Break(Poll::Ready(())) => break 'drive Action::Rejected,
                    ControlFlow::Continue(slot) => slot,
                };
                if L::ENABLED && turn.ctx.work().remaining() == 0 {
                    turn.ctx.control().wake_target().wake();
                    break 'drive Action::Pending;
                }
                let polled = {
                    let mut cx = context::Context::new(
                        turn.ctx.control().wake_target(),
                        turn.ctx.work(),
                        turn.driver,
                    );
                    match cx.try_continue() {
                        context::Continue::Exhausted => Poll::Pending,
                        context::Continue::Permit(permit) => cx.admitted(permit).advance(child),
                    }
                };
                match polled {
                    Poll::Pending => {
                        turn.life.observe(life::Event::TaskPollPending(exchange));
                        break 'drive Action::Pending;
                    }
                    Poll::Ready(ControlFlow::Break(mut counter)) => {
                        break 'drive match S::remaining(&mut counter) {
                            Some(left) => Action::Fixed(*left),
                            None => Action::Chunked(slot),
                        };
                    }
                    Poll::Ready(ControlFlow::Continue((item, selected))) => {
                        let item = match item.try_into() {
                            Ok(item) => item,
                            Err(error) => {
                                turn.life.diagnostic(&error);
                                break;
                            }
                        };
                        child = selected;
                        let counter = child.value().metadata_mut();
                        let frame = if let Some(left) = S::remaining(counter) {
                            let size = item.owner().len();
                            let Some(rest) = left.checked_sub(size as u64) else {
                                turn.life.diagnostic(&Error::StreamLength {
                                    remaining: *left,
                                    offered: size,
                                });
                                break;
                            };
                            *left = rest;
                            Content::Retained(segments::raw::Data::from(item.into_owner()).into())
                        } else {
                            Content::Stream(item.frame())
                        };
                        sent = Self::transmit(
                            &mut self.session,
                            &mut self.connection,
                            ControlFlow::Continue((slot, frame)),
                            exchange,
                            turn,
                        );
                    }
                }
            }
            self.connection = Connection::Close;
            turn.ctx.close_after(Stated::Application);
            Action::Failed
        };
        super::Progress {
            action,
            key: &mut self.active.key,
            connect: &mut self.connection,
            session: &mut self.session,
        }
    }

    pub fn poll_end<'w, const ACTIVATE: bool, const Q: usize, Flat, Domain, ID, W, M, L>(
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
        let sent = Self::terminator(
            &mut self.session,
            &mut self.connection,
            self.active.pending.entry(),
            exchange,
            turn,
        );
        Self::end::<_, _, _, _, _, _, false, Q>(
            &mut self.active.key,
            &mut self.connection,
            member,
            quota,
            sent,
            exchange,
            turn,
        )
    }
}

impl<'d, Key, B: Bound, Tag: Copy, Session>
    super::Progress<'_, Key, Session, Vacant<'_, 'd, B, Tag>>
{
    pub fn stream_done<'w, const FRESH: bool, const Q: usize, Flat, Domain, End, ID, W, M, L>(
        self,
        mut member: slab::raw::Anchored<'_, Flat, Domain>,
        end: End,
        quota: [&mut u32; Q],
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        turn: &mut Turn<'_, '_, 'w, 'd, ID, W, Tag, M, L, impl Native<'d>>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, Session = Session, TransportTag = Tag>,
        Tag: 'd,
        Flat: From<End>,
    {
        type Output<'d, K, B, T, S> = super::Response<'d, Active<K, Pending<'d, B, T>>, S>;
        let sent = match self.action {
            Action::Pending => return ControlFlow::Break(()),
            Action::Rejected | Action::Failed => {
                super::release([member], self.key, quota);
                if FRESH && matches!(self.action, Action::Rejected) {
                    turn.life.observe(life::Event::TaskCancelled(exchange));
                } else {
                    output::ready::<_, _, FRESH, 0>(turn.life, exchange);
                }
                exchange.retire(turn.life, life::Outcome::Rejected);
                return ControlFlow::Continue(());
            }
            Action::Fixed(left) => ControlFlow::Continue(left),
            Action::Chunked(slot) => {
                member.value().set(Flat::from(end));
                Output::<Key, B, Tag, Session>::terminator(
                    self.session,
                    self.connect,
                    ControlFlow::Continue(slot),
                    exchange,
                    turn,
                )
            }
        };
        Output::<Key, B, Tag, Session>::end::<_, _, _, _, _, _, FRESH, Q>(
            self.key,
            self.connect,
            member,
            quota,
            sent,
            exchange,
            turn,
        )
    }
}

impl<'d, Key, B: Bound, Tag: Copy> Active<Key, Pending<'d, B, Tag>> {
    pub fn audit(&self) -> (usize, usize) {
        let count = usize::from(self.key.is_some());
        let bytes = match self.pending.get() {
            Some((value, _)) => transfer::Len::from_nonzero(value.geometry().wire()).into_raw(),
            None => 0,
        };
        (count, bytes)
    }

    pub fn cancel<ID: Identity, L>(
        &mut self,
        life: &mut L,
        session: &mut L::Session,
        id: conn::Id<'d, ID>,
    ) where
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
    {
        if let Some(value) = self.pending.occupied() {
            let tag = value.get().1;
            value.clear();
            if let Some((owner, charge)) = life.transport(id, tag) {
                life.unstage(session, owner, charge);
            }
        }
    }
}
