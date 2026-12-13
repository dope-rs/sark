use core::{fmt::Debug, ops::ControlFlow, task::Poll};
use dope::net::link::egress::data;
use dope::{
    core::driver,
    manifold::network::{
        conn::{
            Stated,
            egress::{self, Failure, exec},
        },
        listener::conn::{self, write::body},
    },
};
use dope_fiber::task::{Stream, context};
use o3::{
    base::num,
    buffer::{resident::bound::Bound, segments},
    depot::arena::slab,
    mem::slot,
};
use sark_core::life::{self, exchange, sequence};
use sark_http::{
    field::date,
    payload::response::dispatch::{self, chunk::Chunk},
};

use crate::{
    Content,
    session::output::{self, Active, Encode as _, Pending, Progress},
    wire::{head::Connection, output::Error},
};

type Exchange<'d, X> = exchange::Id<conn::Id<'d, <X as conn::Spec<'d>>::Id>, u64>;
type Frame<'d> = Content<'d, output::Frame<'d>>;
type Response<'d, K, B, T, S> = super::Response<'d, Active<K, Pending<'d, B, T>>, S>;
type Vacant<'a, 'd, B, T> = slot::Vacant<'a, Pending<'d, B, T>, (), slot::Tagged>;
type Staged<'a, 'd, B, T> = slot::Occupied<'a, Pending<'d, B, T>, (), slot::Tagged>;

pub struct Turn<'a, 'd, L, Native> {
    pub(in crate::session) life: &'a mut L,
    pub(in crate::session) clock: &'a date::Clock,
    pub(in crate::session) ctx: &'a mut Native,
    pub(in crate::session) driver: &'a mut driver::Local<'d>,
}

pub(super) enum Action<V> {
    Pending,
    Rejected,
    Failed,
    Fixed(u64),
    Chunked(V),
}

impl<'d, X, L, B: Bound, Tag: Copy + 'd> Turn<'_, 'd, L, conn::Ctx<'_, '_, 'd, X>>
where
    X: conn::Spec<'d, Body = Frame<'d>, Tag = Tag, Mode: exec::Mode<Bound = B>>,
    L: sequence::Mode<conn::Id<'d, X::Id>, TransportTag = Tag>,
{
    fn transmit<'a>(
        session: &mut L::Session,
        connect: &mut Connection,
        frame: ControlFlow<Staged<'a, 'd, B, Tag>, (Vacant<'a, 'd, B, Tag>, Frame<'d>)>,
        exchange: Exchange<'d, X>,
        turn: &mut Self,
    ) -> ControlFlow<Poll<()>, Vacant<'a, 'd, B, Tag>> {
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

    fn terminator<'a>(
        session: &mut L::Session,
        connect: &mut Connection,
        slot: ControlFlow<Staged<'a, 'd, B, Tag>, Vacant<'a, 'd, B, Tag>>,
        exchange: Exchange<'d, X>,
        turn: &mut Self,
    ) -> ControlFlow<Poll<()>, u64> {
        let frame = slot.map_continue(|slot| (slot, Content::Stream(Chunk::terminator())));
        let _ = Self::transmit(session, connect, frame, exchange, turn)?;
        ControlFlow::Continue(0)
    }

    fn end<const FRESH: bool, const Q: usize, Key, Flat>(
        key: &mut Option<Key>,
        connect: &mut Connection,
        member: slab::raw::Anchored<'_, Flat, X::Id>,
        quota: [&mut u32; Q],
        sent: ControlFlow<Poll<()>, u64>,
        exchange: Exchange<'d, X>,
        turn: &mut Self,
    ) -> ControlFlow<()> {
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

    pub fn poll_stream<'a, const ACTIVATE: bool, S, Kind, Key, Index>(
        response: &'a mut Response<'d, Key, B, Tag, L::Session>,
        mut child: super::Selected<'_, S, S::Count, Index>,
        exchange: Exchange<'d, X>,
        turn: &mut Self,
    ) -> Progress<'a, Key, L::Session, Vacant<'a, 'd, B, Tag>>
    where
        S: Stream<'d> + dispatch::Extent<Kind>,
        S::Item: TryInto<Chunk<'d>, Error: Debug>,
        Index: num::raw::Word,
    {
        let action = 'drive: {
            if ACTIVATE && turn.ctx.pending() == egress::Pending::Present {
                break 'drive Action::Pending;
            }
            let mut sent = match response.active.pending.entry() {
                ControlFlow::Break(value) => Self::transmit(
                    &mut response.session,
                    &mut response.connection,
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
                            &mut response.session,
                            &mut response.connection,
                            ControlFlow::Continue((slot, frame)),
                            exchange,
                            turn,
                        );
                    }
                }
            }
            response.connection = Connection::Close;
            turn.ctx.close_after(Stated::Application);
            Action::Failed
        };
        Progress {
            action,
            key: &mut response.active.key,
            connect: &mut response.connection,
            session: &mut response.session,
        }
    }

    pub fn poll_end<const ACTIVATE: bool, const Q: usize, Key, Flat>(
        response: &mut Response<'d, Key, B, Tag, L::Session>,
        member: slab::raw::Anchored<'_, Flat, X::Id>,
        quota: [&mut u32; Q],
        exchange: Exchange<'d, X>,
        turn: &mut Self,
    ) -> ControlFlow<()> {
        const {
            assert!(Q <= 1);
        }
        if ACTIVATE && turn.ctx.pending() == egress::Pending::Present {
            return ControlFlow::Break(());
        }
        let sent = Self::terminator(
            &mut response.session,
            &mut response.connection,
            response.active.pending.entry(),
            exchange,
            turn,
        );
        Self::end::<false, Q, _, _>(
            &mut response.active.key,
            &mut response.connection,
            member,
            quota,
            sent,
            exchange,
            turn,
        )
    }

    pub fn stream_done<const FRESH: bool, const Q: usize, Key, Flat>(
        progress: Progress<'_, Key, L::Session, Vacant<'_, 'd, B, Tag>>,
        mut member: slab::raw::Anchored<'_, Flat, X::Id>,
        end: impl Into<Flat>,
        quota: [&mut u32; Q],
        exchange: Exchange<'d, X>,
        turn: &mut Self,
    ) -> ControlFlow<()> {
        let sent = match progress.action {
            Action::Pending => return ControlFlow::Break(()),
            Action::Rejected | Action::Failed => {
                super::release([member], progress.key, quota);
                if FRESH && matches!(progress.action, Action::Rejected) {
                    turn.life.observe(life::Event::TaskCancelled(exchange));
                } else {
                    output::ready::<_, _, FRESH, 0>(turn.life, exchange);
                }
                exchange.retire(turn.life, life::Outcome::Rejected);
                return ControlFlow::Continue(());
            }
            Action::Fixed(left) => ControlFlow::Continue(left),
            Action::Chunked(slot) => {
                member.value().set(end.into());
                Self::terminator(
                    progress.session,
                    progress.connect,
                    ControlFlow::Continue(slot),
                    exchange,
                    turn,
                )
            }
        };
        Self::end::<FRESH, Q, _, _>(
            progress.key,
            progress.connect,
            member,
            quota,
            sent,
            exchange,
            turn,
        )
    }
}
