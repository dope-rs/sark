use core::mem::size_of;
use std::num::NonZero;

use dope_quic::{conn::stream::resident::Local, wire::stream::Id};
use o3::depot::queue::ring;
use sark_core::http::field::metadata::{block, section::rules};

use crate::{
    conn::{
        self,
        event::{self, Event},
        io::{
            ingress::{
                Parts,
                stream::{drive, table::Removal},
            },
            write::feedback::Feedback,
        },
    },
    qpack::stream,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) enum Progress {
    Idle,
    Moved,
}

#[must_use = "discarded receive credit must be reconciled or deferred"]
pub(crate) struct Discard {
    token: Option<event::Token>,
    bytes: usize,
}

impl Discard {
    pub(crate) fn into_parts(self) -> (Option<event::Token>, usize) {
        (self.token, self.bytes)
    }
}

#[repr(transparent)]
pub(crate) struct Credit<C> {
    conn: C,
}

impl<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial>
    Credit<&'a mut conn::Connection<'d, P, A, H>>
{
    pub(crate) const fn new(conn: &'a mut conn::Connection<'d, P, A, H>) -> Self {
        Self { conn }
    }
    pub(crate) fn hold(self) {
        self.conn.ingress.data_credit = conn::CreditMode::Held;
    }

    pub(crate) fn is_held(&self) -> bool {
        self.conn.ingress.data_credit == conn::CreditMode::Held
    }

    pub(crate) fn delivered(self, id: Id) {
        self.conn.streams.deliver_data(id);
    }

    pub(crate) fn release(self, bytes: usize) -> Result<(), conn::Error> {
        if bytes == 0 {
            return Ok(());
        }
        if self.conn.ingress.data_credit != conn::CreditMode::Held {
            return Err(conn::Error::CreditMode { bytes });
        }
        self.conn.release_rx(bytes)
    }

    /// Resumes one DATA barrier and queues the established transport pull.
    pub(crate) fn resume(self, id: Id) -> Result<(), conn::Error> {
        drive::<true, _, _, _>(self.conn, id)
    }

    pub(crate) fn discard(self, id: Id) -> Result<Discard, conn::Error> {
        let (parts, streams) = Parts::split(self.conn);
        let selected = Removal::select(streams, &parts.ingress.segments, id, None)?;
        Self::clear::<false>(parts, id, selected)
    }

    pub(crate) fn reject(self, id: Id, open: Option<event::Token>) -> Result<Discard, conn::Error> {
        let (parts, streams) = Parts::split(self.conn);
        let selected = Removal::select(streams, &parts.ingress.segments, id, open)?;
        Self::clear::<true>(parts, id, selected)
    }

    fn clear<const RETAIN: bool>(
        parts: Parts<'_, 'd, P, A, H>,
        id: Id,
        selected: Option<Removal<'_, 'd>>,
    ) -> Result<Discard, conn::Error> {
        let cancel = if parts.settings.local_settings.table().get() != 0 {
            let feedback = Feedback::new(&mut parts.qpack.feedback, &mut parts.queues.write_budget)
                .try_cancel(id.get(), parts.session)?;
            Some(feedback)
        } else {
            None
        };
        let (token, mut bytes, retained) = match selected {
            Some(slot) => {
                let (token, bytes, retained) = slot.clear(
                    &mut parts.ingress.budget,
                    &mut parts.ingress.waiters,
                    RETAIN,
                )?;
                (Some(token), bytes, retained)
            }
            None => (None, 0, None),
        };
        let mut scan = ring::raw::Scan::new(&mut parts.ingress.receive_credits);
        while let Some(mut front) = scan.front() {
            let (receipt, more) = front.get_mut();
            if receipt.id() == id {
                let released = *more;
                drop(front.detach());
                bytes = conn::try_add_credit(bytes, released)?;
            } else {
                front.keep();
            }
        }
        if let Some(feedback) = cancel {
            feedback.commit();
            parts.qpack.blocked.remove(id);
        }
        if let Some(entry) = retained {
            entry.defer(&mut parts.ingress.waiters)?;
        }
        Ok(Discard { token, bytes })
    }

    pub(crate) fn discard_for(
        self,
        token: event::Token,
        bytes: usize,
    ) -> Result<(usize, usize), conn::Error> {
        let (queued, released) = Event::try_discard(&mut self.conn.ingress.events, token)?;
        Ok((queued, conn::try_add_credit(bytes, released)?))
    }
}

const _: () = assert!(size_of::<Credit<&mut conn::Connection<'static>>>() == size_of::<usize>());

#[repr(transparent)]
pub(crate) struct Status<C> {
    conn: C,
}

impl<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial>
    Status<&'a conn::Connection<'d, P, A, H>>
{
    pub(crate) const fn new(conn: &'a conn::Connection<'d, P, A, H>) -> Self {
        Self { conn }
    }
    pub(crate) fn has_cancel(&self) -> bool {
        self.conn.ingress.cancellations != 0
    }

    /// Whether this stream still owns an outstanding DATA delivery.
    pub(crate) fn is_held(&self, id: Id) -> bool {
        self.conn.streams.barrier(id).is_held()
    }

    pub(crate) fn is_rejected(&self, id: Id) -> bool {
        self.conn.streams.barrier(id).is_rejected()
    }

    pub(crate) fn contains(&self, local: Local) -> bool {
        self.conn.streams.token(local.id()).is_some()
            || (&self.conn.ingress.events).into_iter().any(|event| {
                !matches!(
                    event,
                    event::Event::Reset {
                        origin: event::Origin::Wire,
                        ..
                    } | event::Event::Stopped {
                        origin: event::Origin::Wire,
                        ..
                    }
                ) && event
                    .stream_id()
                    .is_some_and(|token| token.raw() == local.key().raw().get())
            })
    }

    pub(crate) fn has_work(self) -> bool {
        !self.conn.ingress.events.is_empty()
            || self.conn.ingress.waiters.has_ready()
            || !self.conn.ingress.receive_credits.is_empty()
            || self
                .conn
                .qpack
                .blocked
                .has_ready(self.conn.qpack.qpack_decoder.insert_count())
            || self.feedback().is_some()
    }

    /// Returns the head feedback waiter if its instruction fits.
    fn feedback(self) -> Option<Id> {
        let id = self.conn.ingress.waiters.feedback()?;
        let cmd = if self.conn.streams.is_encoder(id) {
            stream::Instruction::InsertCountIncrement {
                increment: NonZero::<u64>::MIN,
            }
        } else {
            stream::Instruction::SectionAcknowledgment {
                stream_id: id.get(),
            }
        };
        Feedback::can_prepare(
            &self.conn.qpack.feedback,
            &self.conn.queues.write_budget,
            &self.conn.session,
            cmd,
        )
        .then_some(id)
    }
}

const _: () = assert!(size_of::<Status<&conn::Connection<'static>>>() == size_of::<usize>());

pub(in crate::conn::io) struct Schedule<C> {
    conn: C,
}

impl<'connection, 'd, P: rules::Policy, A: rules::Push, H: block::Initial>
    Schedule<&'connection mut conn::Connection<'d, P, A, H>>
{
    pub(in crate::conn::io) const fn new(
        conn: &'connection mut conn::Connection<'d, P, A, H>,
    ) -> Self {
        Self { conn }
    }

    fn retry(&mut self) -> Result<(), conn::Error> {
        let count = self.conn.qpack.qpack_decoder.insert_count();
        let Some(id) = self.conn.qpack.blocked.pop_ready(count) else {
            return Ok(());
        };
        let recv = self
            .conn
            .streams
            .recv_mut(id)
            .ok_or(conn::Error::StreamMissing {
                stream_id: id.get(),
            })?;
        self.conn
            .ingress
            .waiters
            .push_ready(id, recv)
            .map_err(conn::Error::Wait)?;
        Ok(())
    }

    fn promote(&mut self) -> Result<(), conn::Error> {
        let Some(id) = Status::new(self.conn).feedback() else {
            return Ok(());
        };
        let recv = self
            .conn
            .streams
            .recv_mut(id)
            .ok_or(conn::Error::StreamMissing {
                stream_id: id.get(),
            })?;
        self.conn
            .ingress
            .waiters
            .promote(id, recv)
            .map_err(conn::Error::Wait)?;
        Ok(())
    }

    pub(in crate::conn::io) fn step(&mut self) -> Result<Progress, conn::Error> {
        if self.conn.ingress.waiters.is_empty() && self.conn.qpack.blocked.is_empty() {
            return Ok(Progress::Idle);
        }
        self.advance()
    }

    fn advance(&mut self) -> Result<Progress, conn::Error> {
        if self.conn.ingress.events.is_full() || self.conn.ingress.receive_credits.is_full() {
            return Ok(Progress::Idle);
        }
        self.promote()?;
        self.retry()?;
        let Some(id) = self
            .conn
            .ingress
            .waiters
            .pop_ready(&mut self.conn.streams)?
        else {
            return Ok(Progress::Idle);
        };
        drive::<false, _, _, _>(self.conn, id)?;
        Ok(Progress::Moved)
    }
}
