use core::marker;

use dope_quic::wire::{
    stream::{Id, Kind},
    varint,
};
use sark_http::field::metadata::section::{rules, state::Selected};

use crate::{
    conn::{
        self, event,
        io::{Resume, ingress::receive::Recv, write},
    },
    frame,
};

pub(super) struct Parts<
    'a,
    'd,
    P: rules::Policy,
    A: rules::Push,
    H: sark_http::field::metadata::block::Initial,
> {
    pub(super) settings: &'a mut conn::Settings,
    pub(super) qpack: &'a mut conn::QpackState,
    pub(super) session: &'a mut conn::SessionState,
    pub(super) queues: &'a mut write::Queues<'d>,
    pub(super) ingress: &'a mut conn::IngressState<
        'd,
        event::Event<'d, Selected<P>, P::Block, event::Token, Id, H>,
    >,
    pub(super) push: marker::PhantomData<fn() -> A>,
}

impl<'d, P: rules::Policy, A: rules::Push, H: sark_http::field::metadata::block::Initial>
    Parts<'_, 'd, P, A, H>
{
    pub(super) fn park(&mut self, id: Id, recv: &mut Recv<'_>) -> Result<(), conn::Error> {
        self.ingress
            .waiters
            .push_ready(id, recv)
            .map_err(conn::Error::Wait)?;
        Ok(())
    }

    pub(super) fn defer(&mut self, id: Id, recv: &mut Recv<'_>) -> Result<(), conn::Error> {
        self.ingress
            .waiters
            .defer(id, recv)
            .map_err(conn::Error::Wait)?;
        Ok(())
    }

    pub(super) fn wake(&mut self) -> Option<Id> {
        let count = self.qpack.qpack_decoder.insert_count();
        self.qpack.blocked.pop_ready(count)
    }

    pub(super) fn cancel_push(&mut self, push_id: varint::VarInt) -> Result<(), conn::Error> {
        let target = self.session.control.ok_or(conn::Error::ControlMissing)?;
        let wire = frame::Control::cancel_push(push_id);
        let prefix = crate::frame::Prefix::try_encode(&wire, frame::Wire::encoded_len(&wire))?;
        self.queues.enqueue(target, prefix)
    }

    pub(super) fn check_goaway(&self, id: u64) -> Result<(), conn::Error> {
        if !H::REQUEST && !Id::new(id).is_some_and(|id| id.kind() == Kind::ClientBidi) {
            return Err(conn::Error::GoAwayId(id));
        }
        if let Some(previous) = self.session.goaway_id
            && id > previous
        {
            return Err(conn::Error::GoAwayOrder {
                previous,
                actual: id,
            });
        }
        Ok(())
    }

    pub(super) fn release(
        &mut self,
        id: Id,
        bytes: usize,
        resume: Resume,
    ) -> Result<(), conn::Error> {
        if bytes == 0 && matches!(resume, Resume::Idle) {
            return Ok(());
        }
        conn::io::ingress::try_credit(&mut self.ingress.receive_credits)?
            .push_back((write::Credit::new(id, resume), bytes));
        Ok(())
    }
}
