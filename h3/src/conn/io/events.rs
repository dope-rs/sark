use dope_quic::wire::stream::Id;
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::{block, section::rules};

use crate::{
    conn,
    conn::{
        event,
        io::{Resume, Step, ingress::schedule, write::budget},
        output,
    },
    frame::Prefix,
};

#[repr(transparent)]
pub struct Events<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial> {
    conn: &'a mut conn::Connection<'d, P, A, H>,
}

impl<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial> Events<'a, 'd, P, A, H> {
    pub(in crate::conn) const fn new(conn: &'a mut conn::Connection<'d, P, A, H>) -> Self {
        Self { conn }
    }
}

impl<'d, P, A, H> Events<'_, 'd, P, A, H>
where
    P: rules::Policy,
    A: rules::Push,
    H: block::Initial,
{
    pub fn poll_token(self) -> Result<Step<event::Event<'d, event::Token, P, H>>, conn::Error> {
        let conn = self.conn;
        if let Some(event) = Events::new(conn).pop()? {
            return Ok(Step::Item(event));
        }
        let progress = schedule::Schedule::new(conn).step()?;
        if let Some(event) = Events::new(conn).pop()? {
            Ok(Step::Item(event))
        } else if matches!(progress, schedule::Progress::Moved)
            || schedule::Status::new(conn).has_work()
        {
            Ok(Step::More)
        } else {
            Ok(Step::Idle)
        }
    }

    pub(crate) fn claim_cancel(self, stream: Id) -> Option<event::Cancellation> {
        let ingress = &mut self.conn.ingress;
        if ingress.cancellations == 0 {
            return None;
        }
        (&mut ingress.events)
            .into_iter()
            .find_map(|event| match event {
                event::Event::QpackCancelled { cancel } if cancel.stream() == stream => {
                    Some(cancel.claim())
                }
                _ => None,
            })
    }

    fn pop(self) -> Result<Option<event::Event<'d, event::Token, P, H>>, conn::Error> {
        let conn = self.conn;
        let Some(front) = conn.ingress.events.front_entry() else {
            return Ok(None);
        };
        if matches!(conn.ingress.data_credit, conn::CreditMode::Open) {
            let bytes = match front.get() {
                event::Event::Data { data, .. } | event::Event::PushData { data, .. } => {
                    data.as_ref().map_or(0, |data| data.len().get())
                }
                _ => 0,
            };
            conn.ingress.budget.release(bytes)?;
        }
        let event = front.remove();
        if matches!(event, event::Event::QpackCancelled { .. }) {
            conn.ingress.cancellations -= 1;
        }
        Ok(Some(event))
    }

    pub fn poll_write(self) -> Result<Option<output::Write<'d>>, conn::Error> {
        let conn = self.conn;
        conn.publish()?;
        if let Some(target) = conn.session.qpack_decoder
            && !conn.qpack.feedback.is_empty()
        {
            let bytes = conn.qpack.feedback.bytes();
            conn.queues.write_budget.release(
                budget::WriteClass::Critical,
                output::WriteCharge::new(bytes.len(), 0),
            );
            conn.qpack.feedback.clear();
            let write =
                output::Write::single(target.identity(), Prefix::Inline(bytes), Boundary::More);
            Self::new(conn).resume()?;
            return Ok(Some(write));
        }
        Ok(conn.queues.front().map(|front| front.into_output()))
    }

    pub fn poll_credit(self) -> Result<Option<(Id, usize, Resume)>, conn::Error> {
        let conn = self.conn;
        Events::new(conn).resume()?;
        Ok(conn
            .ingress
            .receive_credits
            .pop_front()
            .map(|(credit, bytes)| (credit.id(), bytes, credit.resume())))
    }

    pub(crate) fn resume(self) -> Result<(), conn::Error> {
        schedule::Schedule::new(self.conn).step()?;
        Ok(())
    }
}

const _: () = assert!(
    size_of::<Events<'static, 'static, rules::RetainRaw, rules::RejectPush, block::Response>>()
        == size_of::<usize>()
);
