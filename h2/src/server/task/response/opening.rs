use std::{ops, pin};

use dope::{core::{BranchError, driver::route::Identity}, manifold::network::listener::conn::Id};
use o3::buffer::hold;
use sark_core::{
    life,
    manifold::{schedule, stream::Boundary},
};
use sark_http::{field::{self, metadata::section::rules}, payload::response::status::Code};

use crate::{
    conn,
    server::{state, task::{self, response::{self, raw, input, Response}}},
    stream,
};

impl<'d, ID: Identity + 'd, R, M, F, P> response::Driver<'_, 'd, ID, R, M, F, P>
where
    R: task::Application<'d, ID>,
    M: state::Transitions<Id<'d, ID>>,
    F: rules::Policy,
    P: crate::server::app::Response<Id<'d, ID>>,
{
    pub fn open<const FINISHED: bool>(
        &mut self,
        mut router: pin::Pin<&mut R>,
        vacant: response::Vacancy<'_, 'd, R::Duplex, R::Fixed>,
        stream: stream::Key,
        session: R::Duplex,
        body: o3::buffer::segments::Source<'d>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let body = input::Buf::new(body);
        let input = if FINISHED {
            input::Input::finished(session, body)
        } else {
            input::Input::open(session, body)
        };
        if let Err(error) = self.connection.streams().headers()
            .prepare(stream, field::Response::new(Code::OK, ()), Boundary::More)
        {
            let code = self.error(stream, error);
            drop(input);
            return self.removed(router.as_mut(), stream, BranchError::Second(code));
        }
        self.connection.hold_duplex(stream);
        let slot = vacant.insert(Response::DuplexHead { input });
        self.resume_open(router.as_mut(), slot)
    }

    pub(super) fn resume_open(
        &mut self,
        mut router: pin::Pin<&mut R>,
        slot: response::Entry<'_, 'd, R::Duplex, R::Fixed>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let stream = slot.key();
        match self.connection.streams().headers().try_commit(stream) {
            Ok(ops::ControlFlow::Break(_)) =>
                schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(slot),
            Ok(ops::ControlFlow::Continue(())) => {
                if M::ENABLED || M::EXCHANGE_DEADLINES {
                    self.mode.observe(life::Event::ResponseCommitted {
                        exchange: task::identify(self.connection_id, stream),
                        body_bytes: 0,
                        charge: hold::Charge::default(),
                        linked: hold::Charge::default(),
                    });
                }
                // The committed input is consumed once into the same reserved slot.
                let slot = unsafe { raw::duplex(slot) };
                schedule::ControlTurn::progress(schedule::WorkClass::Data).apply(slot)
            }
            Err(error) => {
                slot.discard();
                self.connection.release_duplex(stream);
                let error = self.error(stream, error);
                self.removed(router.as_mut(), stream, BranchError::Second(error))
            }
        }
    }

}
