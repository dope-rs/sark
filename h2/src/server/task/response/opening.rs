use std::ops;

use dope::{core::{BranchError, driver::route::Identity}, manifold::network::listener::conn::Id};
use o3::buffer::hold;
use sark_core::{
    decode::request,
    duplex, life,
    manifold::{schedule, stream::Boundary, task::app::Runtime},
};
use sark_http::{field::{self, metadata::section::rules}, payload::response::status::Code};

use crate::{
    conn,
    server::{state, task::{self, response::{self, raw, input, Response}}},
    stream,
};

impl<'d, ID: Identity + 'd, R, M, F, P> response::Driver<'_, 'd, ID, R, M, F, P>
where
    R: Runtime<'d, Target = task::Target<'d, ID>>,
    M: state::Transitions<Id<'d, ID>>,
    F: rules::Policy,
    P: crate::server::app::Response<Id<'d, ID>>,
{
    pub(super) fn open(
        &mut self,
        vacant: response::Vacancy<'_, 'd, R::Prepared, R::Duplex, R::Fixed>,
        stream: stream::Key,
        request: input::Request<'d, R::Prepared>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let app = self.router.as_ref().get_ref();
        let input = match request.into_body() {
            request::Body::Open(request) => match duplex::Application::try_open(app, request) {
                Ok((session, body)) => input::Input::open(session, input::Buf::new(body)),
                Err((error, ..)) => return self.reject_open(vacant, stream, error),
            },
            request::Body::Finished(request) => match duplex::Application::try_open(app, request) {
                Ok((session, body)) => input::Input::finished(session, input::Buf::new(body)),
                Err((error, ..)) => return self.reject_open(vacant, stream, error),
            },
        };
        if let Err(error) = self.connection.streams().headers()
            .prepare(stream, field::Response::new(Code::OK, ()), Boundary::More)
        {
            let code = self.error(stream, error);
            drop(input);
            return self.removed(stream, BranchError::Second(code));
        }
        self.connection.hold_duplex(stream);
        let slot = vacant.insert(Response::DuplexHead { input });
        self.resume_open(slot)
    }

    pub(super) fn resume_open(
        &mut self,
        slot: response::Entry<'_, 'd, R::Prepared, R::Duplex, R::Fixed>,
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
                self.removed(stream, BranchError::Second(error))
            }
        }
    }

    fn reject_open(
        &mut self,
        vacant: response::Vacancy<'_, 'd, R::Prepared, R::Duplex, R::Fixed>,
        stream: stream::Key,
        error: duplex::OpenError<R::Error<'d>>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let status = match error {
            duplex::OpenError::InvalidRequest(error) => R::reject(error).status(),
            duplex::OpenError::Length => Code::BAD_REQUEST,
            duplex::OpenError::Unsupported => Code::INTERNAL_SERVER_ERROR,
        };
        self.status::<false>(vacant, stream, status)
    }
}
