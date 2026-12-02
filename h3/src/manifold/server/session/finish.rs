use conn::scope;
use dope::core::driver::schedule::clock;
use dope_quic::{
    conn,
    conn::{id, stream::resident::Handle},
    stream,
    wire::stream::Id,
};
use o3::depot::arena::hash::errors::Create;
use requests::entries;
use sark_core::{deadline::timeline, life};
use sark_http::field::metadata::section::rules;

use crate::{
    frame, manifold,
    manifold::{
        Phase, requests,
        server::{self, deadline::state::State, rotation, session::retire::Retire},
    },
};

pub(in crate::manifold::server) fn release<
    'd,
    A,
    L,
    E,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
    R,
>(
    state: &mut server::Session<'d, A, ID, L, E, M>,
    quic: &mut scope::Access<'_, 'd, ID, R>,
    id: requests::Id,
    now: clock::Moment<'d>,
) -> Result<(), Retire>
where
    A: server::Application<'d, ID>,
    L: rotation::Policy<'d>,
    E: State<'d>,
    R: stream::Recv,
{
    retained(&mut state.deadline, id, now)?;
    if state.requests.request_phase(id) == Phase::Missing {
        retire_slot(&mut state.h3, quic, id, false)?;
    }
    Ok(())
}

pub(in crate::manifold) fn removed<'d, P, E, const ID: u8, R>(
    h3: &mut manifold::Session<'d, P, sark_http::field::metadata::block::Plan>,
    deadline: &mut E,
    now: clock::Moment<'d>,
    quic: &mut scope::Access<'_, 'd, ID, R>,
    id: requests::Id,
    discard_input: bool,
) -> Result<(), Retire>
where
    P: rules::Policy,
    E: State<'d>,
    R: stream::Recv,
{
    retained(deadline, id, now)?;
    retire_slot(h3, quic, id, discard_input)
}

pub(in crate::manifold) fn retained<'d, E: State<'d>>(
    deadline: &mut E,
    id: requests::Id,
    now: clock::Moment<'d>,
) -> Result<(), Retire> {
    E::transition(deadline, id, timeline::Transition::Retired, now).map_err(Retire::Schedule)
}

fn retire_slot<'d, P: rules::Policy, const ID: u8, R>(
    h3: &mut manifold::Session<'d, P, sark_http::field::metadata::block::Plan>,
    quic: &mut scope::Access<'_, 'd, ID, R>,
    id: requests::Id,
    discard_input: bool,
) -> Result<(), Retire>
where
    R: stream::Recv,
{
    let resident = h3.bind(quic, id.local()).map_err(Retire::Target)?;
    if discard_input {
        let eof = quic
            .try_recv_eof(resident)
            .map_err(|error| Retire::Target(error.into()))?;
        h3.ingress()
            .reject(quic, id.stream_id())
            .map_err(Retire::Target)?;
        if !eof {
            let code =
                dope_quic::errors::Code::from_u16(frame::ErrorCode::RequestCancelled.wire_code());
            quic.try_stop(resident, code)
                .map_err(|error| Retire::Target(error.into()))?;
        }
    }
    let rejected =
        crate::conn::io::ingress::schedule::Status::new(h3.h3()).rejected(id.stream_id());
    let result = if rejected {
        quic.try_unbind(resident, id.slot())
    } else {
        quic.try_retire(resident, id.slot())
    };
    result.map_err(|error| Retire::Target(error.into()))
}

pub(in crate::manifold::server) fn reject_new<'d, 'scope, A, L, E, const ID: u8, O, R>(
    state: &mut server::Session<'d, A, ID, L, E, O::Retention>,
    life: &mut O,
    quic: &mut scope::Access<'scope, 'd, ID, R>,
    handle: id::Handle<id::Driver<'d>, ID>,
    resident: Handle<'scope>,
    failure: Create<entries::Tag>,
) where
    A: server::Application<'d, ID>,
    L: rotation::Policy<'d>,
    E: State<'d>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
    O::Retention: dope_quic::stream::release::Mode,
    R: stream::Recv,
{
    let code = match failure {
        Create::Full { .. } => frame::ErrorCode::ExcessiveLoad,
        Create::Occupied { .. } => {
            manifold::close_connection_scoped(quic, frame::ErrorCode::Internal);
            return;
        }
    };
    state.reject_fresh(life, quic, handle, resident, code);
}

pub(in crate::manifold) fn duplex<'d, P, E, const ID: u8, O, R>(
    result: Result<(), frame::ErrorCode>,
    h3: &mut manifold::Session<'d, P, sark_http::field::metadata::block::Plan>,
    deadline: &mut E,
    sink: &mut O,
    quic: &mut scope::Access<'_, 'd, ID, R>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
    id: requests::Id,
) -> bool
where
    P: rules::Policy,
    E: State<'d>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    R: stream::Retain<'d>,
{
    let stream = id.stream_id();
    let closed: Result<(), manifold::Error> = 'close: {
        if let Err(error) = h3.ingress().reject(quic, stream) {
            break 'close Err(error);
        }
        let resident = match h3.bind(quic, id.local()) {
            Ok(resident) => resident,
            Err(error) => break 'close Err(error),
        };
        if result.is_ok() {
            match quic.try_recv_eof(resident) {
                Ok(true) => break 'close Ok(()),
                Ok(false) => {}
                Err(error) => break 'close Err(error.into()),
            }
        }
        let code = match result {
            Ok(()) => frame::ErrorCode::RequestCancelled,
            Err(code) => code,
        };
        let app = dope_quic::errors::Code::from_u16(code.wire_code());
        if let Err(error) = quic.try_stop(resident, app) {
            break 'close Err(error.into());
        }
        if result.is_err() {
            crate::manifold::owners::Projection::new(sink, handle)
                .reset_bound(quic, resident, code);
        }
        Ok(())
    };
    let outcome = if result.is_ok() {
        life::Outcome::Completed
    } else {
        life::Outcome::Rejected
    };
    let retired = removed(h3, deadline, now, quic, id, false);
    life::exchange::Id::new(handle, stream).retire(sink, outcome);
    if let Err(error) = closed {
        manifold::close_connection_scoped(quic, error.code());
    }
    if let Err(error) = retired {
        manifold::close_connection_scoped(quic, error.code());
    }
    result.is_ok() && !quic.view().is_closing()
}
