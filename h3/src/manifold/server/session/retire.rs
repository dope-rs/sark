use std::ops::ControlFlow;

use conn::{scope, stream::resident::Bound};
use dope::core::driver::schedule::clock;
use dope_quic::{
    conn,
    conn::id,
    errors,
    stream::{self, release},
    wire::stream::Id,
};
use sark_core::{
    deadline::timeline,
    life::{self, exchange},
};
use sark_http::field::metadata::{block, section::rules};

use crate::{
    conn::io::ingress::schedule,
    frame, manifold,
    manifold::{
        owners::Projection,
        requests,
        server::{
            self,
            deadline::{self, State},
            failure,
            task::ingress::head,
        },
    },
};

pub(in crate::manifold) fn removed<'d, P, E, const ID: u8, R>(
    h3: &mut manifold::Session<'d, P, block::Plan>,
    deadline: &mut E,
    now: clock::Moment<'d>,
    quic: &mut scope::Access<'_, 'd, ID, R>,
    id: requests::Id,
    discard: bool,
) -> Result<(), frame::ErrorCode>
where
    P: rules::Policy,
    E: State<'d>,
    R: stream::Recv,
{
    retained(deadline, id, now)?;
    slot(h3, quic, id, discard)
}

pub(in crate::manifold) fn retained<'d, E: State<'d>>(
    deadline: &mut E,
    id: requests::Id,
    now: clock::Moment<'d>,
) -> Result<(), frame::ErrorCode> {
    deadline
        .transition(id, timeline::Transition::Retired, now)
        .map_err(deadline::Error::code)
}

pub(super) fn slot<'d, P: rules::Policy, const ID: u8, R>(
    h3: &mut manifold::Session<'d, P, block::Plan>,
    quic: &mut scope::Access<'_, 'd, ID, R>,
    id: requests::Id,
    discard: bool,
) -> Result<(), frame::ErrorCode>
where
    R: stream::Recv,
{
    let resident = h3.bind(quic, id.local()).map_err(|error| error.code())?;
    if discard {
        let eof = quic
            .registry()
            .try_recv_eof(resident)
            .map_err(|error| manifold::Error::from(error).code())?;
        h3.ingress()
            .reject(quic, id.stream_id())
            .map_err(|error| error.code())?;
        if !eof {
            let code = errors::Code::from_u16(frame::ErrorCode::RequestCancelled.wire_code());
            quic.sender()
                .try_stop(resident, code)
                .map_err(|error| manifold::Error::from(error).code())?;
        }
    }
    let rejected = schedule::Status::new(h3.h3()).is_rejected(id.stream_id());
    let bound = Bound::try_new(quic, resident, id.slot())
        .map_err(|error| manifold::Error::from(error).code())?;
    if rejected {
        bound.unbind();
    } else {
        bound.retire();
    }
    Ok(())
}

pub(in crate::manifold) fn duplex<'d, A, E, const ID: u8, O, R>(
    native: &mut head::Head<'_, '_, 'd, A, O, E, R, ID>,
    id: requests::Id,
    result: Result<(), frame::ErrorCode>,
) -> ControlFlow<()>
where
    A: server::raw::Application<'d, ID>,
    E: State<'d>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: release::Mode,
    R: stream::Retain<'d>,
{
    let h3 = &mut *native.h3;
    let quic = &mut *native.conn;
    let sink = &mut *native.life;
    let handle = native.handle;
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
            match quic.registry().try_recv_eof(resident) {
                Ok(true) => break 'close Ok(()),
                Ok(false) => {}
                Err(error) => break 'close Err(error.into()),
            }
        }
        let code = match result {
            Ok(()) => frame::ErrorCode::RequestCancelled,
            Err(code) => code,
        };
        let app = errors::Code::from_u16(code.wire_code());
        if let Err(error) = quic.sender().try_stop(resident, app) {
            break 'close Err(error.into());
        }
        if result.is_err() {
            Projection::new(sink, handle).reset_bound(quic, resident, code);
        }
        Ok(())
    };
    let outcome = if result.is_ok() {
        life::Outcome::Completed
    } else {
        life::Outcome::Rejected
    };
    let retired = removed(h3, native.deadline, native.now, quic, id, false);
    exchange::Id::new(handle, stream).retire(sink, outcome);
    if let Err(error) = closed {
        manifold::close_connection_scoped(quic, error.code());
    }
    if let Err(code) = retired {
        manifold::close_connection_scoped(quic, code);
    }
    if result.is_ok() && !quic.view().output().lifecycle.state.is_closing() {
        ControlFlow::Continue(())
    } else {
        ControlFlow::Break(())
    }
}
