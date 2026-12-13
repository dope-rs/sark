use std::ops::ControlFlow;

use conn::{scope, stream::resident::Release};
use dope_quic::{conn, errors, stream};
use sark_core::http::field::metadata::{block, section::rules};
use sark_core::life::{self, exchange};

use crate::{
    conn::io::ingress::schedule,
    frame, manifold,
    manifold::{
        owners::Projection,
        requests,
        server::{lane::Plan, task::ingress::head},
    },
};

pub(in crate::manifold::server) fn slot<'d, P: rules::Policy, const ID: u8, R>(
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
    if schedule::Status::new(h3.h3()).is_rejected(id.stream_id()) {
        return Ok(());
    }
    match resident.try_release(quic) {
        Ok(Release::Unbound | Release::Bound(_)) => Ok(()),
        Ok(Release::Vacant) => Err(frame::ErrorCode::Internal),
        Err(stale) => Err(manifold::Error::from(stale).code()),
    }
}

pub(in crate::manifold) fn duplex<'d, X: Plan<'d, ID>, const ID: u8>(
    native: &mut head::Head<'_, '_, 'd, X, ID>,
    id: requests::Id,
    result: Result<(), frame::ErrorCode>,
) -> ControlFlow<()>
where
    X::Recv: stream::Retain<'d>,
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
    let retired = slot(h3, quic, id, false);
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
