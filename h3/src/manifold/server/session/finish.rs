use conn::scope;
use dope::core::driver::schedule::clock;
use dope_quic::{
    conn,
    conn::{id, stream::resident::Handle},
    stream,
    wire::stream::Id,
};
use o3::{buffer::resident, depot::arena::hash::errors::Create};
use requests::entries;
use sark_core::{deadline::timeline, life, manifold::task::app};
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
    const RECONCILE: bool,
>(
    state: &mut server::Session<'d, A, L, E, M>,
    quic: &mut scope::Access<'_, ID, R, RECONCILE, resident::Shared<'d>>,
    id: requests::Id,
    now: clock::Moment<'d>,
) -> Result<(), Retire>
where
    A: app::Runtime<'d>,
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

pub(in crate::manifold) fn removed<'d, P, E, const ID: u8, R, const RECONCILE: bool>(
    h3: &mut manifold::Session<'d, P>,
    deadline: &mut E,
    now: clock::Moment<'d>,
    quic: &mut scope::Access<'_, ID, R, RECONCILE, resident::Shared<'d>>,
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

fn retire_slot<'d, P: rules::Policy, const ID: u8, R, const RECONCILE: bool>(
    h3: &mut manifold::Session<'d, P>,
    quic: &mut scope::Access<'_, ID, R, RECONCILE, resident::Shared<'d>>,
    id: requests::Id,
    discard_input: bool,
) -> Result<(), Retire>
where
    R: stream::Recv,
{
    let resident = h3.bind(quic, id.local()).map_err(Retire::Target)?;
    if discard_input {
        let eof = quic
            .streams()
            .try_recv_eof(resident)
            .map_err(|error| Retire::Target(error.into()))?;
        h3.ingress()
            .reject(quic, id.stream_id())
            .map_err(Retire::Target)?;
        if !eof {
            let code =
                dope_quic::errors::Code::from_u16(frame::ErrorCode::RequestCancelled.wire_code());
            quic.streams()
                .try_stop(resident, code)
                .map_err(|error| Retire::Target(error.into()))?;
        }
    }
    let rejected =
        crate::conn::io::ingress::schedule::Status::new(h3.h3()).rejected(id.stream_id());
    let mut streams = quic.streams();
    let mut binding = streams.binding();
    let result = if rejected {
        binding.try_unbind(resident, id.slot())
    } else {
        binding.try_retire(resident, id.slot())
    };
    result.map_err(|error| Retire::Target(error.into()))
}

pub(in crate::manifold::server) fn reject_new<
    'd,
    'scope,
    A,
    L,
    E,
    const ID: u8,
    O,
    R,
    const RECONCILE: bool,
>(
    state: &mut server::Session<'d, A, L, E, O::Retention>,
    life: &mut O,
    quic: &mut scope::Access<'scope, ID, R, RECONCILE, resident::Shared<'d>>,
    handle: id::Handle<id::Driver<'d>, ID>,
    resident: Handle<'scope>,
    failure: Create<entries::Tag>,
) where
    A: app::Runtime<'d>,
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
