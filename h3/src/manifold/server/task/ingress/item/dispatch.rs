use dope_quic::{
    conn::{id, stream::resident::Handle},
    stream::{self, release},
    wire::stream::{Direction, Id},
};
use sark_core::{life, manifold::stream::Boundary};
use sark_http::field::metadata::{
    block,
    section::{self, state::Selected},
};

use crate::{
    conn::{
        self,
        event::{self, Event, Origin},
        io::ingress::schedule::{Credit, Status},
    },
    frame::ErrorCode,
    manifold::{
        self,
        flow::Ingress,
        requests::Identity,
        server::{
            self,
            deadline::state::State,
            failure, rotation,
            task::ingress::{head::Head, item::Item},
        },
    },
};

pub(super) fn run<'scope, 'd, R, O, L, E, B, const ID: u8>(
    item: &mut Item<'_, 'scope, 'd, R, O, L, E, B, ID>,
    event: Event<
        'd,
        Selected<R::Plan>,
        <R::Plan as section::Policy>::Block,
        event::Token,
        Id,
        block::Plan,
    >,
    received: Option<&(Handle<'scope>, u32)>,
) where
    R: server::raw::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
{
    let (resident, boundary, attached) = 'resident: {
        let (token, boundary) = match &event {
            Event::Headers { message, .. }
            | Event::Trailers { message, .. }
            | Event::Data { message, .. }
            | Event::PushPromise { message, .. }
            | Event::PushHeaders { message, .. }
            | Event::PushTrailers { message, .. }
            | Event::PushData { message, .. } => (message.stream_id(), message.boundary()),
            Event::Finished { stream_id: id }
            | Event::Reset {
                stream_id: id,
                origin: Origin::Transport,
                ..
            } => (*id, Boundary::End),
            Event::Rejected { stream_id: id, .. }
            | Event::Stopped {
                stream_id: id,
                origin: Origin::Transport,
                ..
            } => (*id, Boundary::More),
            Event::Reset {
                stream_id: id,
                origin: Origin::Wire,
                ..
            } => {
                if Id::new(id.raw()).is_none() {
                    item.failed(conn::Error::Identity { raw: id.raw() }.into());
                }
                return;
            }
            Event::Stopped {
                stream_id: id,
                origin: Origin::Wire,
                ..
            } => {
                let Some(id) = Id::new(id.raw()) else {
                    item.failed(conn::Error::Identity { raw: id.raw() }.into());
                    return;
                };
                if !Status::new(item.state.h3.h3()).rejected(id)
                    && matches!(id.direction(), Direction::Bidi)
                {
                    manifold::close_connection_scoped(item.conn, ErrorCode::Internal);
                }
                return;
            }
            Event::QpackCancelled { stream_id: id } => {
                match item
                    .state
                    .h3
                    .ingress()
                    .cancel(item.conn, *id, item.life, item.handle)
                {
                    Ok(Some(resident)) => break 'resident (resident, Boundary::More, None),
                    Ok(None) => return,
                    Err(error) => {
                        item.failed(error);
                        return;
                    }
                }
            }
            Event::CancelPush { .. } => {
                manifold::close_connection_scoped(item.conn, ErrorCode::Id);
                return;
            }
            Event::Settings(_) | Event::GoAway { .. } => return,
        };
        if let Some((handle, slot)) = received
            && handle.local().key().raw().get() == token.raw()
        {
            break 'resident (*handle, boundary, Some(slot));
        }
        match Ingress::<R::Plan, block::Plan>::identity(item.conn, token) {
            Ok(handle) => (handle, boundary, None),
            Err(error) => {
                drop(event);
                item.failed(error);
                return;
            }
        }
    };
    if let Event::Reset { released, .. } = &event
        && let Err(error) =
            item.state
                .h3
                .ingress()
                .reconcile(item.conn, resident.id(), *released, 0)
    {
        item.failed(error);
        return;
    }
    let slot = match attached {
        Some(slot) => Some(*slot),
        None => match resident.try_slot(item.conn) {
            Ok(slot) => slot,
            Err(error) => {
                drop(event);
                item.fault(error.into(), boundary);
                return;
            }
        },
    };
    let owner = Identity::new(resident.local());
    let mut native = Head {
        h3: &mut item.state.h3,
        deadline: &mut item.state.deadline,
        life: item.life,
        conn: item.conn,
        handle: item.handle,
        now: item.now,
    };
    match event {
        Event::Headers { head, .. } => {
            item.state.requests.begin(
                owner,
                slot,
                boundary,
                head,
                item.app.as_ref().get_ref(),
                &mut item.state.rotation,
                &mut native,
            );
        }
        Event::Trailers { head, .. } => {
            if boundary == Boundary::End {
                server::raw::finish_input(
                    &mut item.state.requests,
                    owner,
                    slot,
                    item.app.as_ref().get_ref(),
                    &mut native,
                );
            } else if item.resolve(owner, slot, boundary).is_none() {
                failure::unbound(item.life, item.conn, owner, slot);
            }
            drop(head);
        }
        Event::Data { data, .. } => {
            Credit::new(native.h3.h3_mut()).delivered(resident.id());
            server::raw::push_input(
                &mut item.state.requests,
                owner,
                slot,
                item.app.as_ref().get_ref(),
                data,
                boundary,
                &mut native,
            );
        }
        Event::Finished { .. } => {
            if item.terminal(resident, owner, slot, boundary).is_break() {
                return;
            }
            server::raw::finish_input(
                &mut item.state.requests,
                owner,
                slot,
                item.app.as_ref().get_ref(),
                &mut Head {
                    h3: &mut item.state.h3,
                    deadline: &mut item.state.deadline,
                    life: item.life,
                    conn: item.conn,
                    handle: item.handle,
                    now: item.now,
                },
            );
        }
        Event::Reset { .. } => {
            if item.terminal(resident, owner, slot, boundary).is_break() {
                return;
            }
            if let Some(id) = item.resolve(owner, slot, Boundary::End) {
                item.state.requests.retire(
                    id,
                    item.app.as_mut(),
                    life::Outcome::Cancelled,
                    &mut Head {
                        h3: &mut item.state.h3,
                        deadline: &mut item.state.deadline,
                        life: item.life,
                        conn: item.conn,
                        handle: item.handle,
                        now: item.now,
                    },
                );
            }
        }
        Event::Rejected { error, .. } => item.rejected(resident, owner, slot, error),
        Event::Stopped { .. } | Event::QpackCancelled { .. } => {
            if item.terminal(resident, owner, slot, boundary).is_continue() {
                item.stopped(resident, owner, slot);
            }
        }
        _ => {
            drop(event);
            manifold::close_connection_scoped(item.conn, ErrorCode::FrameUnexpected);
        }
    }
}
