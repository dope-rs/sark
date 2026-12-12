use dope_quic::{
    conn::stream::resident::Handle,
    stream,
    wire::stream::{Direction, Id},
};
use sark_core::{
    life,
    manifold::{stream::Boundary, task::app::Spec},
};
use sark_http::field::metadata::block;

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
            self, failure,
            lane::Plan,
            rotation,
            task::ingress::{head::Head, item::Item},
        },
    },
};

pub(super) fn run<'scope, 'd, X, L, const ID: u8>(
    item: &mut Item<'_, 'scope, 'd, X, L, ID>,
    event: Event<'d, event::Token, <X::App as Spec<'d>>::Plan, block::Plan>,
    received: Option<&Handle<'scope>>,
) where
    X: Plan<'d, ID>,
    L: rotation::Policy<'d>,
    X::Recv: stream::Retain<'d>,
{
    let (resident, boundary) = 'resident: {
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
                if !Status::new(item.state.h3.h3()).is_rejected(id)
                    && matches!(id.direction(), Direction::Bidi)
                {
                    manifold::close_connection_scoped(item.conn, ErrorCode::Internal);
                }
                return;
            }
            Event::QpackCancelled { cancel } => {
                match item
                    .state
                    .h3
                    .ingress()
                    .cancel(item.conn, *cancel, item.life, item.handle)
                {
                    Ok(Some(resident)) => break 'resident (resident, Boundary::More),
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
        if let Some(handle) = received
            && handle.local().key().raw().get() == token.raw()
        {
            break 'resident (*handle, boundary);
        }
        match Ingress::<<X::App as Spec<'d>>::Plan, block::Plan>::identity(item.conn, token) {
            Ok(handle) => (handle, boundary),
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
    let owner = Identity::new(resident.local());
    let mut native = Head::<X, ID> {
        h3: &mut item.state.h3,
        deadline: &mut item.state.deadline,
        clock: &item.state.clock,
        life: item.life,
        conn: item.conn,
        handle: item.handle,
        now: item.now,
    };
    match event {
        Event::Headers { head, .. } => {
            item.state.requests.begin(
                owner,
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
                    item.app.as_ref().get_ref(),
                    &mut native,
                );
            } else if item.resolve(owner, boundary).is_none() {
                failure::unbound(item.life, item.conn, owner);
            }
            drop(head);
        }
        Event::Data { data, .. } => {
            Credit::new(native.h3.h3_mut()).delivered(resident.id());
            server::raw::push_input(
                &mut item.state.requests,
                owner,
                item.app.as_ref().get_ref(),
                data,
                boundary,
                &mut native,
            );
        }
        Event::Finished { .. } => {
            if item.terminal(resident, owner, boundary).is_break() {
                return;
            }
            server::raw::finish_input(
                &mut item.state.requests,
                owner,
                item.app.as_ref().get_ref(),
                &mut Head::<X, ID> {
                    h3: &mut item.state.h3,
                    deadline: &mut item.state.deadline,
                    clock: &item.state.clock,
                    life: item.life,
                    conn: item.conn,
                    handle: item.handle,
                    now: item.now,
                },
            );
        }
        Event::Reset { .. } => {
            if item.terminal(resident, owner, boundary).is_break() {
                return;
            }
            if let Some(id) = item.resolve(owner, Boundary::End) {
                item.state.requests.retire(
                    id,
                    item.app.as_mut(),
                    life::Outcome::Cancelled,
                    &mut Head::<X, ID> {
                        h3: &mut item.state.h3,
                        deadline: &mut item.state.deadline,
                        clock: &item.state.clock,
                        life: item.life,
                        conn: item.conn,
                        handle: item.handle,
                        now: item.now,
                    },
                );
            }
        }
        Event::Rejected { error, .. } => item.rejected(resident, owner, error),
        Event::Stopped { .. } => item.stopped(resident, owner, boundary, None),
        Event::QpackCancelled { cancel } => item.stopped(resident, owner, boundary, Some(cancel)),
        _ => {
            drop(event);
            manifold::close_connection_scoped(item.conn, ErrorCode::FrameUnexpected);
        }
    }
}
