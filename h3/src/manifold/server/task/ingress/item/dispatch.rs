use dope_quic::{
    conn::stream::resident::Handle,
    stream,
    wire::stream::{Direction, Id},
};
use sark_core::http::field::metadata::block;
use sark_core::{
    life,
    manifold::{stream::Boundary, task::app::Spec},
};

use crate::{
    conn::{
        self,
        event::{Event, Origin},
        io::{
            Step,
            ingress::schedule::{Credit, Status},
        },
    },
    frame::ErrorCode,
    manifold::{
        self,
        flow::Ingress,
        requests::Identity,
        server::{
            failure,
            lane::Plan,
            rotation, run,
            task::ingress::{head, item::Item},
        },
    },
};

pub(super) fn run<'scope, 'd, X, L, const ID: u8>(
    item: &mut Item<'_, 'scope, 'd, X, L, ID>,
    received: Option<&Handle<'scope>>,
) -> Result<(), manifold::Error>
where
    X: Plan<'d, ID>,
    L: rotation::Policy<'d>,
    X::Recv: stream::Retain<'d>,
{
    let mut native = head::bind::<X, ID, _>(
        &mut item.state.h3,
        &item.state.clock,
        item.life,
        item.conn,
        item.handle,
        item.now,
    );
    let mut held = match native.h3.ingress().poll(native.conn)? {
        Step::Item(held) => held,
        Step::More | Step::Idle => return Ok(()),
    };
    let event = &*held.get_mut();
    let token = match event {
        Event::Reset {
            stream_id: id,
            origin: Origin::Wire,
            ..
        }
        | Event::Stopped {
            stream_id: id,
            origin: Origin::Wire,
            ..
        } => {
            let id = Id::new(id.raw()).ok_or(conn::Error::Identity { raw: id.raw() })?;
            if matches!(event, Event::Stopped { .. }) && id.direction() == Direction::Bidi {
                drop(held);
                if !Status::new(native.h3.h3()).is_rejected(id) {
                    native.close(ErrorCode::Internal);
                }
            }
            return Ok(());
        }
        Event::QpackCancelled { cancel } => {
            let cancel = *cancel;
            drop(held);
            if let Some(resident) =
                native
                    .h3
                    .ingress()
                    .cancel(native.conn, cancel, native.life, native.handle)?
            {
                item.stopped(resident, Identity::new(resident.local()), Some(cancel));
            }
            return Ok(());
        }
        Event::CancelPush { .. } => {
            drop(held);
            native.close(ErrorCode::Id);
            return Ok(());
        }
        other => match other.stream_id() {
            Some(token) => token,
            None => return Ok(()),
        },
    };
    let resident = match received {
        Some(handle) if handle.local().key().raw().get() == token.raw() => *handle,
        _ => Ingress::<<X::App as Spec<'d>>::Plan, block::Plan>::identity(native.conn, token)?,
    };
    let owner = Identity::new(resident.local());
    let requests = &mut item.state.requests;
    let app = item.app.as_ref().get_ref();
    match held.into_inner() {
        Event::Headers { head, message } => {
            requests.begin(
                owner,
                message.boundary(),
                head,
                app,
                &mut item.state.rotation,
                &mut native,
            );
        }
        Event::Trailers { head, message } => {
            if message.boundary() == Boundary::End {
                run::finish_input(requests, owner, None, app, &mut native);
            } else if requests
                .account
                .enter(|entries, _ledger| entries.resolve(owner, false).is_none())
            {
                failure::unbound(native.life, native.conn, owner);
            }
            drop(head);
        }
        Event::Data { data, message } => {
            Credit::new(native.h3.h3_mut()).delivered(resident.id());
            run::push_input(requests, owner, app, data, message.boundary(), &mut native);
        }
        Event::Finished { .. } => {
            run::finish_input(requests, owner, Some(resident), app, &mut native)
        }
        Event::Reset { released, .. } => {
            native
                .h3
                .ingress()
                .reconcile(native.conn, resident.id(), released, 0)?;
            requests.account.enter(|entries, mut ledger| {
                let Some((selected, _)) = entries.resolve(owner, true) else {
                    return failure::release(native.conn, resident);
                };
                run::Book::retire(
                    selected,
                    &mut ledger,
                    item.app.as_mut(),
                    life::Outcome::Cancelled,
                    &mut native,
                );
            });
        }
        Event::Rejected { error, .. } => item.rejected(resident, owner, error),
        Event::Stopped { .. } => item.stopped(resident, owner, None),
        other => {
            drop(other);
            native.close(ErrorCode::FrameUnexpected);
        }
    }
    Ok(())
}
