use dope_quic::wire::stream::{Id, Kind};
use sark_core::http::field::metadata::{block, section::rules};

use crate::{
    Source,
    conn::{
        self, event,
        io::ingress::{Parts, receive::Recv},
    },
    frame,
};

fn observed<H: block::Initial>(id: Id, kind: u64) -> event::Frame {
    event::Frame {
        stream_id: id.get(),
        kind,
        role: event::Role::for_head::<H>(),
        site: event::Site::Control,
    }
}

pub(super) fn ingest<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    id: Id,
    recv: &mut Recv<'d>,
    released: &mut usize,
) -> Result<(), conn::Error> {
    if recv.buf.is_empty() && !recv.decoder.is_fragment() {
        return Ok(());
    }
    let vacancy = match parts.ingress.events.vacant() {
        Some(slot) if !recv.has_credit() || !parts.ingress.receive_credits.is_full() => slot,
        _ => return parts.park(id, recv),
    };
    let total = recv.buf.len();
    let frame::Read {
        frame,
        consumed,
        fragment,
    } = match recv.decode_frame(total, parts.settings.max_frame_size) {
        Ok(frame) => frame,
        Err(cause) => return recv.frame_error(id, total, cause),
    };
    if parts.settings.peer_settings.is_none() && !matches!(&frame, frame::Decoded::Settings(_)) {
        return Err(conn::Error::MissingSettings(observed::<H>(
            id,
            frame.kind(),
        )));
    }
    match frame {
        frame::Decoded::Settings(settings) => {
            if parts.settings.peer_settings.is_some() {
                return Err(conn::Error::DuplicateSettings(observed::<H>(
                    id,
                    frame::TYPE_SETTINGS.get(),
                )));
            }
            parts.qpack.qpack_encoder.allow(settings.table().get());
            parts.settings.peer_settings = Some(settings.clone());
            parts
                .qpack
                .qpack_encoder
                .set_blocked(settings.blocked().get());
            vacancy.push_back(event::Event::Settings(settings));
        }
        frame::Decoded::CancelPush { push_id } => {
            let push_id = push_id.get();
            parts
                .session
                .check_cancel(push_id, event::Role::for_head::<H>())?;
            vacancy.push_back(event::Event::CancelPush { push_id });
        }
        frame::Decoded::GoAway { id } => {
            let id = id.get();
            if !H::REQUEST && !Id::new(id).is_some_and(|id| id.kind() == Kind::ClientBidi) {
                return Err(conn::Error::GoAwayId(id));
            }
            if let Some(previous) = parts.session.goaway_id
                && id > previous
            {
                return Err(conn::Error::GoAwayOrder {
                    previous,
                    actual: id,
                });
            }
            parts.session.goaway_id = Some(id);
            vacancy.push_back(event::Event::GoAway { id });
        }
        frame::Decoded::MaxPushId { push_id } if H::REQUEST => {
            let push_id = push_id.get();
            if let Some(previous) = parts.session.max_push_id
                && push_id < previous
            {
                return Err(conn::Error::PushIdOrder {
                    previous,
                    actual: push_id,
                });
            }
            parts.session.max_push_id = Some(push_id);
        }
        frame::Decoded::Unknown { .. } => {}
        other => {
            return Err(conn::Error::FrameUnexpected(event::Violation::Receive(
                observed::<H>(id, other.kind()),
            )));
        }
    }
    recv.consume(consumed, released, &mut parts.ingress.budget)?;
    recv.decoder = frame::Decoder::consumed(fragment);
    if !recv.buf.is_empty() {
        parts.park(id, recv)?;
    }
    Ok(())
}
