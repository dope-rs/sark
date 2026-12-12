use core::{mem::MaybeUninit, ops::ControlFlow};

use crate::block::Initial;
use o3::buffer::{self, resident, storage, write::consume::Consume as _};
use sark_core::life::session;
use sark_http::field::metadata::section::rules;

use crate::{
    Endpoint, conn,
    conn::{
        event,
        ingress::{events, header, headers, input, input::Refill},
        machine::ops::state,
        outputs, registry,
        registry::history,
    },
    frame,
};

use crate::conn::machine::decoder::{
    complete::{self, Outcome},
    fresh,
};

pub(super) fn run<'a, 'd, R, F, C, A, E>(
    input: &mut input::FrameInput<'d, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    event: super::Slot<'a, 'd, R, F, E>,
    mut head: headers::Pending,
    source: &mut impl Iterator<Item = C>,
) -> super::Progress<'a, 'd, R, F, E>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    let max = state.local.max_frame_size;
    let stream = head.stream_id;
    let id = stream.get();
    let kind = head.kind;
    let total = 'input: loop {
        if input.bytes.is_empty() {
            let owner = match source.next() {
                Some(owner) => owner,
                None => return Ok(ControlFlow::Break(event)),
            };
            if let Some(count) = headers.feed_direct::<A>(head, max, owner.as_ref())? {
                head.continuations = count;
                continue 'input;
            }
            input.push(owner).map_err(input::Full::reject)?;
        }
        let mut offset = 0usize;
        let mut bytes = buffer::raw::Chunks::chunks(&input.bytes);
        loop {
            let mut scratch = MaybeUninit::uninit();
            let wire = match bytes.try_read(&mut scratch) {
                Ok(wire) => wire,
                Err(bounds) if bounds.offset <= usize::MAX - frame::HEADER_LEN => break,
                Err(bounds) => return Err(conn::Error::Input(bounds)),
            };
            let (header, size) = input::continuation(wire, max)?;
            let end = offset.checked_add(size).ok_or(conn::Error::InputRange {
                offset,
                need: size,
                have: input.bytes.len(),
            })?;
            let len = header.length.into_usize();
            let parts = buffer::raw::Scatter::take_bytes(&mut bytes, len);
            if parts.len() != len {
                break;
            }
            let chain = header::continuation(header, stream).map_err(conn::Error::Continuation)?;
            let count = head.continuations.next()?;
            let Some(chain) = chain else {
                break 'input end;
            };
            headers.feed_parts::<A>(len, parts.map(|part| part.bytes()), Some(count))?;
            head.continuations = count;
            if matches!(chain, frame::Block::End) {
                break 'input end;
            }
            offset = end;
        }
        input
            .bytes
            .try_consume(offset)
            .map_err(conn::Error::Consume)?;
        if matches!(input.refill(source)?, Refill::Exhausted) {
            return Ok(ControlFlow::Break(event));
        }
    };

    let state::State {
        active_streams: active,
        stream_history: past,
        ..
    } = &mut *state;
    if let headers::Kind::Headers {
        action: headers::Action::Reset(error),
        ..
    } = kind
    {
        headers.finish_drop()?;
        input
            .bytes
            .try_consume(total)
            .map_err(conn::Error::Consume)?;
        let entry = match registry::raw::Transition::find(
            &mut active.store,
            past,
            stream,
        ) {
            Ok(entry) => entry,
            Err(_) => {
                return egress
                    .outbound
                    .reset(id, error)
                    .map(|()| ControlFlow::Continue(()));
            }
        };
        let key = entry.key();
        let notify = events::Reset::new(event, None);
        entry.reset(
            error,
            &mut active.pending_reset,
            &mut active.reset_count,
            matches!(Endpoint::of::<R>(), Endpoint::Server),
        );
        return state
            .finish_reset(egress, key, error, Some(notify))
            .map(|()| ControlFlow::Continue(()));
    }
    let ready = headers.finish()?;
    input
        .bytes
        .try_consume(total)
        .map_err(conn::Error::Consume)?;
    match kind {
        headers::Kind::Headers { boundary, .. } => {
            let done = match registry::raw::Transition::find(
                &mut active.store,
                past,
                stream,
            ) {
                Ok(entry) => complete::complete::<R, F, E>(
                    entry,
                    ready,
                    event,
                    boundary,
                    matches!(Endpoint::of::<R>(), Endpoint::Server),
                    &mut active.pending_reset,
                    &mut active.reset_count,
                )?,
                Err(past) => {
                    drop(ready);
                    return match past {
                        history::Past::Closed => Ok(ControlFlow::Continue(())),
                        history::Past::Idle => Err(conn::Error::Protocol(conn::Protocol::Idle(id))),
                    };
                }
            };
            match done {
                Outcome::Done => Ok(()),
                Outcome::Reset(key, error, notify) => {
                    state.finish_reset(egress, key, error, notify)
                }
            }
        }
        headers::Kind::PushPromise {
            promised: push,
            associated: assoc,
        } => fresh::commit_push::<R, F, E>(
            stream,
            push,
            assoc,
            &mut egress.outbound,
            state,
            ready,
            event,
        ),
    }
    .map(|()| ControlFlow::Continue(()))
}
