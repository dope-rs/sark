use core::{ops, ops::ControlFlow};
use o3::mem;

use o3::buffer::{resident, storage, write::consume::Consume as _};
use sark_core::life::session;
use sark_http::field::metadata::section::{rules, state::Selected};

use crate::{
    Endpoint, conn,
    conn::{
        event,
        ingress::{events, headers, input, input::Refill},
        machine::ops::state,
        outputs, registry,
        registry::history,
    },
    frame::{self, layout, numbers},
    stream,
};

use crate::conn::machine::decoder::{
    complete::{self, Outcome},
    fresh,
};

pub(super) enum Feed<T> {
    Consumed,
    Pending(T),
}

enum Read {
    Refill(usize),
    Complete {
        range: ops::Range<usize>,
        total: usize,
        count: headers::Continuation,
    },
}

pub(super) fn try_feed<'d, R, F, C, A, T: AsRef<[u8]>>(
    input: &input::FrameInput<'d, C>,
    headers: &mut headers::Blocks<F, R>,
    max: numbers::Limit,
    source: T,
) -> Result<Feed<T>, conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
{
    let bytes = source.as_ref();
    if headers.pending().is_none() || !input.bytes.is_empty() {
        return Ok(Feed::Pending(source));
    }
    let Some((head, part)) = bytes.split_first_chunk::<{ frame::HEADER_LEN }>() else {
        return Ok(Feed::Pending(source));
    };
    let header = layout::Header::read(head)
        .map_err(|error| conn::Error::Continuation(conn::Continuation::Type(error.actual)))?;
    let total = input::frame_len(header.kind as u8, header.length, max)?;
    if total != bytes.len() {
        return Ok(Feed::Pending(source));
    }
    let head = headers.try_head_mut()?;
    let chain = continuation_frame(header, head.stream_id)?;
    if matches!(chain, frame::Block::End) {
        return Ok(Feed::Pending(source));
    }
    let count = head.continuations.next()?;
    head.continuations = count;
    headers.feed_direct::<A>(part)?;
    Ok(Feed::Consumed)
}

pub(super) fn run<'a, 'd, R, F, C, A, E>(
    input: &mut input::FrameInput<'d, C>,
    headers: &mut headers::Blocks<F, R>,
    state: &mut state::State<R>,
    egress: &mut outputs::Egress<'d>,
    event: mem::raw::Vacant<'a, event::Event<'d, R, Selected<F>, F::Block, E>>,
    max: numbers::Limit,
    source: &mut impl Iterator<Item = C>,
) -> Result<
    ControlFlow<mem::raw::Vacant<'a, event::Event<'d, R, Selected<F>, F::Block, E>>>,
    conn::Error,
>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    let head = headers.try_pending()?;
    let stream = head.stream_id;
    let id = stream.get();
    let kind = head.kind;
    'input: loop {
        if input.bytes.is_empty() {
            let owner = match source.next() {
                Some(owner) => owner,
                None => return Ok(ControlFlow::Break(event)),
            };
            let owner = match try_feed::<R, F, C, A, _>(input, headers, max, owner)? {
                Feed::Consumed => continue 'input,
                Feed::Pending(owner) => owner,
            };
            match input.push(owner) {
                Ok(()) => {}
                Err(full) => return Err(full.reject()),
            }
        }
        let read = {
            let mut offset = 0usize;
            let blocks = &mut *headers;
            let mut scan = input::Scan::new(&input.bytes);
            loop {
                let (header, total) = match scan.read(offset, max)? {
                    Some(header) => header,
                    None => break Read::Refill(offset),
                };
                let chain = continuation_frame(header, stream)?;
                let count = blocks.try_pending()?.continuations.next()?;
                let start = offset + frame::HEADER_LEN;
                let range = start..total;
                if matches!(chain, frame::Block::End) {
                    break Read::Complete {
                        range,
                        total,
                        count,
                    };
                }
                blocks.try_head_mut()?.continuations = count;
                blocks.feed_range::<C, A>(input, range)?;
                offset = total;
            }
        };
        let (range, total, count) = match read {
            Read::Complete {
                range,
                total,
                count,
            } => (range, total, count),
            Read::Refill(offset) => {
                input
                    .bytes
                    .try_consume(offset)
                    .map_err(conn::Error::Consume)?;
                match input.refill(source)? {
                    Refill::Added => continue 'input,
                    Refill::Exhausted => return Ok(ControlFlow::Break(event)),
                }
            }
        };

        headers.try_head_mut()?.continuations = count;

        let state::State {
            active_streams: active,
            stream_history: past,
            ..
        } = &mut *state;
        let blocks = &mut *headers;
        return match kind {
            headers::Kind::Headers {
                action: headers::Action::Reset(error),
                ..
            } => {
                let (key, notify) = {
                    let entry = match registry::raw::Transition::find(
                        &mut active.store,
                        &mut active.send_wakes,
                        past,
                        stream,
                    ) {
                        Ok(entry) => entry,
                        Err(_) => {
                            blocks.finish_drop::<C, A>(input, range, total)?;
                            return egress
                                .outbound
                                .reset(id, error)
                                .map(|()| ControlFlow::Continue(()));
                        }
                    };
                    let slot = event;
                    blocks.finish_drop::<C, A>(input, range.clone(), total)?;
                    let key = entry.key();
                    let notify = events::Reset::new(slot, None);
                    entry.reset(
                        error,
                        &mut active.pending_reset,
                        &mut active.reset_count,
                        matches!(Endpoint::of::<R>(), Endpoint::Server),
                    );
                    (key, notify)
                };
                state.finish_reset(egress, key, error, Some(notify))
            }
            headers::Kind::Headers {
                boundary,
                action: headers::Action::Deliver,
                ..
            } => {
                let ready = blocks.resume::<C, A>(input, range)?;
                input
                    .bytes
                    .try_consume(total)
                    .map_err(conn::Error::Consume)?;
                let done = match registry::raw::Transition::find(
                    &mut active.store,
                    &mut active.send_wakes,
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
                            history::Past::Idle => {
                                Err(conn::Error::Protocol(conn::Protocol::Idle(id)))
                            }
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
            } => {
                let ready = blocks.resume::<C, A>(input, range)?;
                input
                    .bytes
                    .try_consume(total)
                    .map_err(conn::Error::Consume)?;
                fresh::commit_push::<R, F, E>(
                    stream,
                    push,
                    assoc,
                    &mut egress.outbound,
                    state,
                    ready,
                    event,
                )
            }
        }
        .map(|()| ControlFlow::Continue(()));
    }
}

fn continuation_frame(
    header: layout::Header,
    stream: stream::Nonzero,
) -> Result<frame::Block, conn::Error> {
    use numbers::Type;

    let id = stream.get();

    if header.kind != Type::Continuation {
        return Err(conn::Error::Continuation(conn::Continuation::Type(
            header.kind as u8,
        )));
    }
    if header.stream_id != id {
        return Err(conn::Error::Continuation(conn::Continuation::Stream {
            expected: id,
            actual: header.stream_id,
        }));
    }
    let len = header.length.into_usize();
    let chain = frame::Block::from_flags(header.flags);
    if len == 0 && matches!(chain, frame::Block::More) {
        return Err(conn::Error::Continuation(conn::Continuation::Empty(
            header.stream_id,
        )));
    }
    Ok(chain)
}
