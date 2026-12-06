use dope_quic::wire::{stream::Id, varint};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::{block, section::rules};

use crate::{
    conn::io::{
        Resume,
        ingress::{
            Parts,
            stream::{control, push, table},
        },
        write::feedback::Feedback,
    },
    conn::{self, event},
    frame, link,
    qpack::{
        Insertion,
        decoder::state::Status,
        stream::{Error, Instruction},
    },
    stream,
};

const QPACK_ENCODER_QUANTUM: usize = 4 * 1024;

pub(super) fn resume<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    streams: &mut table::Table<'d>,
    id: Id,
    resume: Resume,
) -> Result<link::Status, conn::Error> {
    if let Some(recv) = streams.recv_mut(id)
        && !recv.buf.is_empty()
        && recv.has_credit()
        && parts.ingress.receive_credits.is_full()
    {
        parts.park(id, recv)?;
        return Ok(link::Status::Suspended);
    }
    let mut released = 0;
    let mut requeue = false;
    let mut wake = None;
    let mut barrier = false;
    let (boundary, kind) =
        loop {
            match streams.uni_mut(id).ok_or(conn::Error::StreamMissing {
                stream_id: id.get(),
            })? {
                table::Uni::Unclassified(mut stream) => {
                    let recv = stream.recv();
                    let (kind, width) = match frame::decode_varint_source(&recv.buf) {
                        Ok(value) => value,
                        Err(
                            frame::ParseError::NeedMore
                            | frame::ParseError::VarInt(varint::Error::Underflow { .. }),
                        ) => match recv.boundary {
                            Boundary::End => {
                                released = recv.clear(&mut parts.ingress.budget)?;
                                break (Boundary::End, stream::UniType::Unknown(0));
                            }
                            Boundary::More => return Ok(link::Status::Open),
                        },
                        Err(error) => return Err(conn::Error::Parse(error)),
                    };
                    let kind = stream::UniType::from_wire(kind);
                    recv.consume(width, &mut released, &mut parts.ingress.budget)?;
                    stream.classify(
                        kind,
                        if H::REQUEST {
                            event::Role::Server
                        } else {
                            event::Role::Client
                        },
                    )?;
                }
                table::Uni::Control(recv) => {
                    let boundary = recv.boundary;
                    control::Control::new(parts).ingest(id, recv, boundary, &mut released)?;
                    break (boundary, stream::UniType::Control);
                }
                table::Uni::Push(recv, state) => {
                    let boundary = recv.boundary;
                    wake = match push::ingest(parts, id, recv, state, boundary, &mut released) {
                        Ok(wake) => wake,
                        Err(error) => {
                            parts.release(id, released, Resume::Idle)?;
                            return Err(error);
                        }
                    };
                    barrier = state.is_waiting() || state.message.data_barrier.is_blocked();
                    break (boundary, stream::UniType::Push);
                }
                table::Uni::QpackEncoder(recv) => {
                    let fragment = match recv.buf.front() {
                        Some(fragment) => fragment,
                        None => &[],
                    };
                    let take = fragment.len().min(QPACK_ENCODER_QUANTUM);
                    let fragment = fragment.split_at(take).0;
                    let decoder = &mut parts.qpack.qpack_decoder;
                    let feedback = &mut parts.qpack.feedback;
                    let progress = Feedback::new(feedback, &mut parts.queues.write_budget)
                        .try_ingest(decoder, fragment, parts.session)?;
                    if progress.consumed > 0 {
                        recv.consume(progress.consumed, &mut released, &mut parts.ingress.budget)?;
                        requeue = true;
                    }
                    if matches!(progress.insertion, Insertion::Committed) {
                        wake = parts.wake();
                    }
                    if matches!(progress.feedback, Status::Blocked(_)) {
                        parts.defer(id, recv)?;
                    }
                    if matches!(recv.boundary, Boundary::End) {
                        return Err(conn::Error::ClosedCriticalStream(id.get()));
                    }
                    break (recv.boundary, stream::UniType::QpackEncoder);
                }
                table::Uni::QpackDecoder(recv) => {
                    const MAX_INSTRUCTION: usize = 11;
                    if !recv.buf.is_empty() {
                        let len = crate::Source::len(&recv.buf).min(MAX_INSTRUCTION);
                        let mut bytes = [0u8; MAX_INSTRUCTION];
                        let target = bytes.split_at_mut(len).0;
                        recv.buf.copy(target)?;
                        let mut tail = &*target;
                        while let Some((cmd, consumed)) =
                            Instruction::decode(tail).map_err(conn::Error::QpackDecoderStream)?
                        {
                            let cancel = match cmd {
                                Instruction::StreamCancellation { stream_id: raw } => {
                                    let target = Id::try_from(raw)
                                        .map_err(Error::StreamId)
                                        .map_err(conn::Error::QpackDecoderStream)?;
                                    let Some(vacancy) = parts.ingress.events.vacant() else {
                                        parts.park(id, recv)?;
                                        break;
                                    };
                                    Some((target, vacancy))
                                }
                                _ => None,
                            };
                            let issued = parts.qpack.published();
                            parts
                                .qpack
                                .qpack_encoder
                                .apply(cmd, issued)
                                .map_err(conn::Error::QpackDecoderStream)?;
                            recv.consume(consumed, &mut released, &mut parts.ingress.budget)?;
                            if let Some((target, vacancy)) = cancel {
                                vacancy
                                    .push_front(event::Event::QpackCancelled { stream_id: target });
                                parts.ingress.cancellations += 1;
                            }
                            tail = &tail[consumed..];
                            requeue = true;
                        }
                    }
                    if matches!(recv.boundary, Boundary::End) {
                        return Err(conn::Error::ClosedCriticalStream(id.get()));
                    }
                    break (recv.boundary, stream::UniType::QpackDecoder);
                }
                table::Uni::Unknown(recv) => {
                    let bytes = recv.clear(&mut parts.ingress.budget)?;
                    released = conn::try_add_credit(released, bytes)?;
                    break (recv.boundary, stream::UniType::Unknown(0));
                }
            }
        };

    if let Some(ready) = wake {
        let recv = streams.recv_mut(ready).ok_or(conn::Error::StreamMissing {
            stream_id: ready.get(),
        })?;
        parts.park(ready, recv)?;
    }

    let recv = streams.recv_mut(id).ok_or(conn::Error::StreamMissing {
        stream_id: id.get(),
    })?;
    if requeue && !recv.buf.is_empty() && recv.wait.is_none() {
        parts.park(id, recv)?;
    }

    if matches!(boundary, Boundary::End) && kind.is_critical() {
        return Err(conn::Error::ClosedCriticalStream(id.get()));
    }
    let held = barrier || parts.qpack.blocked.contains(id) || recv.wait.is_some();
    let resume = if matches!(resume, Resume::Ready) && !held && matches!(boundary, Boundary::More) {
        Resume::Ready
    } else {
        Resume::Idle
    };
    parts.release(id, released, resume)?;
    if !held && matches!(boundary, Boundary::End) {
        streams.close(id)?;
        return Ok(link::Status::Open);
    }
    Ok(if held {
        link::Status::Suspended
    } else {
        link::Status::Open
    })
}
