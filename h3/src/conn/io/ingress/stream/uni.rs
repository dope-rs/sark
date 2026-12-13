use dope_quic::wire::{stream::Id, varint};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::{block, section::rules};

use crate::{
    Source,
    conn::io::{
        Resume,
        ingress::{
            Parts,
            stream::{control, table},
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
    sources::Cursor,
    stream,
};

const QPACK_ENCODER_QUANTUM: usize = 4 * 1024;

pub(super) fn resume<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    parts: &mut Parts<'_, 'd, P, A, H>,
    streams: &mut table::Table<'d>,
    id: Id,
    resume: Resume,
) -> Result<link::Status, conn::Error> {
    let missing = || conn::Error::StreamMissing {
        stream_id: id.get(),
    };
    let mut current = streams.uni_mut(id).ok_or_else(missing)?;
    let recv = current.recv();
    if !recv.buf.is_empty() && recv.has_credit() && parts.ingress.receive_credits.is_full() {
        parts.park(id, recv)?;
        return Ok(link::Status::Suspended);
    }
    let mut released = 0;
    let mut requeue = false;
    let mut wake = None;
    let mut barrier = false;
    let (recv, kind) =
        loop {
            match current {
                table::Uni::Unclassified(mut stream) => {
                    let recv = stream.recv();
                    let (kind, width) = match frame::decode_varint_source(&recv.buf) {
                        Ok(value) => value,
                        Err(
                            frame::ParseError::NeedMore
                            | frame::ParseError::VarInt(varint::Error::Underflow { .. }),
                        ) => match recv.boundary {
                            Boundary::End => {
                                current = stream.finish();
                                continue;
                            }
                            Boundary::More => return Ok(link::Status::Open),
                        },
                        Err(error) => return Err(conn::Error::Parse(error)),
                    };
                    let kind = stream::UniType::from_wire(kind);
                    recv.consume(width, &mut released, &mut parts.ingress.budget)?;
                    current = stream.classify(kind, event::Role::for_head::<H>())?;
                }
                table::Uni::Control(recv) => {
                    control::ingest(parts, id, recv, &mut released)?;
                    break (recv, stream::UniType::Control);
                }
                table::Uni::Local(body) => match body.parts() {
                    (_, table::State::Request(_)) => return Err(missing()),
                    (recv, table::State::Uni) => {
                        released = recv.clear(&mut parts.ingress.budget)?;
                        break (recv, stream::UniType::Unknown(0));
                    }
                    (recv, table::State::Unknown) => {
                        let bytes = recv.clear(&mut parts.ingress.budget)?;
                        released = conn::try_add_credit(released, bytes)?;
                        break (recv, stream::UniType::Unknown(0));
                    }
                    (recv, table::State::Push(state)) => {
                        match state.ingest(parts, id, recv, &mut released) {
                            Ok((status, next)) => {
                                wake = next;
                                barrier = status == link::Status::Suspended
                                    || resume == Resume::Ready
                                        && (state.is_blocked() || parts.qpack.blocked.contains(id));
                            }
                            Err(error) => {
                                parts.release(id, released, Resume::Idle)?;
                                return Err(error);
                            }
                        }
                        break (recv, stream::UniType::Push);
                    }
                },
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
                    break (recv, stream::UniType::QpackEncoder);
                }
                table::Uni::QpackDecoder(recv) => {
                    const MAX_INSTRUCTION: usize = 11;
                    let mut left = MAX_INSTRUCTION;
                    let mut staged = None::<(usize, [u8; MAX_INSTRUCTION])>;
                    while left != 0 {
                        let chunks;
                        let tail = match &mut staged {
                            Some((end, bytes)) => &bytes[*end - left..*end],
                            slot @ None => {
                                chunks = recv.buf.chunks();
                                let avail = chunks.remaining();
                                if avail == 0 {
                                    break;
                                }
                                left = left.min(avail);
                                if let Some(prefix) = chunks.chunk().get(..left) {
                                    prefix
                                } else {
                                    let (_, bytes) = slot.insert((left, [0; MAX_INSTRUCTION]));
                                    let prefix = &mut bytes[..left];
                                    let written = Cursor::new(chunks, avail).copy_into(prefix);
                                    if written != left {
                                        return Err(conn::Error::ReceiveCopy {
                                            requested: left,
                                            written,
                                            available: avail,
                                        });
                                    }
                                    prefix
                                }
                            }
                        };
                        let Some((cmd, consumed)) =
                            Instruction::decode(tail).map_err(conn::Error::QpackDecoderStream)?
                        else {
                            break;
                        };
                        let cancel = match cmd {
                            Instruction::SectionAcknowledgment { stream_id: id } => {
                                parts
                                    .qpack
                                    .qpack_encoder
                                    .acknowledge(id)
                                    .map_err(conn::Error::QpackDecoderStream)?;
                                None
                            }
                            Instruction::InsertCountIncrement { increment: delta } => {
                                parts.qpack.increment(delta)?;
                                None
                            }
                            Instruction::StreamCancellation { stream_id: raw } => {
                                let target = Id::try_from(raw)
                                    .map_err(Error::StreamId)
                                    .map_err(conn::Error::QpackDecoderStream)?;
                                let Some(vacancy) = parts.ingress.events.vacant() else {
                                    parts.park(id, recv)?;
                                    break;
                                };
                                parts.qpack.qpack_encoder.cancel(raw);
                                Some((event::Cancellation::retired(target), vacancy))
                            }
                        };
                        recv.consume(consumed, &mut released, &mut parts.ingress.budget)?;
                        if let Some((cancel, vacancy)) = cancel {
                            vacancy.push_front(event::Event::QpackCancelled { cancel });
                            parts.ingress.cancellations += 1;
                        }
                        left -= consumed;
                        requeue = true;
                    }
                    break (recv, stream::UniType::QpackDecoder);
                }
            }
        };

    let boundary = recv.boundary;
    if matches!(boundary, Boundary::End) && kind.is_critical() {
        return Err(conn::Error::ClosedCriticalStream(id.get()));
    }
    let recv = if let Some(ready) = wake {
        let target = streams.recv_mut(ready).ok_or(conn::Error::StreamMissing {
            stream_id: ready.get(),
        })?;
        parts.park(ready, target)?;
        streams.recv_mut(id).ok_or_else(missing)?
    } else {
        recv
    };
    if requeue && !recv.buf.is_empty() && recv.wait.is_none() {
        parts.park(id, recv)?;
    }

    let held = barrier || recv.wait.is_some();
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
