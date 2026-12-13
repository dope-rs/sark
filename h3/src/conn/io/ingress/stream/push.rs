use std::num::NonZero;

use dope_quic::wire::{stream::Id, varint};
use sark_core::http::field::metadata::{block, section::rules};
use sark_core::manifold::stream::Boundary;

use crate::{
    conn,
    conn::{
        io::ingress::{Parts, receive::Recv, stream::state},
        push,
    },
    frame,
    link::Status,
};

#[derive(Default)]
#[repr(C)]
pub(super) struct Push {
    push_id: Option<NonZero<u64>>,
    pub(super) message: state::State,
}

impl Push {
    pub(super) fn is_pending(&self) -> bool {
        self.push_id.is_some() && self.message.method.is_none()
    }

    pub(super) fn is_blocked(&self) -> bool {
        self.is_pending() || self.message.data_barrier.is_blocked()
    }

    pub(super) fn ingest<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
        &mut self,
        parts: &mut Parts<'_, 'd, P, A, H>,
        id: Id,
        recv: &mut Recv<'d>,
        released: &mut usize,
    ) -> Result<(Status, Option<Id>), conn::Error> {
        let push_id = match self.push_id {
            Some(push_id) => {
                let push_id = push_id.get() - 1;
                if self.message.method.is_none() {
                    self.message.method = parts.session.pushes.method(push_id);
                }
                push_id
            }
            None => {
                let (push_id, consumed) = match frame::decode_varint_source(&recv.buf) {
                    Ok(value) => value,
                    Err(
                        cause @ (frame::ParseError::NeedMore
                        | frame::ParseError::VarInt(varint::Error::Underflow { .. })),
                    ) => {
                        return match recv.boundary {
                            Boundary::End => Err(conn::Error::Incomplete {
                                stream_id: id.get(),
                                buffered: crate::Source::len(&recv.buf),
                                cause,
                            }),
                            Boundary::More => Ok((Status::Open, None)),
                        };
                    }
                    Err(error) => return Err(conn::Error::Parse(error)),
                };
                push::check(push_id.get(), parts.session.max_push_id).map_err(conn::Error::Push)?;
                self.message.method = parts
                    .session
                    .pushes
                    .receive(push_id, id)
                    .map_err(conn::Error::Push)?;
                let push_id = push_id.get();
                self.push_id = NonZero::new(push_id + 1);
                recv.consume(consumed, released, &mut parts.ingress.budget)?;
                push_id
            }
        };
        if self.message.method.is_none() {
            return Ok((Status::Suspended, None));
        }
        let boundary = recv.boundary;
        state::ingest::<true, _, _, _>(
            parts,
            id,
            recv,
            &mut self.message,
            push_id,
            boundary,
            released,
        )
    }
}
