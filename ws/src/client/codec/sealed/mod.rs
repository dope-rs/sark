use std::{mem, num::NonZero};

use sark_http::{
    h1::head::{Limit, ParseError, response},
    payload::response::{Method, status::Code},
};

use crate::{
    client::{Fault, codec::inputs::Progress, headers},
    upgrade::{self, response::Admission},
};

mod parser;

pub(super) struct Opening {
    head: response::raw::State,
    fields: Result<Admission, upgrade::Error>,
    offset: usize,
}

pub(super) fn start() -> Progress {
    Progress::Connecting(after(0))
}

fn after(offset: usize) -> Opening {
    Opening {
        head: response::raw::State::new(
            Method::Other,
            Limit::RESPONSE.with_bytes(headers::MAX_BYTES - offset),
        ),
        fields: Ok(Admission::default()),
        offset,
    }
}

type Accepted = (NonZero<usize>, [u8; 28]);

fn read(open: &mut Opening, source: &[u8]) -> Result<Option<Accepted>, Fault> {
    loop {
        // SAFETY: preceding complete heads bound the offset in this source.
        let input = unsafe { source.get_unchecked(open.offset..) };
        // SAFETY: Storage pairs this head with the same append-only prefix
        // and resets its progress before replacing or discarding input.
        while let Some(field) = unsafe { open.head.read_from(input) }.map_err(Fault::Head)? {
            if let Ok(fields) = &mut open.fields
                && let Err(error) = fields.push(field.name(), field.value())
            {
                open.fields = Err(error);
            }
        }
        let Some(head) = open.head.parts() else {
            return Ok(None);
        };
        let head = head.admit().map_err(Fault::Framing)?;
        let wire =
            NonZero::<usize>::MIN.saturating_add(open.offset + head.wire_len().get() as usize - 1);
        if head.status().is_info() && head.status() != Code::SWITCHING_PROTOCOLS {
            *open = after(wire.get());
            continue;
        }
        let fields = mem::replace(&mut open.fields, Ok(Admission::default()))
            .map_err(ParseError::Sink)
            .map_err(Fault::Head)?;
        let accept = fields
            .finish(head.version(), head.status(), head.control().connection())
            .map_err(Fault::Handshake)?;
        return Ok(Some((wire, accept)));
    }
}
