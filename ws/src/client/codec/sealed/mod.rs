use std::{mem, num::NonZero};

use o3::buffer::{View, write::consume::scope};
use sark_core::http::{
    h1::head::{Limit, ParseError, response::Cursor},
    payload::response::{Method, status::Code},
};

use crate::{
    client::{Fault, codec::inputs::Progress, headers},
    upgrade::{self, response::Admission},
};

mod parser;

pub(super) struct Opening {
    head: Cursor,
    fields: Result<Admission, upgrade::Error>,
    offset: u32,
}

pub(super) fn start() -> Progress {
    Progress::Connecting(after(0))
}

fn after(offset: u32) -> Opening {
    Opening {
        head: Cursor::new(
            Method::Other,
            Limit::RESPONSE.with_bytes(headers::MAX_BYTES - offset as usize),
        ),
        fields: Ok(Admission::default()),
        offset,
    }
}

type Accepted = (NonZero<u32>, [u8; 28]);

fn read(open: &mut Opening, source: &[u8]) -> Result<Option<Accepted>, Fault> {
    let source = View::new(source);
    loop {
        let input = source
            .try_get(open.offset as usize..source.len())
            .map_err(scope::Error::Range)
            .map_err(Fault::Input)?
            .as_slice();
        while let Some((name, value)) = open.head.read_from(input).map_err(Fault::Head)? {
            if let Ok(fields) = &mut open.fields
                && let Err(error) = fields.push(name, value)
            {
                open.fields = Err(error);
            }
        }
        let Some(head) = open.head.parts() else {
            return Ok(None);
        };
        let head = head.admit().map_err(Fault::Framing)?;
        let wire = head.wire_len().saturating_add(open.offset);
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
