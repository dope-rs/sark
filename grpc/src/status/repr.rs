use client::receive;
use dope::core::driver::schedule::clock;
use o3::{
    buffer::{pool, storage, write::consume},
    depot::{
        Bounds,
        heap::{self, keyed},
        map::keyed::exact,
    },
};
use sark_core::http::{
    field::{
        metadata::{lower::plain, map},
        text::percent,
    },
    payload::response::status,
};
use sark_core::manifold::client::event;
use sark_h2::conn;

use crate::{
    Reason, client, details, message, metadata,
    protocol::section::{Trailers, seal},
};

#[derive(Debug)]
pub(crate) enum Repr {
    HttpStatus(status::Code),
    RichStatus(details::RichStatus),
    Local {
        code: crate::Code,
        reason: Reason,
    },
    Metadata(metadata::Error),
    Message(message::Error),
    Decode(prost::DecodeError),
    Alloc(storage::AllocError),
    Pool(pool::CreateError),
    Lane(Bounds),
    Capacity {
        reason: Reason,
        error: consume::Error,
    },
    Budget(details::Budget),
    Claim(receive::Error),
    Section(seal::Error),
    Text(percent::Error),
    Fields(plain::Error),
    Pack(map::Error),
    Connection(conn::Error),
    Settle {
        terminal: conn::Error,
        stream: crate::Key,
    },
    Clock(clock::Range),
    DeadlineBook(heap::Error),
    Deadline(keyed::Error<crate::Key>),
    Insert {
        cause: exact::Refusal<crate::Key>,
        reset: Result<(), crate::Key>,
    },
    Reset(event::Reset),
    Length {
        reason: Reason,
        actual: usize,
    },
    Wire(crate::Code, Trailers),
}

impl Repr {
    pub(super) fn wire(&self) -> Option<&Trailers> {
        if let Self::Wire(_, wire) = self {
            Some(wire)
        } else {
            None
        }
    }
}
