use client::receive;
use dope::core::driver::schedule::clock;
use o3::{
    buffer::{pool, storage, write::consume},
    depot::{
        heap::{self, keyed},
        queue::pool::Missing,
    },
};
use sark_core::manifold::{client::event, schedule};
use sark_h2::{conn, stream};
use sark_http::{
    field::{
        metadata::{lower::plain, map},
        text::percent,
    },
    payload::response::status,
};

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
    Lane(Missing),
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
        stream: stream::Key,
    },
    Clock(clock::Range),
    DeadlineBook(heap::Error),
    Deadline(keyed::Error<stream::Key>),
    Insert {
        cause: schedule::Insert<stream::Key, ()>,
        reset: Result<(), stream::Key>,
    },
    Reset(event::Reset),
    Length {
        reason: Reason,
        actual: usize,
    },
    Wire(Trailers),
}

impl Repr {
    pub(super) fn wire(&self) -> Option<&Trailers> {
        if let Self::Wire(wire) = self {
            Some(wire)
        } else {
            None
        }
    }
}
