use std::ops::ControlFlow;
use o3::buffer::storage;
use sark_core::{life::session, manifold::stream::Boundary};
use sark_h2::{conn, stream};

use crate::message;

pub(in crate::client) enum Pending {
    Message {
        header: [u8; message::HEADER_LEN],
        body: storage::Shared,
        total: usize,
        pos: usize,
        boundary: Boundary,
    },
    End,
}

impl Pending {
    pub(super) const fn message(
        header: [u8; message::HEADER_LEN],
        body: storage::Shared,
        total: usize,
        pos: usize,
        boundary: Boundary,
    ) -> Self {
        Self::Message {
            header,
            body,
            total,
            pos,
            boundary,
        }
    }

    pub(super) fn finish(&mut self) {
        match self {
            Self::Message { boundary, .. } => *boundary = Boundary::End,
            Self::End => {}
        }
    }

    pub(in crate::client::state) fn turn<'d, C>(
        &mut self,
        conn: &mut crate::client::state::Connection<'d, C>,
        key: stream::Key,
    ) -> Result<ControlFlow<conn::DataBlock, bool>, conn::Error>
    where
        C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
    {
        let sent = match self {
            Self::Message {
                header,
                body,
                pos,
                boundary,
                ..
            } => {
                let (prefix, offset) = match header.get(*pos..) {
                    Some(prefix) => (prefix, 0),
                    None => (&[][..], *pos - header.len()),
                };
                conn.streams().retained().try_parts(key, prefix, body, offset, *boundary)?
            }
            Self::End => conn.streams().try_to(
                key, &[], &[], Boundary::End, conn::machine::streams::Limit::QUANTUM,
            )?,
        };
        match (sent, self) {
            (conn::DataOutcome::Ended, _) | (conn::DataOutcome::Sent(_), Self::End) =>
                Ok(ControlFlow::Continue(true)),
            (conn::DataOutcome::Sent(n), Self::Message { total, pos, .. }) => {
                *pos += n.get();
                Ok(ControlFlow::Continue(*pos == *total))
            }
            (conn::DataOutcome::Blocked(block), _) => Ok(ControlFlow::Break(block)),
        }
    }
}
