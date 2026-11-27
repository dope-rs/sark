pub(super) mod driver;
pub(super) mod ingress;
pub(super) mod phase;
pub mod raw;
mod table;

use o3::{
    alloc,
    buffer::resident,
    depot::capacity,
};
use sark_core::{
    body::credit,
    manifold::schedule,
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, event, machine},
    stream,
};

/// Per-connection synchronous exchange book.
pub struct Book<'d, R: crate::server::sync::Dispatch<'d>> {
    pub(in crate::server::sync) runtime: schedule::Runtime<stream::Key, phase::Phase<'d, R>, conn::DataBlock>,
    credit: credit::raw::Account,
}

impl<'d, R: crate::server::sync::Dispatch<'d>> Book<'d, R> {
    pub(super) fn try_new(cap: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            runtime: schedule::Runtime::try_bounded(cap, cap)?,
            credit: credit::raw::Account::new(),
        })
    }

    pub(super) fn has_ready(&self) -> bool {
        self.runtime.has_runnable()
    }

    pub(super) fn has_events(
        conn: &mut machine::Connection<
            'd, crate::ServerRole,
            R::Plan,
            resident::Shared<'d>,
            rules::RejectPush,
            event::Ignore,
        >,
    ) -> bool {
        conn.ingress().has_event()
    }

    pub(super) fn has_input(
        conn: &mut machine::Connection<
            'd, crate::ServerRole,
            R::Plan,
            resident::Shared<'d>,
            rules::RejectPush,
            event::Ignore,
        >,
    ) -> bool {
        Self::has_events(conn) || conn.ingress().is_blocked()
    }
}
