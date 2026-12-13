//! Fiber-free HTTP/3 server planning and execution binding.

use std::mem;

use dope::core::driver::schedule::ready::node::owner;
use dope_fiber::task::storage::fixed::schedule::entry;
use dope_quic::{conn::id, wire::stream::Id};
use o3::{
    depot::capacity,
    mem::{Lease, lease},
};
use sark_core::body;

use crate::{conn::options, manifold::requests};

pub mod failure;
mod handler;
pub mod lane;
pub mod rotation;
pub mod run;
mod session;
pub mod startup;
/// Server task typestates and runtime contracts.
pub mod task;

pub use handler::{Handler, mode::Mode, tasks::Tasks};
pub use session::Session;

type Selected<'a, 'd, Q, const ID: u8> =
    Lease<entry::Record<'a, 'd, Q, Handle<'d, ID>, Handle<'d, ID>, true>, lease::Open>;

const DEFAULT_MAX_CONNECTION_BODY_BYTES: usize = 64 * 1024 * 1024;
/// One request may retain at most a quarter of the default connection budget.
const DEFAULT_MAX_REQUEST_BODY_BYTES: usize = DEFAULT_MAX_CONNECTION_BODY_BYTES / 4;

/// Regular queue records needed for the first atomic response publication.
#[derive(Clone, Copy, Debug)]
pub enum Writes {
    Headers,
    WithData,
}

/// Resource bounds for the built-in HTTP/3 manifold adapter.
#[derive(Clone)]
pub struct Config {
    /// Maximum retained body bytes of one request, mirroring h2's bound.
    pub max_request_body_bytes: usize,
    pub max_body_chunks: usize,
    pub max_connection_body_bytes: usize,
    pub max_connection_body_chunks: usize,
    pub protocol: options::Config,
    pub writes: Writes,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_request_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
            max_body_chunks: body::DEFAULT_MAX_REQUEST_CHUNKS,
            max_connection_body_bytes: DEFAULT_MAX_CONNECTION_BODY_BYTES,
            max_connection_body_chunks: body::DEFAULT_MAX_CONNECTION_CHUNKS,
            protocol: options::Config::default(),
            writes: Writes::WithData,
        }
    }
}

#[derive(Clone, Debug)]
pub enum ConfigError {
    Protocol(options::Error),
    Chunks(capacity::Error),
}

/// Exact connection/stream capability retained by one multiplexed H3 task.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct Handle<'d, const ID: u8> {
    connection: id::Handle<id::Driver<'d>, ID>,
    request: requests::Id,
}

impl<'d, const ID: u8> owner::Source for Handle<'d, ID> {
    type Identity = id::Handle<id::Driver<'d>, ID>;
}

impl<'d, const ID: u8> Handle<'d, ID> {
    pub(in crate::manifold) fn from_request(
        conn: id::Handle<id::Driver<'d>, ID>,
        req: requests::Id,
    ) -> Self {
        Self {
            connection: conn,
            request: req,
        }
    }

    pub const fn connection(self) -> id::Handle<id::Driver<'d>, ID> {
        self.connection
    }

    pub(in crate::manifold) const fn request(self) -> requests::Id {
        self.request
    }

    pub const fn stream(self) -> Id {
        self.request.stream_id()
    }
}

const _: () = {
    assert!(
        mem::size_of::<Handle<'static, 0>>()
            == mem::size_of::<id::Handle<id::Driver<'static>, 0>>()
                + mem::size_of::<requests::Id>()
    );
    assert!(mem::size_of::<Option<Handle<'static, 0>>>() == mem::size_of::<Handle<'static, 0>>());
};
