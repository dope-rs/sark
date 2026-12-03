use std::{fmt, net};

use dope::{
    core::{driver::result::SubmitError, io::datagram::ReceiveError},
    manifold::network::datagram::RejectCause,
};
use dope_quic::{
    conn::{id, output::transmit, scope},
    errors::{self, detail::Diagnostic},
    rustls,
    stream::Recv,
    wire::stream::Id,
};
use o3::{alloc, depot::heap};
use sark_core::life::{self, mode};

use crate::{
    conn::{self, options},
    frame,
    manifold::{self, requests},
};

mod quiet;
pub use quiet::Quiet;

/// The application's final consumer for rejected UDP packets.
pub trait Packet {
    fn diagnostic(&mut self, from: net::SocketAddr, len: usize, error: &Diagnostic);
    fn receive(&mut self, from: net::SocketAddr, len: usize, error: errors::Receive);
}

/// Failure to initialize one accepted HTTP/3 connection.
#[derive(Clone, Debug)]
pub enum Build {
    Protocol(options::Error),
    Requests(alloc::Error),
    Deadlines(heap::Error),
}

/// Response, connection setup, output, authentication and permanent socket failures.
#[derive(Debug)]
pub enum Event<'a, C> {
    Create {
        conn: C,
        error: &'a Build,
    },
    Connection {
        conn: C,
        error: &'a dyn fmt::Debug,
    },
    Transmit {
        conn: C,
        error: transmit::Error,
    },
    Response {
        conn: C,
        stream: Id,
        error: &'a dyn fmt::Debug,
    },
    Certificate(&'a rustls::Error),
    Receive(ReceiveError),
    Rejected(RejectCause),
    Submit(SubmitError),
}

/// The application's final consumer for response, connection and endpoint failures.
pub trait Sink<C> {
    fn failure(&mut self, event: Event<'_, C>);
}

pub(in crate::manifold) fn response<C>(
    life: &mut impl Sink<C>,
    handle: C,
    id: requests::Id,
    cause: conn::Error,
) -> frame::ErrorCode {
    life.failure(Event::Response {
        conn: handle,
        stream: id.stream_id(),
        error: &cause,
    });
    cause.code::<true>()
}

pub(in crate::manifold::server) fn unbound<'d, O, B, const ID: u8>(
    life: &mut O,
    conn: &mut scope::Access<'_, 'd, ID, B>,
    owner: Option<requests::Identity>,
    index: Option<u32>,
) where
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
    B: Recv,
{
    use life::Observer;
    if let Some(observer) = life.observer() {
        let cause = match (owner, index) {
            (None, _) => manifold::Diagnostic::ResolveNone,
            (Some(owner), None) => manifold::Diagnostic::Unbound {
                stream: owner.stream_id().get(),
                resident: owner.local().key().raw(),
            },
            (Some(owner), Some(slot)) => manifold::Diagnostic::Stale {
                stream: owner.stream_id().get(),
                resident: owner.local().key().raw(),
                slot,
            },
        };
        observer.diagnostic(&cause);
    }
    manifold::close_connection_scoped(conn, frame::ErrorCode::Internal);
}

impl<O: Packet> Packet for mode::Observed<O> {
    fn diagnostic(&mut self, from: net::SocketAddr, len: usize, error: &Diagnostic) {
        self.observer_mut().diagnostic(from, len, error);
    }

    fn receive(&mut self, from: net::SocketAddr, len: usize, error: errors::Receive) {
        self.observer_mut().receive(from, len, error);
    }
}

impl<C, O: Sink<C>> Sink<C> for mode::Observed<O> {
    fn failure(&mut self, event: Event<'_, C>) {
        self.observer_mut().failure(event);
    }
}
