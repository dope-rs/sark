use std::net;

use dope::{
    core::{driver::result::SubmitError, io::datagram::ReceiveError},
    manifold::network::datagram::RejectCause,
};
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    errors::{self, detail::Diagnostic},
    rustls,
    stream::Recv,
    wire::stream::Id,
};
use o3::{alloc, depot::heap};
use sark_core::life::{
    self, exchange, mode,
    session::report::{On, Report, Scope},
};

use crate::{
    conn::{self, options},
    frame,
    manifold::{self, requests},
};

/// The application's final consumer for rejected UDP packets.
pub trait Packet {
    fn diagnostic(&mut self, from: net::SocketAddr, len: usize, error: &Diagnostic);
    fn receive(&mut self, from: net::SocketAddr, len: usize, error: errors::Receive);
    fn endpoint(&mut self, event: Endpoint<'_>);
}

/// Failure to initialize one accepted HTTP/3 connection.
#[derive(Clone, Debug)]
pub enum Build {
    Protocol(options::Error),
    Requests(alloc::Error),
    Deadlines(heap::Error),
}

#[derive(Debug)]
pub enum Endpoint<'a> {
    Certificate(&'a rustls::Error),
    Receive(ReceiveError),
    Rejected(RejectCause),
    Submit(SubmitError),
}

pub(in crate::manifold) fn response<C>(
    life: &mut impl Report<C, Id, conn::Error>,
    handle: C,
    id: requests::Id,
    cause: &conn::Error,
) -> frame::ErrorCode {
    life.protocol(
        Scope::Exchange(exchange::Id::new(handle, id.stream_id())),
        cause,
    );
    cause.code::<true>()
}

pub(in crate::manifold::server) fn release<'scope, B: Recv, const ID: u8>(
    conn: &mut scope::Access<'scope, '_, ID, B>,
    resident: Handle<'scope>,
) {
    if let Err(fault) = resident.try_release(conn) {
        let error: manifold::Error = fault.into();
        manifold::close_connection_scoped(conn, error.code());
    }
}

pub(in crate::manifold::server) fn unbound<'d, O, B, const ID: u8>(
    life: &mut O,
    conn: &mut scope::Access<'_, 'd, ID, B>,
    owner: Option<requests::Identity>,
) where
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
    B: Recv,
{
    use life::Observer;
    if let Some(observer) = life.observer() {
        let cause = match owner {
            None => manifold::Diagnostic::ResolveNone,
            Some(owner) => manifold::Diagnostic::Unbound {
                stream: owner.stream_id().get(),
                resident: owner.local().key().raw(),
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

    fn endpoint(&mut self, event: Endpoint<'_>) {
        self.observer_mut().endpoint(event);
    }
}

impl<O: Packet> Packet for mode::Disabled<O> {
    fn diagnostic(&mut self, from: net::SocketAddr, len: usize, error: &Diagnostic) {
        self.0.diagnostic(from, len, error);
    }

    fn receive(&mut self, from: net::SocketAddr, len: usize, error: errors::Receive) {
        self.0.receive(from, len, error);
    }

    fn endpoint(&mut self, event: Endpoint<'_>) {
        self.0.endpoint(event);
    }
}

impl<O: Packet> Packet for On<O> {
    fn diagnostic(&mut self, from: net::SocketAddr, len: usize, error: &Diagnostic) {
        self.0.diagnostic(from, len, error);
    }

    fn receive(&mut self, from: net::SocketAddr, len: usize, error: errors::Receive) {
        self.0.receive(from, len, error);
    }

    fn endpoint(&mut self, event: Endpoint<'_>) {
        self.0.endpoint(event);
    }
}
