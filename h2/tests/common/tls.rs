use o3::buffer::segments;
use sark_core::manifold::{Invoke, Route};
use sark_http::payload::response::Body as _;
use sark_http::payload::response::dispatch;
use std::convert::Infallible;

use std::{
    cell::Cell,
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    sync::Arc,
    time::Duration,
};

use dope_tls::rustls::{self, ClientConnection, StreamOwned, pki_types::ServerName};
use o3::{base::marker::ThreadBound, buffer::resident::bound};
use sark_h2::{ClientRole, conn::machine::Connection, server::service::Request};
use sark_http::payload::{
    fixed::Body,
    response::{Static, headers::Entry, status::Code},
};

pub const SEED: [u8; 32] = [11; 32];
pub const RECORDS: usize = 65;
pub const CHUNK: [u8; 512] = [b'x'; 512];
pub const BODY_LEN: usize = RECORDS * CHUNK.len();
pub const PING: [u8; 8] = *b"retain65";
pub const RESPONSE: &[u8] = b"retained";

pub struct Retained<'a>(pub &'a Cell<usize>);

impl Route<Self> for Retained<'_> {
    type Request = Request<'static>;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::AtMost<0>;
}

impl<'d, 'value> Invoke<'d, Self, &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>, Infallible>
    for Retained<'_>
{
    type Response<'req>
        = Static<'d, [Entry<'req>; 0]>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: sark_http::request::Source + 'req>(
        request: Request<'req, O, &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>>,
        state: &'state Self,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req,
    {
        assert_eq!(request.body.len(), BODY_LEN);
        assert!(
            request
                .body
                .segments()
                .all(|part| part.as_ref().iter().all(|byte| *byte == b'x'))
        );
        state.0.set(state.0.get() + 1);
        Static::new(Code::OK, [], Body::new(RESPONSE))
    }
}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Tls(rustls::Error),
    Closed { buffered: usize },
    Handshake { exchanges: usize },
    Stalled,
}

pub struct Peer {
    inner: StreamOwned<ClientConnection, TcpStream>,
    _bound: ThreadBound,
}

impl Peer {
    pub fn connect(
        address: SocketAddr,
        config: Arc<rustls::ClientConfig>,
        name: ServerName<'static>,
    ) -> Result<Self, Error> {
        let state = ClientConnection::new(config, name).map_err(Error::Tls)?;
        let socket = TcpStream::connect(address).map_err(Error::Io)?;
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .map_err(Error::Io)?;
        socket
            .set_write_timeout(Some(Duration::from_secs(3)))
            .map_err(Error::Io)?;
        let mut peer = Self {
            inner: StreamOwned::new(state, socket),
            _bound: ThreadBound::NEW,
        };
        let mut buffered = 0;
        for _ in 0..64 {
            peer.flush_handshake()?;
            if !peer.inner.conn.is_handshaking() {
                return Ok(peer);
            }
            if peer
                .inner
                .conn
                .read_tls(&mut peer.inner.sock)
                .map_err(Error::Io)?
                == 0
            {
                return Err(Error::Closed { buffered });
            }
            buffered = peer
                .inner
                .conn
                .process_new_packets()
                .map_err(Error::Tls)?
                .plaintext_bytes_to_read();
            peer.flush_handshake()?;
        }
        Err(Error::Handshake { exchanges: 64 })
    }

    fn flush_handshake(&mut self) -> Result<(), Error> {
        while self.inner.conn.wants_write() {
            if self
                .inner
                .conn
                .write_tls(&mut self.inner.sock)
                .map_err(Error::Io)?
                == 0
            {
                return Err(Error::Stalled);
            }
        }
        Ok(())
    }

    pub fn close(mut self) -> io::Result<Vec<u8>> {
        self.inner.conn.send_close_notify();
        self.inner.flush()?;
        self.inner.sock.shutdown(Shutdown::Write)?;
        let mut plain = Vec::new();
        self.inner.read_to_end(&mut plain)?;
        Ok(plain)
    }
}

impl Read for Peer {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.inner.read(bytes)
    }
}

impl Write for Peer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.inner.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub trait Output {
    fn flush(&mut self, wire: &mut Peer) -> io::Result<()>;
}

impl Output for Connection<'_, ClientRole> {
    fn flush(&mut self, wire: &mut Peer) -> io::Result<()> {
        loop {
            let bytes = self.output().first();
            if bytes.is_empty() {
                return Ok(());
            }
            let length = bytes.len();
            wire.write_all(bytes)?;
            wire.flush()?;
            self.transfer().drain(length);
        }
    }
}

pub fn padded(mut bytes: Vec<u8>) -> Option<Vec<u8>> {
    let length = 16384usize.checked_sub(bytes.len())?.checked_sub(9)? as u32;
    bytes.extend_from_slice(&length.to_be_bytes()[1..]);
    bytes.extend_from_slice(&[255, 0, 0, 0, 0, 0]);
    bytes.resize(16384, 0);
    Some(bytes)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unexpected {
    Response,
    Open,
    Wire,
    Construction,
    Output,
    Input,
}

pub struct Diagnostic<'a>(pub &'a Cell<Result<usize, Unexpected>>);

impl<'d>
    sark_h2::server::app::Response<
        dope::manifold::network::listener::conn::Id<'d, dope::core::driver::route::KeyTag<0>>,
    > for Diagnostic<'_>
{
    fn response(
        &mut self,
        _: dope::manifold::network::listener::conn::Id<'d, dope::core::driver::route::KeyTag<0>>,
        _: sark_h2::stream::Key,
        _: &dyn std::fmt::Debug,
    ) {
        self.0.set(self.0.get().and(Err(Unexpected::Response)));
    }
}

impl<'d>
    sark_h2::server::app::Diagnostic<
        std::convert::Infallible,
        dope::manifold::network::listener::conn::Id<'d, dope::core::driver::route::KeyTag<0>>,
    > for Diagnostic<'_>
{
    fn diagnostic(
        &mut self,
        _: dope::manifold::network::listener::conn::Id<'d, dope::core::driver::route::KeyTag<0>>,
        cause: sark_h2::server::app::Error<std::convert::Infallible>,
    ) {
        assert!(matches!(
            cause,
            sark_h2::server::app::Error::Connection(sark_h2::conn::Error::HeaderEncode(
                sark_h2::hpack::encode::fields::Error::List {
                    used: 0,
                    name: 7,
                    value: 3,
                    limit: 1,
                }
            ))
        ));
        self.0.set(match self.0.get() {
            Ok(count) => Ok(count + 1),
            error @ Err(_) => error,
        });
    }
}

impl<'d>
    sark_h2::server::runtime::app::Fault<
        'd,
        dope_tls::tls::Tls<dope_tls::tls::roles::Server>,
        std::convert::Infallible,
        dope::core::driver::route::KeyTag<0>,
        sark_h2::server::runtime::Build<o3::alloc::Error>,
    > for Diagnostic<'_>
{
    fn open<'w>(
        &mut self,
        _: dope::manifold::network::wire::open::Error<
            'w,
            dope_tls::tls::Tls<dope_tls::tls::roles::Server>,
        >,
    ) where
        'd: 'w,
    {
        self.0.set(self.0.get().and(Err(Unexpected::Open)));
    }

    fn wire<'w>(
        &mut self,
        _: dope::manifold::network::listener::conn::Id<'d, dope::core::driver::route::KeyTag<0>>,
        _: dope::manifold::network::wire::terminal::Error<
            'w,
            dope_tls::tls::Tls<dope_tls::tls::roles::Server>,
        >,
    ) where
        'd: 'w,
    {
        self.0.set(self.0.get().and(Err(Unexpected::Wire)));
    }

    fn construction(&mut self, _: sark_h2::server::runtime::Build<o3::alloc::Error>) {
        self.0.set(self.0.get().and(Err(Unexpected::Construction)));
    }

    fn output(
        &mut self,
        _: dope::manifold::network::listener::conn::Id<'d, dope::core::driver::route::KeyTag<0>>,
        _: sark_h2::server::runtime::output::Failure,
    ) {
        self.0.set(self.0.get().and(Err(Unexpected::Output)));
    }

    fn failed(
        &mut self,
        _: dope::manifold::network::listener::conn::Id<'d, dope::core::driver::route::KeyTag<0>>,
        cause: sark_h2::server::app::Error<std::convert::Infallible>,
    ) -> sark_h2::frame::numbers::ErrorCode {
        let code = sark_h2::frame::numbers::ErrorCode::from(&cause);
        self.0.set(self.0.get().and(Err(Unexpected::Input)));
        code
    }
}
