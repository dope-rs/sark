use o3::{alloc, buffer::segments};
use sark_core::life::session::report::{Cause, Event, Scope, Sink};
use sark_core::manifold::{Invoke, Route};
use sark_core::route::Schema;
use sark_http::field;
use sark_http::field::date::Omit;
use sark_http::payload::response::Body as _;
use sark_http::payload::response::dispatch;
use sark_http::payload::response::dispatch::route::{Policy, PolicyOf};
use std::{convert::Infallible, fmt};

use std::{
    cell::Cell,
    io::{self, Read, Write},
    net::{IpAddr, Shutdown, SocketAddr, TcpStream},
    sync::Arc,
    time::Duration,
};

use dope::{
    core::driver::route::KeyTag,
    manifold::network::{
        listener::conn::Id,
        wire::{open, terminal},
    },
};
use dope_tls::{
    rustls::{self, ClientConnection, StreamOwned},
    tls::Tls,
};
use o3::{base::marker::ThreadBound, buffer::resident::bound};
use sark_h2::{
    conn::{self, Error::HeaderEncode},
    frame,
    hpack::encode::fields::Error::List,
    server::{
        app::link,
        runtime,
        service::Request,
    },
    stream::Key,
};
use sark_http::payload::{
    fixed::Body,
    response::{Output, Static, headers::Application, status::Code},
};
use sark_http::request::Source;

pub const SEED: [u8; 32] = [11; 32];
pub const RECORDS: usize = 65;
pub const CHUNK: [u8; 512] = [b'x'; 512];
pub const BODY_LEN: usize = RECORDS * CHUNK.len();
pub const PING: [u8; 8] = *b"retain65";
pub const RESPONSE: &[u8] = b"retained";

pub struct Retained<'a>(pub &'a Cell<usize>);

impl PolicyOf for Retained<'_> {
    type Stamp = Omit;
    const POLICY: Policy = Policy::PLAIN;
}

impl Route<Self> for Retained<'_> {
    type Request = Request;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::AtMost<0>;
}

impl<'d, 'value>
    Invoke<
        'd,
        Self,
        &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        Infallible,
    > for Retained<'_>
{
    type Response<'req>
        = Output<[field::Entry<'req, Application>; 0], Body<'d>, Static>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: Source + 'req>(
        request: <Request as Schema>::View<
            'req,
            'd,
            O,
            &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        >,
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
        Output::new(Code::OK, [], Body::new(RESPONSE))
    }
}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Tls(rustls::Error),
    Closed { buffered: usize },
    Handshake { exchanges: usize },
    Stalled,
    Record { bytes: usize },
}

pub struct Peer {
    inner: StreamOwned<ClientConnection, TcpStream>,
    _bound: ThreadBound,
}

impl Peer {
    pub fn connect(
        address: SocketAddr,
        config: Arc<rustls::ClientConfig>,
        name: IpAddr,
    ) -> Result<Self, Error> {
        let state = ClientConnection::new(config, name.into()).map_err(Error::Tls)?;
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
            peer.flush_tls()?;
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
            peer.flush_tls()?;
        }
        Err(Error::Handshake { exchanges: 64 })
    }

    fn flush_tls(&mut self) -> Result<(), Error> {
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

    pub fn write_record(&mut self, mut bytes: Vec<u8>, count: usize) -> Result<(), Error> {
        let length = (16_384usize - frame::HEADER_LEN)
            .checked_sub(bytes.len())
            .ok_or(Error::Record { bytes: bytes.len() })? as u32;
        bytes.extend_from_slice(&length.to_be_bytes()[1..]);
        bytes.extend_from_slice(&[255, 0, 0, 0, 0, 0]);
        bytes.resize(16_384, 0);
        for _ in 0..count {
            self.write_all(&bytes).map_err(Error::Io)?;
            self.flush().map_err(Error::Io)?;
        }
        Ok(())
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

impl<'d> Sink<Id<'d, KeyTag<0>>, Key, conn::Error> for Diagnostic<'_> {
    fn report<A: fmt::Debug + ?Sized>(
        &mut self,
        event: Event<'_, Id<'d, KeyTag<0>>, Key, conn::Error, A>,
    ) {
        let (scope, cause) = match event {
            Event::Failure(scope, cause) => (scope, cause),
            Event::Closed(_, close) => {
                assert!(close.owners.is_empty(), "{close:?}");
                return;
            }
        };
        self.0.set(match (scope, cause) {
            (Scope::Exchange(_), Cause::Protocol(error)) => {
                assert!(matches!(
                    error,
                    HeaderEncode(List {
                        used: 0,
                        name: 7,
                        value: 3,
                        limit: 1,
                    })
                ));
                self.0.get().map(|count| count + 1)
            }
            (Scope::Exchange(_), _) => self.0.get().and(Err(Unexpected::Response)),
            (Scope::Connection(_), Cause::Protocol(_)) => self.0.get().and(Err(Unexpected::Input)),
            (Scope::Connection(_), _) => self.0.get().and(Err(Unexpected::Output)),
            (Scope::Construction, _) => self.0.get().and(Err(Unexpected::Construction)),
        });
    }
}

impl<'d>
    link::Wire<'d, Tls<rustls::ServerConnection>, KeyTag<0>, runtime::Build<alloc::Error>>
    for Diagnostic<'_>
{
    fn open<'w>(&mut self, _: open::Error<'w, Tls<rustls::ServerConnection>>)
    where
        'd: 'w,
    {
        self.0.set(self.0.get().and(Err(Unexpected::Open)));
    }

    fn wire<'w>(
        &mut self,
        _: Id<'d, KeyTag<0>>,
        _: terminal::Error<'w, Tls<rustls::ServerConnection>>,
    ) where
        'd: 'w,
    {
        self.0.set(self.0.get().and(Err(Unexpected::Wire)));
    }

    fn construction(&mut self, _: runtime::Build<alloc::Error>) {
        self.0.set(self.0.get().and(Err(Unexpected::Construction)));
    }
}
