use crate::common::Yield;
use sark_core::life::session::report::{Cause, Event, Scope, Sink};
use std::{
    cell::Cell,
    fmt, io, iter, mem,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    task::Poll,
};

use dope::{
    core::{
        driver::{
            route::{KeyTag, table::conn::Capacity},
            settings,
        },
        io::socket,
    },
    manifold::network::{
        conn::Stated,
        listener::{
            config::{Flights, Prepared},
            conn::Id,
        },
        wire::{open, terminal},
    },
    net::{link::egress, tcp},
};
use dope_fiber::task::PollFn;
use dope_test::alloc::Tracker;
use dope_tls::{rustls, tls::Tls};
use o3::{
    alloc,
    depot::{capacity, heap},
};
use sark_core::{
    http::field::{
        Entry, Lower, Pseudo, Value,
        metadata::{
            block::Response,
            section::{rules::RetainRaw, state::decode::Head},
        },
    },
    literal,
};
use sark_core::{
    manifold::{
        deadline::{
            config::Config,
            control::{Control, Policy},
        },
        stream::Boundary,
    },
    route::fault::Full,
};
use sark_grpc::{
    Code, Status, message, metadata,
    protocol::request,
    server::{call, runtime::state},
};
use sark_h2::{
    conn::{self, event},
    server::{
        app::link,
        runtime,
        task::{self, run::Fallback, timers::Critical},
    },
};

use crate::common::{
    h2::{
        Key,
        apps::{DuplexEcho, DuplexReq},
        peer::{Error, Peer},
    },
    route::body::tunnels::Connect,
    support::Fixed,
};

const WINDOW: &[u8] = &[b'w'; 65_535];
pub const RESPONSE: &[u8] = b"shared async route";
pub const UNARY: &[u8] = b"/benchmark.BenchmarkService/GetSum";
pub const STREAM: &[u8] = b"/benchmark.BenchmarkService/StreamSum";
pub const HEADERS: [Entry<'static>; 4] = [
    Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET"))),
    Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https"))),
    Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/shared"))),
    Entry::pseudo(Pseudo::Authority, literal!(Value::try_bytes(b"localhost"))),
];
pub const UNARY_HEAD: [Entry<'static>; 9] = [
    Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(UNARY))),
    HEADERS[1],
    Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"POST"))),
    HEADERS[3],
    Entry::new(
        literal!(Lower::try_bytes(b"te")),
        literal!(Value::try_bytes(b"trailers")),
    ),
    Entry::new(
        literal!(Lower::try_bytes(b"x-count")),
        literal!(Value::try_bytes(b"0")),
    ),
    Entry::new(
        literal!(Lower::try_bytes(b"x-duplex-header")),
        literal!(Value::try_bytes(b"\x80")),
    ),
    Entry::new(
        literal!(Lower::try_bytes(b"x-request")),
        literal!(Value::try_bytes(b"request-only")),
    ),
    Entry::new(
        literal!(Lower::try_bytes(b"content-type")),
        literal!(Value::try_bytes(b"application/grpc+proto")),
    ),
];
pub const DOTTED: [Entry<'static>; 9] = {
    let mut fields = UNARY_HEAD;
    fields[8] = Entry::new(
        literal!(Lower::try_bytes(b"content-type")),
        literal!(Value::try_bytes(b"application/json")),
    );
    fields
};

impl Rpc {
    pub fn refusal(head: &Head<RetainRaw, Response>, boundary: Boundary, code: &[u8]) {
        assert_eq!(boundary, Boundary::End);
        for (name, value) in [
            (b":status".as_slice(), b"200".as_slice()),
            (b"content-type", b"application/grpc+proto"),
            (b"grpc-status", code),
        ] {
            assert!(
                head.fields()
                    .iter()
                    .filter(|f| f.name == name)
                    .map(|f| f.value)
                    .eq([value])
            );
        }
    }

    pub fn try_oversize(
        peer: &mut Peer<'_, '_, impl io::Read + io::Write>,
        max: usize,
    ) -> Result<(), Error> {
        use sark_grpc::message::{Compression, Frame};
        use sark_h2::conn::event::Event;

        let first = peer
            .client
            .egress()
            .request(UNARY_HEAD, Boundary::More)
            .map_err(Error::Connection)?;
        let prefix = Frame::try_header(Compression::Plain, max + 1)
            .map_err(|error| Error::Rpc(error.into()))?;
        peer.try_send(first, &prefix, Boundary::More)?;
        let mut input = [0; 4096];
        let mut seen = false;
        loop {
            match peer.try_next(&mut input)? {
                Event::Head {
                    stream_id: key,
                    head,
                    boundary: Boundary::More,
                } if key == first => {
                    assert!(!mem::replace(&mut seen, true));
                    assert!(
                        head.fields()
                            .iter()
                            .any(|f| f.name == b":status" && f.value == b"200")
                    );
                }
                Event::Trailers {
                    stream_id: key,
                    head,
                    boundary: Boundary::End,
                } if key == first => {
                    assert!(seen);
                    let status = Status::from_fields(head.fields()).map_err(Error::Rpc)?;
                    assert_eq!(status.code(), Code::ResourceExhausted);
                    return peer.try_send(first, &[], Boundary::End);
                }
                Event::PrefaceComplete | Event::SettingsApplied | Event::SettingsAck => {}
                _ => return Err(Error::MissingHeaders),
            }
        }
    }

    pub fn try_exhaust(
        peer: &mut Peer<'_, '_, impl io::Read + io::Write>,
    ) -> Result<Vec<u8>, Error> {
        use sark_h2::conn::event::Event;

        peer.try_settings()?;
        let mut fields = HEADERS.to_vec();
        fields.push(Entry::new(
            literal!(Lower::try_bytes(b"x-duplex-header")),
            literal!(Value::try_bytes(b"window")),
        ));
        let id = peer
            .client
            .egress()
            .request(fields, Boundary::End)
            .map_err(Error::Connection)?;
        let mut input = [0; 16 << 10];
        let mut held = Vec::new();
        let mut rest = WINDOW;
        let mut seen = false;
        loop {
            match peer.try_next(&mut input)? {
                Event::SettingsAck => {}
                Event::Head {
                    stream_id: key,
                    head,
                    boundary: Boundary::More,
                } if key == id => {
                    assert!(!mem::replace(&mut seen, true));
                    assert!(
                        head.fields()
                            .iter()
                            .any(|f| f.name == b":status" && f.value == b"200")
                    );
                }
                Event::Data {
                    stream_id: key,
                    data,
                    boundary,
                } if key == id => {
                    assert!(seen);
                    for chunk in data.chunks() {
                        let (part, tail) = rest.split_at(chunk.len());
                        assert_eq!(part, chunk);
                        rest = tail;
                    }
                    Peer::new(&mut held, peer.client).try_flush()?;
                    if boundary == Boundary::End {
                        assert!(rest.is_empty() && !held.is_empty());
                        return Ok(held);
                    }
                }
                _ => return Err(Error::MissingHeaders),
            }
        }
    }

    pub fn try_resume(
        peer: &mut Peer<'_, '_, impl io::Read + io::Write>,
        held: &[u8],
    ) -> Result<(), Error> {
        use sark_h2::frame::Ack;

        peer.client.ping(*b"no-grant").map_err(Error::Connection)?;
        let event::Event::Ping {
            ack: Ack::Complete,
            opaque,
        } = peer.try_next(&mut [0; 4096])?
        else {
            return Err(Error::MissingHeaders);
        };
        assert_eq!(&opaque, b"no-grant");
        peer.socket.write_all(held).map_err(Error::Io)?;
        peer.socket.flush().map_err(Error::Io)
    }

    pub fn try_rejected(peer: &mut Peer<'_, '_, impl io::Read + io::Write>) -> Result<(), Error> {
        for (path, status) in [
            (literal!(Value::try_bytes(STREAM)), b"415"),
            (literal!(Value::try_bytes(b"/absent")), b"404"),
        ] {
            let mut fields = DOTTED;
            fields[0] = Entry::pseudo(Pseudo::Path, path);
            let id = peer
                .client
                .egress()
                .request(fields, Boundary::End)
                .map_err(Error::Connection)?;
            let (head, _) = peer.try_response(id)?;
            assert!(
                head.iter()
                    .any(|f| f.name == b":status" && f.value.as_slice() == status)
            );
            assert!(head.iter().all(|f| f.name != b"grpc-status"));
        }
        for (timeout, code) in [
            (literal!(Value::try_bytes(b"0S")), b"4"),
            (literal!(Value::try_bytes(b"1?")), b"3"),
        ] {
            let mut fields = UNARY_HEAD;
            fields[5] = Entry::new(literal!(Lower::try_bytes(b"grpc-timeout")), timeout);
            let id = peer
                .client
                .egress()
                .request(fields, Boundary::End)
                .map_err(Error::Connection)?;
            let event::Event::Head {
                stream_id: key,
                head,
                boundary,
            } = peer.try_next(&mut [0; 4096])?
            else {
                return Err(Error::MissingHeaders);
            };
            assert_eq!(key.id(), id);
            Self::refusal(&head, boundary, code);
        }
        Ok(())
    }
}

pub struct State(pub Cell<usize>, pub bool);

pub struct WireFaults<'a> {
    pub exchanges: &'a Cell<Option<u32>>,
    pub opens: &'a Cell<usize>,
    pub terminals: &'a Cell<Result<usize, &'a str>>,
}

impl<'d> Sink<Id<'d, KeyTag<2>>, Key, conn::Error> for WireFaults<'_> {
    fn report<A: fmt::Debug + ?Sized>(
        &mut self,
        event: Event<'_, Id<'d, KeyTag<2>>, Key, conn::Error, A>,
    ) {
        match event {
            Event::Failure(..) => self.terminals.set(
                self.terminals
                    .get()
                    .and(Err("unexpected H2 task wire failure")),
            ),
            Event::Closed(_, close) => {
                assert!(self.exchanges.replace(Some(close.exchanges)).is_none());
                assert_eq!(close.credit, 0);
                assert!(close.owners.is_empty(), "{close:?}");
            }
        }
    }
}

impl<'d> link::Wire<'d, Tls<rustls::ServerConnection>, KeyTag<2>, runtime::Build<task::Build>>
    for WireFaults<'_>
{
    fn open<'w>(&mut self, cause: open::Error<'w, Tls<rustls::ServerConnection>>)
    where
        'd: 'w,
    {
        let cause = cause.into_cause();
        assert!(
            matches!(
                cause,
                dope_tls::Error::Tls(rustls::Error::BadMaxFragmentSize)
            ),
            "{cause:?}"
        );
        self.opens.set(self.opens.get() + 1);
    }

    fn wire<'w>(
        &mut self,
        id: Id<'d, KeyTag<2>>,
        cause: terminal::Error<'w, Tls<rustls::ServerConnection>>,
    ) where
        'd: 'w,
    {
        assert_eq!(id.index().get(), 0);
        let (cause, closing) = cause.into_parts();
        assert!(
            matches!(
                &cause,
                dope_tls::Error::Io(error)
                    if error.kind() == io::ErrorKind::UnexpectedEof
            ),
            "{cause:?}"
        );
        assert!(closing.is_none(), "{closing:?}");
        self.terminals
            .set(self.terminals.get().map(|count| count + 1));
    }

    fn construction(&mut self, _: runtime::Build<task::Build>) {
        self.terminals.set(
            self.terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
    }
}

pub struct MixedFaults<'a> {
    pub closed: &'a Cell<bool>,
    pub terminal: &'a Cell<Result<Option<bool>, String>>,
    pub pressure: bool,
}

impl<'d> Sink<Id<'d, KeyTag<2>>, Key, conn::Error> for MixedFaults<'_> {
    fn report<A: fmt::Debug + ?Sized>(
        &mut self,
        event: Event<'_, Id<'d, KeyTag<2>>, Key, conn::Error, A>,
    ) {
        let (scope, cause) = match event {
            Event::Failure(scope, cause) => (scope, cause),
            Event::Closed(_, close) => {
                assert!(!self.closed.replace(true));
                let reason = if self.pressure {
                    Stated::Protocol
                } else {
                    Stated::Timeout
                };
                assert_eq!(close.reason, reason.into());
                assert_eq!(close.exchanges, u32::from(self.pressure));
                assert_eq!(close.credit, 0);
                assert!(close.owners.is_empty(), "{close:?}");
                return;
            }
        };
        let previous = self.terminal.replace(Ok(None));
        self.terminal.set(match (scope, self.pressure, &cause) {
            (Scope::Connection(_), false, Cause::Protocol(conn::Error::CriticalDeadline))
            | (
                Scope::Connection(_),
                true,
                Cause::Protocol(conn::Error::HeaderDecodeFull(Full {
                    used: 1,
                    added: (),
                    limit: 1,
                })),
            ) => match previous {
                Ok(None) => Ok(Some(false)),
                Ok(Some(_)) => Err("duplicate mixed terminal".to_owned()),
                error => error,
            },
            (Scope::Exchange(_), ..) => previous.and(Err(format!("mixed response: {cause:?}"))),
            _ => previous.and(Err(format!("mixed drive: {cause:?}"))),
        });
    }
}

impl<'d>
    link::Wire<
        'd,
        Tls<rustls::ServerConnection>,
        KeyTag<2>,
        runtime::Build<task::Build<state::Error>>,
    > for MixedFaults<'_>
{
    fn open<'w>(&mut self, cause: open::Error<'w, Tls<rustls::ServerConnection>>)
    where
        'd: 'w,
    {
        let previous = self.terminal.replace(Ok(None));
        self.terminal
            .set(previous.and(Err(format!("mixed TLS open: {:?}", cause.into_cause()))));
    }

    fn wire<'w>(
        &mut self,
        _: Id<'d, KeyTag<2>>,
        cause: terminal::Error<'w, Tls<rustls::ServerConnection>>,
    ) where
        'd: 'w,
    {
        let previous = self.terminal.replace(Ok(None));
        self.terminal
            .set(previous.and(Err(format!("mixed wire: {:?}", cause.into_parts().0))));
    }

    fn construction(&mut self, cause: runtime::Build<task::Build<state::Error>>) {
        assert!(
            matches!(
                cause,
                runtime::Build::Deadlines(
                    heap::Error::Allocation { capacity, error: alloc::Exhausted, .. }
                ) if capacity.raw() == 2
            ),
            "{cause:?}"
        );
        let previous = self.terminal.replace(Ok(None));
        self.terminal.set(match previous {
            Ok(None) => Ok(Some(true)),
            Ok(Some(_)) => Err("duplicate mixed terminal".to_owned()),
            error => error,
        });
    }
}

pub struct Deadlines(pub Config, pub bool);

impl<'d> Policy<'d, Key, Critical<'d>> for Deadlines {
    type State = Control<'d, Key, Critical<'d>>;

    fn try_state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error> {
        if self.1 {
            Tracker::fail_after(0, || self.0.try_state(capacity))
        } else {
            self.0.try_state(capacity)
        }
    }

    fn controller(state: &mut Self::State) -> Option<&mut Self::State> {
        Some(state)
    }
}

#[sark_fiber::handler]
pub(crate) async fn shared(request: DuplexReq, state: &State) -> Fixed<'d> {
    let marker = request.marker.as_slice();
    if marker == b"window" {
        return Fixed::ok(WINDOW);
    }
    if !marker.is_empty() {
        drop(request);
        PollFn::new(|_| Poll::<()>::Pending).await;
    }
    Yield::new().await;
    state.reply()
}

#[sark_fiber::handler]
pub(crate) async fn dotted(request: DuplexReq, state: &State) -> Fixed<'d> {
    assert_eq!(request.marker.as_ref(), b"\x80");
    Yield::new().await;
    state.reply()
}

impl State {
    fn reply<'d>(&self) -> Fixed<'d> {
        self.0.set(self.0.get() + 1);
        Fixed::ok(RESPONSE)
    }
}

#[sark_fiber::duplex]
pub(crate) fn half_close<'state>(_: Connect, state: &'state State) -> DuplexEcho<'state> {
    if state.1 {
        DuplexEcho::Late
    } else {
        DuplexEcho::Wait
    }
}

sark_fiber::define_route! {
    #[grpc]
    pub(crate) Shared: State => {
        GET "/shared" => request(header) async(capacity = 1, body = discarded) shared,
        POST "/benchmark.BenchmarkService/GetSum" => request(header) async(capacity = 1, body = discarded) dotted,
        CONNECT "*" => half_close,
    }
}

#[repr(transparent)]
pub struct Rpc(request::Head);

impl Fallback for Rpc {
    fn is_route(path: &[u8]) -> bool {
        matches!(path, UNARY | STREAM)
    }
}

impl<'d> call::Application<'d> for Rpc {
    type Unary = [u8; 0];
    type Producer = iter::RepeatN<[u8; 0]>;
    type Trailers = metadata::Decoded;

    fn route(head: request::Head) -> Result<Self, Code> {
        if Self::is_route(head.path()) {
            Ok(Self(head))
        } else {
            Err(Code::Unimplemented)
        }
    }

    fn respond_call(
        &self,
        request: message::Frame<'d>,
        trailers: &mut Self::Trailers,
    ) -> Result<call::Response<Self::Unary, Self::Producer>, Code> {
        let head = self.0.metadata();
        let trailers = mem::take(trailers);
        let trailers = trailers.view();
        assert_eq!(
            head.values(b"x-request").next(),
            Some(b"request-only".as_slice())
        );
        assert_eq!(head.values(b"x-request-tail").next(), None);
        assert_eq!(trailers.values(b"x-request").next(), None);
        assert_eq!(
            trailers.values(b"x-request-tail").next(),
            Some(b"tail-only".as_slice())
        );
        request.decode::<()>()?;
        if self.0.path() == UNARY {
            return Ok(call::Response::Unary([]));
        }
        let count = match head.values(b"x-count").next() {
            Some(b"3") => 3,
            Some(b"0") => 0,
            _ => return Err(Code::InvalidArgument),
        };
        Ok(call::Response::Stream(iter::repeat_n([], count)))
    }
}

pub const LISTENER: Prepared<tcp::Tcp> = Prepared {
    bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    connections: Capacity::fixed::<1>(),
    per_ip: None,
    direct_flights: Flights::Minimum,
    backlog: socket::Backlog::fixed::<1>(),
    stream: tcp::StreamConfig {
        recv_buffer_size: None,
        send_buffer_size: None,
        no_delay: None,
        keep_alive: None,
        keep_alive_idle: None,
        keep_alive_interval: None,
        keep_alive_retries: None,
    },
    transport: socket::Config::for_tcp(Some(socket::Reuse::Address), None),
    egress: egress::Config::DEFAULT,
};

pub const RECEIVE: settings::Receive = settings::Receive::fixed::<64, { 32 << 10 }>();
