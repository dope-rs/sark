use sark_core::life::exchange;
use std::{
    cell::Cell,
    convert::Infallible,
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
        executor::task::PollFn,
        io::socket,
    },
    manifold::network::{
        listener::{
            config::{Flights, Prepared},
            conn::Id,
        },
        wire::{open, terminal},
    },
    net::{link::egress, tcp},
};
use dope_test::{alloc::Tracker, fibers::Yield};
use dope_tls::{rustls, tls::Tls};
use o3::{
    alloc,
    base::cell::region,
    depot::{capacity, heap, index::set},
    mem::slot,
};
use sark_core::{
    deadline::config::Config,
    manifold::{schedule, stream::Boundary},
};
use sark_grpc::{
    Code, metadata,
    protocol::request,
    server::{
        call,
        config::{Call, Limits},
        runtime::{run, state},
    },
};
use sark_h2::{
    conn::{self, DataBlock},
    frame::numbers::ErrorCode,
    server::{
        app::{self, Fault},
        runtime,
        task::{
            self,
            timers::{Controller, Policy},
        },
    },
    stream::Key,
};
use sark_http::{
    field::{self, Entry, Pseudo, Value},
    payload::{fixed, response::status},
};

use crate::common::{
    h2::apps::{DuplexEcho, DuplexReq},
    route::body::tunnels::Connect,
};

pub const RESPONSE: &[u8] = b"shared async route";
pub const UNARY: &[u8] = b"/benchmark.BenchmarkService/GetSum";
pub const STREAM: &[u8] = b"/benchmark.BenchmarkService/StreamSum";
pub const HEADERS: [Entry<'static>; 4] = [
    Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"GET"))),
    Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"https"))),
    Entry::pseudo(Pseudo::Path, field::literal!(Value::try_bytes(b"/shared"))),
    Entry::pseudo(
        Pseudo::Authority,
        field::literal!(Value::try_bytes(b"localhost")),
    ),
];

pub struct State(pub Cell<usize>, pub bool);

pub struct WireFaults<'a> {
    pub opens: &'a Cell<usize>,
    pub terminals: &'a Cell<Result<usize, &'a str>>,
}

impl<'d> app::Response<exchange::Id<Id<'d, KeyTag<2>>, Key>> for WireFaults<'_> {
    type Target = Self;

    fn target(&mut self) -> Option<&mut Self> {
        Some(self)
    }

    fn response<E: fmt::Debug + ?Sized>(
        target: &mut Self::Target,
        _: exchange::Id<Id<'d, KeyTag<2>>, Key>,
        _: &E,
    ) {
        target.terminals.set(
            target
                .terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
    }
}

impl<'d> app::Diagnostic<Infallible, Id<'d, KeyTag<2>>> for WireFaults<'_> {
    fn diagnostic(&mut self, _: Id<'d, KeyTag<2>>, _: app::Error<Infallible>) {
        self.terminals.set(
            self.terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
    }
}

impl<'d> app::Response<Id<'d, KeyTag<2>>> for WireFaults<'_> {
    type Target = Self;

    fn target(&mut self) -> Option<&mut Self> {
        Some(self)
    }

    fn response<E: fmt::Debug + ?Sized>(target: &mut Self::Target, _: Id<'d, KeyTag<2>>, _: &E) {
        target.terminals.set(
            target
                .terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
    }
}

impl<'d>
    Fault<'d, Tls<rustls::ServerConnection>, Infallible, KeyTag<2>, runtime::Build<task::Build>>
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

    fn failed(&mut self, _: Id<'d, KeyTag<2>>, cause: app::Error<Infallible>) -> ErrorCode {
        self.terminals.set(
            self.terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
        ErrorCode::from(&cause)
    }
}

pub struct MixedFaults<'a> {
    pub terminal: &'a Cell<Result<Option<bool>, String>>,
    pub pressure: bool,
}

impl<'d> app::Response<exchange::Id<Id<'d, KeyTag<2>>, Key>> for MixedFaults<'_> {
    type Target = Self;

    fn target(&mut self) -> Option<&mut Self> {
        Some(self)
    }

    fn response<E: fmt::Debug + ?Sized>(
        target: &mut Self::Target,
        _: exchange::Id<Id<'d, KeyTag<2>>, Key>,
        cause: &E,
    ) {
        let previous = target.terminal.replace(Ok(None));
        target
            .terminal
            .set(previous.and(Err(format!("mixed response: {cause:?}"))));
    }
}

impl<'d> app::Diagnostic<run::Failure, Id<'d, KeyTag<2>>> for MixedFaults<'_> {
    fn diagnostic(&mut self, _: Id<'d, KeyTag<2>>, cause: app::Error<run::Failure>) {
        let previous = self.terminal.replace(Ok(None));
        self.terminal
            .set(previous.and(Err(format!("mixed drive: {cause:?}"))));
    }
}

impl<'d> app::Response<Id<'d, KeyTag<2>>> for MixedFaults<'_> {
    type Target = Self;

    fn target(&mut self) -> Option<&mut Self> {
        Some(self)
    }

    fn response<E: fmt::Debug + ?Sized>(
        target: &mut Self::Target,
        _: Id<'d, KeyTag<2>>,
        cause: &E,
    ) {
        let previous = target.terminal.replace(Ok(None));
        target
            .terminal
            .set(previous.and(Err(format!("mixed output: {cause:?}"))));
    }
}

impl<'d>
    Fault<
        'd,
        Tls<rustls::ServerConnection>,
        run::Failure,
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

    fn failed(&mut self, _: Id<'d, KeyTag<2>>, cause: app::Error<run::Failure>) -> ErrorCode {
        let previous = self.terminal.replace(Ok(None));
        self.terminal.set(match (self.pressure, &cause) {
            (false, app::Error::Connection(conn::Error::CriticalDeadline))
            | (
                true,
                app::Error::Connection(conn::Error::HeaderDecodeFull {
                    used: 1,
                    limit: 1,
                }),
            ) => match previous {
                Ok(None) => Ok(Some(false)),
                Ok(Some(_)) => Err("duplicate mixed terminal".to_owned()),
                error => error,
            },
            _ => previous.and(Err(format!("mixed drive: {cause:?}"))),
        });
        ErrorCode::from(&cause)
    }
}

pub struct Deadlines(pub Config, pub bool);

impl<'d> Policy<'d> for Deadlines {
    const ENABLED: bool = true;
    type State = Controller<'d>;

    fn state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error> {
        if self.1 {
            Tracker::fail_after(0, || self.0.state(capacity))
        } else {
            self.0.state(capacity)
        }
    }

    fn controller<'a>(&self, state: &'a mut Self::State) -> Option<&'a mut Controller<'d>> {
        self.0.controller(state)
    }
}

#[sark_fiber::response(raw)]
pub struct Reply<'d> {
    status: status::Code,
    body: fixed::Body<'d>,
}

#[sark_fiber::handler]
pub(crate) async fn shared(request: DuplexReq, state: &State) -> Reply<'d> {
    if !request.marker.is_empty() {
        drop(request);
        PollFn::new(|_| Poll::<()>::Pending).await;
    }
    Yield::new().await;
    state.0.set(state.0.get() + 1);
    Reply {
        status: status::Code::OK,
        body: fixed::Body::new(RESPONSE),
    }
}

#[sark_fiber::duplex]
pub(crate) fn half_close(_: Connect, state: &State) -> DuplexEcho {
    DuplexEcho(if state.1 { 1 } else { 3 })
}

sark_fiber::define_route! {
    #[grpc]
    pub(crate) Shared: State => {
        GET "/shared" => request(header) async(capacity = 1, body = discarded) shared,
        CONNECT "*" => half_close,
    }
}

pub struct Rpc;

// SAFETY: the native issuer pairs each selected call with its ready entry and IO root;
// respond consumes the original Input and returns the selected output initialized.
unsafe impl<'d> call::raw::Application<'d> for Rpc {
    type Call = call::raw::State<
        'd,
        request::Head,
        iter::Take<iter::Repeat<[u8; 0]>>,
        Code,
        metadata::Decoded,
    >;

    unsafe fn begin_call<'id>(
        head: request::Head,
        limits: &Limits,
        call: region::Value<
            region::Identity<'id>,
            slot::Occupied<'_, schedule::Vacant<'_, Key, Self::Call, DataBlock, 7>>,
        >,
        ready: region::Value<
            region::Identity<'id>,
            set::Entry<&'_ set::State<Call, usize, 3>, Call, usize, 3>,
        >,
        boundary: Boundary,
    ) {
        if head.path() != UNARY && head.path() != STREAM {
            drop(head);
            // SAFETY: this original call vacancy has no input payload.
            unsafe { Self::Call::reject(call, Code::Unimplemented) };
            return;
        }
        // SAFETY: retain this Head and initialize Input in the original call.
        unsafe { Self::Call::begin(call, head, limits.bytes(), boundary, ready) };
    }

    unsafe fn respond_call<'id>(
        mut call: region::Value<region::Identity<'id>, slot::raw::Vacant<'_, Self::Call>>,
        mut ready: region::Value<
            region::Identity<'id>,
            set::Entry<&'_ set::State<Call, usize, 3>, Call, usize, 3>,
        >,
        mut io: region::Value<region::Identity<'id>, &'_ mut state::raw::Io<'d>>,
        limits: &Limits,
    ) {
        let head = unsafe { Self::Call::route(&mut call) };
        let trailers = mem::take(unsafe { Self::Call::trailers(&mut call) });
        assert_eq!(
            head.metadata().values(b"x-request").next(),
            Some(b"request-only".as_slice())
        );
        assert_eq!(head.metadata().values(b"x-request-tail").next(), None);
        assert_eq!(trailers.values(b"x-request").next(), None);
        assert_eq!(
            trailers.values(b"x-request-tail").next(),
            Some(b"tail-only".as_slice())
        );
        let result = match unsafe { Self::Call::complete::<()>(&mut call, &mut ready, &mut io) } {
            Ok(()) => {
                if head.path() == UNARY {
                    drop(head);
                    drop(trailers);
                    unsafe { Self::Call::unary(&mut call, &mut io, &[0u8; 0], limits) }
                } else {
                    let (count, code) = match head.metadata().values(b"x-count").next() {
                        Some(b"3") => (3, Code::Ok),
                        Some(b"0") => (0, Code::Ok),
                        _ => (0, Code::InvalidArgument),
                    };
                    let messages = iter::repeat([]).take(count);
                    drop(head);
                    drop(trailers);
                    match code {
                        Code::Ok => {
                            // SAFETY: Input is consumed; the same row and ready own the producer.
                            unsafe { Self::Call::stream(&mut call, messages, ready) };
                            Ok(())
                        }
                        code => Err(code),
                    }
                }
            }
            Err(code) => {
                drop(head);
                drop(trailers);
                Err(code)
            }
        };
        if let Err(code) = result {
            // SAFETY: Input is consumed; failed encoding owns no initialized output bytes.
            unsafe { Self::Call::status(&mut call, code) };
        }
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
