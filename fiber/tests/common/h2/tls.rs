use std::{cell::Cell, convert::Infallible, iter, sync::Arc};

use dope::{
    core::{
        driver::{route::KeyTag, route::table::conn::Capacity, settings},
        io::socket::{self, Listener},
    },
    manifold::network::{
        listener::{config, conn},
        wire,
    },
    net::tcp,
};
use dope_test::{alloc::Tracker, fibers::Yield};
use dope_tls::{
    config::raw::Identity,
    rustls,
    tls::{Tls, roles},
};
use o3::depot::{capacity, heap};
use sark_core::manifold::stream::Boundary;
use sark_grpc::{Code as GrpcCode, metadata, protocol::request, server::call};
use sark_h2::server::{
    app,
    runtime::{self, Plan},
    task::{
        self,
        timers::{Controller, Policy},
    },
};
use sark_http::{
    field::{self, Entry, Pseudo, Value},
    payload::{fixed, response::status::Code},
};

use crate::common::client::tls::SEED;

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
    pub terminals: &'a Cell<Result<usize, &'static str>>,
}

impl<'d> app::Response<conn::Id<'d, KeyTag<2>>> for WireFaults<'_> {
    fn response(
        &mut self,
        _: conn::Id<'d, KeyTag<2>>,
        _: sark_h2::stream::Key,
        _: &dyn std::fmt::Debug,
    ) {
        self.terminals.set(
            self.terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
    }
}

impl<'d> app::Diagnostic<Infallible, conn::Id<'d, KeyTag<2>>> for WireFaults<'_> {
    fn diagnostic(&mut self, _: conn::Id<'d, KeyTag<2>>, _: app::Error<Infallible>) {
        self.terminals.set(
            self.terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
    }
}

impl<'d> runtime::app::Fault<'d, Tls<roles::Server>, Infallible, KeyTag<2>, task::Build>
    for WireFaults<'_>
{
    fn open<'w>(&mut self, cause: wire::open::Error<'w, Tls<roles::Server>>)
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
        id: conn::Id<'d, KeyTag<2>>,
        cause: wire::terminal::Error<'w, Tls<roles::Server>>,
    ) where
        'd: 'w,
    {
        assert_eq!(id.index().get(), 0);
        let (cause, closing) = cause.into_parts();
        assert!(
            matches!(
                &cause,
                dope_tls::Error::Io(error)
                    if error.kind() == std::io::ErrorKind::UnexpectedEof
            ),
            "{cause:?}"
        );
        assert!(closing.is_none(), "{closing:?}");
        self.terminals
            .set(self.terminals.get().map(|count| count + 1));
    }

    fn construction(&mut self, _: task::Build) {
        self.terminals.set(
            self.terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
    }

    fn output(&mut self, _: conn::Id<'d, KeyTag<2>>, _: runtime::output::Failure) {
        self.terminals.set(
            self.terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
    }

    fn failed(
        &mut self,
        _: conn::Id<'d, KeyTag<2>>,
        cause: app::Error<Infallible>,
    ) -> sark_h2::frame::numbers::ErrorCode {
        self.terminals.set(
            self.terminals
                .get()
                .and(Err("unexpected H2 task wire failure")),
        );
        sark_h2::frame::numbers::ErrorCode::from(&cause)
    }
}

pub struct MixedFaults<'a> {
    pub terminal: &'a Cell<Result<Option<bool>, String>>,
    pub pressure: bool,
}

impl<'d> app::Response<conn::Id<'d, KeyTag<2>>> for MixedFaults<'_> {
    fn response(
        &mut self,
        _: conn::Id<'d, KeyTag<2>>,
        _: sark_h2::stream::Key,
        cause: &dyn std::fmt::Debug,
    ) {
        let previous = self.terminal.replace(Ok(None));
        self.terminal
            .set(previous.and(Err(format!("mixed response: {cause:?}"))));
    }
}

impl<'d> app::Diagnostic<sark_grpc::server::runtime::run::Failure, conn::Id<'d, KeyTag<2>>>
    for MixedFaults<'_>
{
    fn diagnostic(
        &mut self,
        _: conn::Id<'d, KeyTag<2>>,
        cause: app::Error<sark_grpc::server::runtime::run::Failure>,
    ) {
        let previous = self.terminal.replace(Ok(None));
        self.terminal
            .set(previous.and(Err(format!("mixed drive: {cause:?}"))));
    }
}

impl<'d>
    runtime::app::Fault<
        'd,
        Tls<roles::Server>,
        sark_grpc::server::runtime::run::Failure,
        KeyTag<2>,
        task::Build<sark_grpc::server::runtime::state::Error>,
    > for MixedFaults<'_>
{
    fn open<'w>(&mut self, cause: wire::open::Error<'w, Tls<roles::Server>>)
    where
        'd: 'w,
    {
        let previous = self.terminal.replace(Ok(None));
        self.terminal
            .set(previous.and(Err(format!("mixed TLS open: {:?}", cause.into_cause()))));
    }

    fn wire<'w>(
        &mut self,
        _: conn::Id<'d, KeyTag<2>>,
        cause: wire::terminal::Error<'w, Tls<roles::Server>>,
    ) where
        'd: 'w,
    {
        let previous = self.terminal.replace(Ok(None));
        self.terminal
            .set(previous.and(Err(format!("mixed wire: {:?}", cause.into_parts().0))));
    }

    fn construction(&mut self, cause: task::Build<sark_grpc::server::runtime::state::Error>) {
        assert!(
            matches!(
                cause,
                task::Build::Deadlines(
                    heap::Error::Allocation { capacity, error: o3::alloc::Exhausted, .. }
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

    fn output(&mut self, _: conn::Id<'d, KeyTag<2>>, cause: runtime::output::Failure) {
        let previous = self.terminal.replace(Ok(None));
        self.terminal
            .set(previous.and(Err(format!("mixed output: {cause:?}"))));
    }

    fn failed(
        &mut self,
        _: conn::Id<'d, KeyTag<2>>,
        cause: app::Error<sark_grpc::server::runtime::run::Failure>,
    ) -> sark_h2::frame::numbers::ErrorCode {
        let previous = self.terminal.replace(Ok(None));
        self.terminal.set(match (self.pressure, &cause) {
            (false, app::Error::Connection(sark_h2::conn::Error::CriticalDeadline))
            | (
                true,
                app::Error::Connection(sark_h2::conn::Error::HeaderDecodeFull {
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
        sark_h2::frame::numbers::ErrorCode::from(&cause)
    }
}

pub struct Deadlines(pub sark_core::deadline::config::Config, pub bool);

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
    status: Code,
    body: fixed::Body<'d>,
}

#[sark_fiber::handler]
pub async fn shared(request: super::apps::DuplexReq, state: &State) -> Reply<'d> {
    if !request.marker.is_empty() {
        drop(request);
        dope::core::executor::task::poll_fn(|_| std::task::Poll::<()>::Pending).await;
    }
    Yield::new().await;
    state.0.set(state.0.get() + 1);
    Reply {
        status: Code::OK,
        body: fixed::Body::new(RESPONSE),
    }
}

#[sark_fiber::duplex]
pub fn half_close(
    _: crate::common::route::body::tunnels::Connect,
    state: &State,
) -> super::apps::DuplexEcho {
    super::apps::DuplexEcho(if state.1 { 1 } else { 3 })
}

sark_fiber::define_route! {
    pub Shared: State => {
        GET "/shared" => request(header) async(capacity = 1, body = discarded) shared,
        CONNECT "*" => half_close,
    }
}

pub struct Rpc;

// SAFETY: the native issuer pairs each selected call with its ready entry and IO root;
// respond consumes the original Input and returns the selected output initialized.
unsafe impl<'d> sark_h2::server::app::Application<'d> for Rpc {
    type Call = call::State<
        'd,
        request::Head,
        iter::Take<iter::Repeat<[u8; 0]>>,
        GrpcCode,
        metadata::Decoded,
    >;
    type CallIo = sark_grpc::server::runtime::state::Io<'d>;
    type CallIndex = sark_grpc::server::config::Call;
    type CallHead = request::Head;
    type CallLimits = sark_grpc::server::config::Limits;

    unsafe fn begin_call<'id>(
        head: Self::CallHead,
        limits: &Self::CallLimits,
        call: app::Begin<'id, '_, '_, Self::Call>,
        ready: app::Ready<'id, '_, Self::CallIndex>,
        boundary: Boundary,
    ) {
        if head.path() != UNARY && head.path() != STREAM {
            drop(head);
            // SAFETY: this original call vacancy has no input payload.
            unsafe { call::raw::reject(call, GrpcCode::Unimplemented) };
            return;
        }
        // SAFETY: retain this Head and initialize Input in the original call.
        unsafe { call::raw::input(call, head, limits.bytes(), boundary, ready) };
    }

    unsafe fn respond_call<'id>(
        mut call: app::Slot<'id, '_, Self::Call>,
        mut ready: app::Ready<'id, '_, Self::CallIndex>,
        mut io: app::Io<'id, '_, Self::CallIo>,
        limits: &Self::CallLimits,
    ) {
        let head = unsafe { call::raw::route(&mut call) };
        let trailers = std::mem::take(unsafe { call::raw::trailers(&mut call) });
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
        let result =
            match unsafe { call::raw::complete::<(), _, _, _>(&mut call, &mut ready, &mut io) } {
                Ok(()) => {
                    if head.path() == UNARY {
                        drop(head);
                        drop(trailers);
                        unsafe { call::raw::unary(&mut call, &mut io, &[0u8; 0], limits) }
                    } else {
                        let (count, code) = match head.metadata().values(b"x-count").next() {
                            Some(b"3") => (3, GrpcCode::Ok),
                            Some(b"0") => (0, GrpcCode::Ok),
                            _ => (0, GrpcCode::InvalidArgument),
                        };
                        let messages = iter::repeat([]).take(count);
                        drop(head);
                        drop(trailers);
                        match code {
                            GrpcCode::Ok => {
                                // SAFETY: Input is consumed; the same row and ready own the producer.
                                unsafe { call::raw::stream(&mut call, messages, ready) };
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
            // Input is consumed; failed encoding owns no initialized output bytes.
            unsafe { call::raw::status(&mut call, code) };
        }
    }
}

pub fn plan(listener: Listener) -> Result<Plan<KeyTag<2>>, sark_h2::server::ConfigError> {
    Ok(Plan::new(
        config::Prepared {
            bind: listener.local_addr(),
            connections: Capacity::fixed::<1>(),
            per_ip: None,
            direct_flights: Default::default(),
            backlog: socket::Backlog::fixed::<1>(),
            stream: tcp::StreamConfig::default(),
            transport: Default::default(),
            egress: Default::default(),
        },
        settings::Receive::fixed::<64, { 32 << 10 }>(),
        super::server::CONFIG,
    )?
    .with_bound(listener))
}

pub fn server_config(
    fragment: Option<usize>,
) -> Result<Arc<rustls::ServerConfig>, dope_tls::Error> {
    let mut config = Identity::from_seed(&SEED)?.server()?;
    config.alpn_protocols.push(b"h2".to_vec());
    config.max_fragment_size = fragment;
    Ok(Arc::new(config))
}

pub fn client_config() -> Result<Arc<rustls::ClientConfig>, dope_tls::Error> {
    let key = Identity::try_public_key_from_seed(&SEED)?;
    let mut config = Identity::client(key)?;
    config.alpn_protocols.push(b"h2".to_vec());
    Ok(Arc::new(config))
}
