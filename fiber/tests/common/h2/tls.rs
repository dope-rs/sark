use std::{cell::Cell, convert::Infallible, iter, sync::Arc};

use dope::{
    core::{
        driver::{route::KeyTag, route::table::conn::Capacity, settings},
        io::socket::{self, Listener},
    },
    manifold::network::listener::config,
    net::tcp,
};
use dope_test::{alloc::Tracker, fibers::Yield};
use dope_tls::{config::raw::Identity, rustls};
use o3::depot::{capacity, heap};
use sark_grpc::{
    Code as GrpcCode, Status, encode,
    protocol::request,
    server::{
        runtime::{run::{Business, Start}, state::{Store, active, storage::raw::Lazy}},
        service::{self, handler::{self, modes, output, unary}, timers},
    },
};
use sark_h2::{
    server::{runtime::Plan, task::timers::{Controller, Policy}},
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
        dope_fiber::abi::poll_fn(|_| std::task::Poll::<()>::Pending).await;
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

impl<'r, 'd, O> Business<'r, 'd, O> for Rpc {
    type Call = Option<output::Producer<iter::Take<iter::Repeat<()>>>>;
    type Timer = timers::Off;
    type Storage = Lazy<Store<'r, 'd, Self::Call, Self::Timer>>;
    type Request = handler::Production;
    type Completion = Infallible;
    const BUFFERED: bool = true;
    const TASKS: bool = false;
    const COMPLETION: Option<Infallible> = None;

    fn start(
        &mut self,
        _: &mut sark_h2::server::app::Turn<'_, '_, 'd, O>,
        head: request::Head,
        mut start: Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        if head.path() != UNARY && head.path() != STREAM {
            start.response().finish_with(Status::from_code(GrpcCode::Unimplemented));
        }
        start.finish(None, Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self,
        _: &mut sark_h2::server::app::Turn<'_, '_, 'd, O>,
        _: active::Entry<'r>,
        call: &mut Self::Call,
        request: service::Request<'_, 'd>,
        response: &mut service::Response<'_>,
    ) -> handler::Production {
        assert_eq!(
            request.head.metadata().values(b"x-request").next(),
            Some(b"request-only".as_slice())
        );
        assert_eq!(
            request.head.metadata().values(b"x-request-tail").next(),
            None
        );
        assert_eq!(request.trailers.values(b"x-request").next(), None);
        assert_eq!(
            request.trailers.values(b"x-request-tail").next(),
            Some(b"tail-only".as_slice())
        );
        let mut codec = encode::Prost::<(), ()>::new();
        let request = match unary::decode(&mut codec, request) {
            Ok(request) => request,
            Err(status) => {
                response.finish_with(status);
                return handler::Production::Idle;
            }
        };
        if request.head.path() == UNARY {
            let mut result = modes::Response::new(());
            drop(request);
            result.apply(&mut codec, response);
            return handler::Production::Idle;
        }
        let (count, status) = match request.head.metadata().values(b"x-count").next() {
            Some(b"3") => (3, Status::ok()),
            Some(b"0") => (0, Status::ok()),
            _ => (0, Status::from_code(GrpcCode::InvalidArgument)),
        };
        let mut result = output::Response::new(iter::repeat(()).take(count));
        result.status = status;
        drop(request);
        *response.metadata_mut() = result.metadata;
        *call = Some(output::Producer::new(result.messages, result.trailers, result.status));
        handler::Production::Ready
    }

    fn produce(
        &mut self,
        call: &mut Self::Call,
        timer: &mut timers::Output<'_, 'r, 'd, Self::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState {
        match call.as_mut() {
            Some(call) => call.turn(&mut encode::Prost::<(), ()>::new(), timer, reply),
            None => handler::OutputState::Complete,
        }
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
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
