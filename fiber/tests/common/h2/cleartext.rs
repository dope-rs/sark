use std::{cell::Cell, convert::Infallible, io::Read as _, net::TcpStream, num::NonZero, time::Duration};

use dope::core::driver::life::creation::Attempt;
use dope::core::driver::life::domain::Teardown;
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::core::io::socket::Listener;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::{listener as native, wire};
use dope::manifold::network::wire::domain;
use dope::core::{executor};
use dope::core::executor::session;
use dope::core::topology::lending;
use dope::runtime::random::HashState;
use dope_fiber::task::storage::scope::Brand;
use dope_test::scope::Run;
use o3::buffer::hold::limits::Bound;
use sark_core::manifold::stream::{Boundary, Section};
use sark_fiber::Config;
use sark_grpc::server::{
    Bank,
    config::Limits,
    runtime::{run, state::{Error, Store, active, storage::raw::Lazy}},
    service::{self, handler, timers},
};
use sark_grpc::{Code, Status, metadata::Metadata, protocol::request};
use sark_h2::{ClientRole, conn::{DataOutcome, event::Event, machine::Connection}};
use sark_h2::server::runtime;

use super::peer;
use crate::common::{
    route::body::tunnels::{ConnectDispatch, Duplex, Snapshot, State},
    server::{self},
};


#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unexpected {
    Response,
    Diagnostic,
    Output,
    Drive,
}

struct Construction<'a>(&'a Cell<Result<usize, Unexpected>>);

impl<'d> sark_h2::server::app::Response<native::conn::Id<'d, KeyTag<0>>> for Construction<'_> {
    fn response(&mut self, _: native::conn::Id<'d, KeyTag<0>>, _: sark_h2::stream::Key, _: &dyn std::fmt::Debug) {
        self.0.set(self.0.get().and(Err(Unexpected::Response)));
    }
}

impl<'d> sark_h2::server::app::Diagnostic<
    sark_grpc::server::runtime::run::Failure, native::conn::Id<'d, KeyTag<0>>,
> for Construction<'_> {
    fn diagnostic(
        &mut self, _: native::conn::Id<'d, KeyTag<0>>,
        _: sark_h2::server::app::Error<sark_grpc::server::runtime::run::Failure>,
    ) {
        self.0.set(self.0.get().and(Err(Unexpected::Diagnostic)));
    }
}

impl<'d> runtime::app::Fault<
    'd, wire::Identity, sark_grpc::server::runtime::run::Failure,
    KeyTag<0>, runtime::Build<Error>,
> for Construction<'_> {
    fn open<'w>(&mut self, cause: wire::open::Error<'w, wire::Identity>)
    where 'd: 'w {
        cause.eliminate()
    }

    fn wire<'w>(&mut self, _: native::conn::Id<'d, KeyTag<0>>, cause: wire::terminal::Error<'w, wire::Identity>)
    where 'd: 'w {
        cause.eliminate()
    }

    fn construction(&mut self, cause: runtime::Build<Error>) {
        assert!(matches!(cause, runtime::Build::App(Error::Connections { capacity }) if capacity.get() == 1));
        self.0.set(match self.0.get() {
            Ok(count) => Ok(count + 1),
            error @ Err(_) => error,
        });
    }

    fn output(&mut self, _: native::conn::Id<'d, KeyTag<0>>, _: runtime::output::Failure) {
        self.0.set(self.0.get().and(Err(Unexpected::Output)));
    }

    fn failed(
        &mut self, _: native::conn::Id<'d, KeyTag<0>>,
        cause: sark_h2::server::app::Error<sark_grpc::server::runtime::run::Failure>,
    ) -> sark_h2::frame::numbers::ErrorCode {
        let code = sark_h2::frame::numbers::ErrorCode::from(&cause);
        self.0.set(self.0.get().and(Err(Unexpected::Drive)));
        code
    }
}

struct OwnedRpc;

pub fn check_owned_reply<'d>(
    client: &mut Connection<'d, ClientRole>,
    socket: &mut TcpStream,
) -> Result<(), Event<'d>> {
    let metadata = Metadata::new();
    let fields = request::Fields::new(super::tls::UNARY, Some(b"localhost"), &metadata)
        .expect("gRPC fields");
    let rpc = client.streams().headers().request(fields, Boundary::More).expect("RPC");
    let sent = client.streams().try_send(rpc, &[0; 5], Boundary::End).expect("message");
    assert!(matches!(sent, DataOutcome::Sent(bytes) if bytes.get() == 5));
    peer::flush(client, socket).expect("request");
    let mut body = Vec::new();
    let mut status = None;
    let mut input = [0; 4096];
    while status.is_none() {
        let read = socket.read(&mut input).expect("gRPC response");
        assert_ne!(read, 0);
        client.ingress().ingest(&input[..read]).expect("H2 ingress");
        while let Some(event) = client.ingress().poll_event() {
            match event {
                Event::Headers { stream_id, head, section, boundary } => {
                    assert_eq!(stream_id.id(), rpc);
                    match section {
                        Section::Initial => assert_eq!(head.fields().get(b":status"), Some(b"200".as_slice())),
                        Section::Trailing => {
                            assert_eq!(boundary, Boundary::End);
                            let code = Status::from_fields(head.fields()).expect("status").code();
                            assert!(status.replace(code).is_none());
                        }
                    }
                }
                Event::Data { stream_id, data, .. } => {
                    assert_eq!(stream_id.id(), rpc);
                    for bytes in data.segments() {
                        body.extend_from_slice(bytes);
                    }
                }
                Event::PrefaceComplete | Event::SettingsApplied | Event::SettingsAck => {}
                event => return Err(event),
            }
        }
        peer::flush(client, socket).expect("acknowledgments");
    }
    assert_eq!(status, Some(Code::Ok));
    assert_eq!(body, [0, 0, 0, 0, 2, 8, 1]);
    Ok(())
}

impl<'r, 'd, O> run::Business<'r, 'd, O> for OwnedRpc {
    type Call = ();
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
        start: run::Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        start.finish((), Some(head), handler::Production::Idle);
    }

    fn request(
        &mut self,
        _: &mut sark_h2::server::app::Turn<'_, '_, 'd, O>,
        _: active::Entry<'r>,
        _: &mut (),
        _: service::Request<'_, 'd>,
        response: &mut service::Response<'_>,
    ) -> handler::Production {
        response.push_message(vec![8, 1]);
        handler::Production::Idle
    }

    fn completed(&mut self, proof: Infallible, _: &mut (), _: &mut service::Response<'_>) {
        match proof {}
    }
}

pub fn run(
    context: impl executor::Build<Shutdown: executor::Startup<Error: std::fmt::Debug>>,
    listener: Listener,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) -> Result<(Snapshot, usize), Unexpected> {
    let plan = server::Plan::new(listener.local_addr(), Duration::from_secs(2))
        .build()
        .gated_scoped();
    let mut reports = server::Plan::try_reports(&plan).expect("claims");
    let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("resources");
    let bank = Bank::try_new(NonZero::new(1).expect("one connection"), Limits::default())
        .expect("gRPC bank");
    let counters = Duplex::default();
    let state = State {
        counters: &counters,
        finish_output_on_input: false,
        hold_output_on_finish: false,
    };
    let failed = Cell::new(Ok(0));
    let mut done = session::Completion::new();
    let mut attempt = Attempt::new();
    let generation = match context.try_build(&mut attempt, layout) {
        Ok(generation) => generation,
        Err(cause) => terminal(&("driver creation", cause.kind())),
    };
    let mut teardown = Teardown::default();
    let result = executor::enter(
        generation, &mut teardown, (),
        Run::new(|_, mut session| Brand::with(|brand| {
            let protocol = sark_h2::server::Plan::new(
                super::server::CONFIG, settings::Receive::fixed::<64, { 32 << 10 }>(),
            ).expect("H2 limits");
            let h2 = runtime::app::App::<KeyTag<0>, _, wire::Identity, _>::new(
                run::Application::new(OwnedRpc, &bank), protocol, Construction(&failed),
            ).expect("H2 app");
            let hash = HashState::new(&session.driver(), native::Domain::for_listener(0));
            let (prepared, deadline) = plan.prepare_in(
                domain::Local::new(wire::Identity), &clock, hash, &mut session.driver(),
            ).expect("listener and Date preparation");
            let binding = prepared.binding(session.driver().driver_ref());
            let budget = Budget::new(Bound::new(4096), 0);
            let h1 = ConnectDispatch::try_new(
                brand, &state, Config::new(server::MAX_CONNECTIONS).with_budget(budget),
                binding, deadline, &clock,
            ).expect("HTTP app");
            let app = h2.cleartext(h1, budget);
            let mut watch = native::Watch::new();
            let outcome = {
                let (watch, wait) = watch.split();
                let root = prepared.build(app, watch, &mut session.driver()).expect("combined listener");
                session.with_quiesce(&mut done, root, Duration::from_secs(2), |app| app.drive_until(wait))
            };
            let outcome = watch.finish::<Infallible, _, _>(outcome.map_err(lending::Error::Run));
            match &outcome {
                Ok(Ok(_)) => {}
                Ok(Err(cause)) => terminal(&("drive", cause)),
                Err(lending::Error::Run(cause)) => terminal(&("session", cause.cause())),
                Err(lending::Error::Build(never)) => match *never {},
            }
            drop(outcome);
            assert!(watch.error().is_none(), "listener accept");
        })),
        &mut reports,
    );
    result.as_ref().map_err(|error| error.cause()).expect("driver retirement");
    assert!(
        reports.events().expect("retirement").is_empty(),
        "{reports:?}"
    );
    Ok((counters.snapshot(), failed.get()?))
}

sark_fiber::define_cleartext_route! {
    PlainDispatch: () => {
        GET "/hello" => crate::common::route::glue::hello::gzip,
    }
}

pub fn run_plain(
    context: impl executor::Build<Shutdown: executor::Startup<Error: std::fmt::Debug>>,
    listener: Listener,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) {
    let plan = server::Plan::new(listener.local_addr(), Duration::from_secs(2)).build().scoped::<true>();
    let mut reports = server::Plan::try_reports(&plan).expect("claims");
    let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("resources");
    let bank = Bank::try_new(NonZero::new(1).expect("one connection"), Limits::default())
        .expect("gRPC bank");
    let mut done = session::Completion::new();
    let mut attempt = Attempt::new();
    let generation = match context.try_build(&mut attempt, layout) {
        Ok(generation) => generation,
        Err(cause) => terminal(&("driver creation", cause.kind())),
    };
    let mut teardown = Teardown::default();
    let result = executor::enter(
        generation, &mut teardown, (),
        Run::new(|_, mut session| {
            let protocol = sark_h2::server::Plan::new(
                super::server::CONFIG, settings::Receive::fixed::<64, { 32 << 10 }>(),
            ).expect("H2 limits");
            let h2 = runtime::app::App::<KeyTag<0>, _, wire::Identity, _>::new(
                run::Application::new(OwnedRpc, &bank), protocol, native::handler::failures::Close,
            ).expect("H2 app");
            let hash = HashState::new(&session.driver(), native::Domain::for_listener(0));
            let (prepared, deadline) = plan.prepare_in(
                domain::Local::new(wire::Identity), &clock, hash, &mut session.driver(),
            ).expect("listener and Date preparation");
            let binding = prepared.binding(session.driver().driver_ref());
            let budget = Budget::new(Bound::new(4096), 0);
            let h1 = PlainDispatch::try_new(
                &(), Config::new(server::MAX_CONNECTIONS),
                binding, deadline, &clock,
            ).expect("HTTP app");
            let app = h2.cleartext(h1, budget);
            let mut watch = native::Watch::new();
            let outcome = {
                let (watch, wait) = watch.split();
                let root = prepared.build(app, watch, &mut session.driver()).expect("combined listener");
                session.with_quiesce(&mut done, root, Duration::from_secs(2), |app| app.drive_until(wait))
            };
            let outcome = watch.finish::<Infallible, _, _>(outcome.map_err(lending::Error::Run));
            match &outcome {
                Ok(Ok(_)) => {}
                Ok(Err(cause)) => terminal(&("drive", cause)),
                Err(lending::Error::Run(cause)) => terminal(&("session", cause.cause())),
                Err(lending::Error::Build(never)) => match *never {},
            }
            drop(outcome);
            assert!(watch.error().is_none(), "listener accept");
        }),
        &mut reports,
    );
    result.as_ref().map_err(|error| error.cause()).expect("driver retirement");
    assert!(reports.events().expect("retirement").is_empty(), "{reports:?}");
}
