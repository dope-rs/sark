use o3::buffer::resident::bound;
use o3::buffer::segments;
use sark_core::manifold::{Invoke, Route};
use std::convert::Infallible;

use std::{
    cell::Cell,
    fmt,
    fs::File,
    io::{self, Write},
    net::{Ipv4Addr, SocketAddr},
    os::fd::AsFd as _,
    process::ExitCode,
};

use dope::core::BranchError;
use dope::core::driver::life::creation::Attempt;
use dope::core::driver::life::domain::Teardown;
use dope::core::driver::route::KeyTag;
use dope::core::driver::route::table::conn;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors::Claim;
use dope::core::driver::{settings, storage};
use dope::core::executor;
use dope::core::executor::session::Completion;
use dope::core::executor::{Build as _, session};
use dope::core::io::socket::option;
use dope::core::io::{Reclaimed, socket};
use dope::core::platform::affinity::Cpu;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::app::env::quota;
use dope::manifold::network::listener::config;
use dope::manifold::network::{listener, wire};
use dope::net::tcp;
use dope::runtime::process;
use dope::runtime::process::Context;
use dope::runtime::random::HashState;
use sark_h2::server::{
    Config, ConfigError, runtime,
    service::{self, Request},
};
use sark_http::{
    field,
    payload::response::{SizedStatic, dispatch, headers, status::Code},
};

const FIELDS: &[headers::Entry<'static>; 1] = &[headers::Entry::new(
    field::literal!(headers::Name::try_bytes(b"content-type")),
    field::literal!(field::Value::try_bytes(b"text/plain")),
)];

struct Echo;

impl Route<Self> for Echo {
    type Request = Request<'static>;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::AtMost<0>;
}

impl<'d, 'value> Invoke<'d, Self, &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>, Infallible>
    for Echo
{
    type Response<'req>
        = SizedStatic<'d, &'static [headers::Entry<'static>; 1], 19>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: sark_http::request::Source + 'req>(
        _: Request<'req, O, &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>>,
        _: &'state Self,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req,
    {
        SizedStatic::new(Code::OK, FIELDS, b"hello from sark-h2\n")
    }
}

type Admission = BranchError<ConfigError, Claim>;
type Execution = BranchError<Option<io::Error>, io::Error>;
type Failure = BranchError<Admission, Execution>;

fn serve<'run>(
    bind: SocketAddr,
    context: Context<'run>,
) -> Result<dope::core::executor::Requested<process::Shutdown<'run>>, Failure> {
    let plan = runtime::Plan::new(
        config::Prepared {
            bind,
            connections: conn::Capacity::fixed::<1024>(),
            per_ip: Some(quota::PerIp::fixed::<512>()),
            direct_flights: Default::default(),
            backlog: socket::Backlog::fixed::<256>(),
            stream: tcp::StreamConfig {
                no_delay: Some(option::Switch::On),
                ..Default::default()
            },
            transport: tcp::Config::for_tcp(Some(socket::Reuse::Port), None),
            egress: Default::default(),
        },
        settings::Receive::fixed::<1024, { 64 << 10 }>(),
        Config {
            max_request_body_bytes: 16 << 20,
            max_request_body_chunks: 4 << 10,
            max_connection_body_bytes: 64 << 20,
            max_connection_body_chunks: 16 << 10,
            max_outbound_bytes: 64 << 10,
        },
    )
    .map_err(|error| Failure::First(Admission::First(error)))?;
    let mut finish = Completion::new();
    let output = Cell::new(None);
    let report = |message: fmt::Arguments<'_>| {
        if let Err(error) = write(message) {
            output.set(output.take().or(Some(error)));
        }
    };
    let layout = Needs::from_tree(&plan)
        .and_then(|needs| {
            needs.apply_to(settings::Config::for_profile::<manifold::timing::Throughput>())
        })
        .map_err(|cause| Failure::First(Admission::Second(cause)))?;
    let op = Run {
        plan,
        finish: &mut finish,
    };
    let mut attempt = Attempt::new();
    let mut teardown = Teardown::default();
    let generation = match context.try_build(&mut attempt, layout) {
        Ok(generation) => generation,
        Err(cause) => {
            report(format_args!(
                "echo_server: driver creation: {:?}",
                cause.kind()
            ));
            return Err(Failure::Second(Execution::First(output.take())));
        }
    };
    let result = executor::enter(generation, &mut teardown, (), op, |reclaimed: Reclaimed| {
        report(format_args!("reclaimed completion: {reclaimed:?}"))
    });
    let done = match result {
        Ok(Ok(Ok(done))) => done,
        Ok(Ok(Err(cause))) => {
            report(format_args!("echo_server: execution: {cause:?}"));
            return Err(Failure::Second(Execution::First(output.take())));
        }
        Ok(Err(lending::Error::Build(cause))) => {
            report(format_args!("echo_server: construction: {cause:?}"));
            return Err(Failure::Second(Execution::First(output.take())));
        }
        Ok(Err(lending::Error::Run(cause))) => {
            report(format_args!("echo_server: session: {:?}", cause.cause()));
            return Err(Failure::Second(Execution::First(output.take())));
        }
        Err(cause) => {
            report(format_args!(
                "echo_server: native retirement: {:?}",
                cause.cause()
            ));
            return Err(Failure::Second(Execution::First(output.take())));
        }
    };
    match output.into_inner() {
        Some(error) => Err(Failure::Second(Execution::Second(error))),
        None => Ok(done),
    }
}

struct Run<'r> {
    plan: runtime::Plan<KeyTag<0>>,
    finish: &'r mut Completion,
}

impl<'r, Q: executor::Startup> executor::Op<(), Q> for Run<'r> {
    type Output = lending::Result<
        'r,
        manifold::BuildError<sark_h2::conn::config::Error>,
        Result<executor::Requested<Q>, listener::ExecutionError>,
        Q::Error,
    >;

    fn run<'i, 'life, 'p, 'd>(
        self,
        _: storage::Loan<'life, 'p, 'd, ()>,
        mut session: session::Session<'i, 'life, 'd, Q>,
    ) -> Self::Output
    where
        'd: 'p,
        'p: 'life,
        'life: 'i,
        Self: 'd,
        Q: 'd,
    {
        let (install, protocol) = self.plan.into_install(wire::Identity);
        let route = service::Route::<_, bound::AtMost<0>>::new(Echo);
        let app = runtime::app::App::<_, _, wire::Identity>::try_sync(
            route,
            protocol,
            listener::handler::failures::Close,
        )
        .map_err(manifold::BuildError::Factory)
        .map_err(lending::Error::Build)?;
        let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
        let prepared = install
            .prepare(hash, &mut session.driver())
            .map_err(manifold::BuildError::Create)
            .map_err(lending::Error::Build)?;
        let mut watch = listener::Watch::new();
        let completed = {
            let (watch, wait) = watch.split();
            let native = prepared
                .build(app, watch, &mut session.driver())
                .map_err(manifold::BuildError::Create)
                .map_err(lending::Error::Build)?;
            match session.admit(None) {
                Ok(session) => session.drive_until(manifold::app::Host::new(native), wait),
                Err(failed) => failed.complete(),
            }
        };
        watch.finish(completed.finish(self.finish))
    }
}

fn write(message: fmt::Arguments<'_>) -> io::Result<()> {
    let mut stderr = File::from(io::stderr().as_fd().try_clone_to_owned()?);
    writeln!(stderr, "{message}")
}

fn main() -> ExitCode {
    run().unwrap_or(ExitCode::FAILURE)
}

fn run() -> io::Result<ExitCode> {
    let port = std::env::var("PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(18080);
    let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    write(format_args!("echo_server: listening on {bind}"))?;
    let cpus = match Cpu::current() {
        Ok(cpus) => cpus,
        Err(error) => {
            write(format_args!("echo_server: CPU affinity: {error:?}"))?;
            return Ok(ExitCode::FAILURE);
        }
    };
    let runtime = match process::Process::pinned(cpus.take(1)) {
        Ok(runtime) => runtime,
        Err(error) => {
            write(format_args!("echo_server: process creation: {error:?}"))?;
            return Ok(ExitCode::FAILURE);
        }
    };
    match runtime.run([bind], serve) {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(error) => {
            for fault in error.faults() {
                write(format_args!("echo_server: process: {fault:?}"))?;
            }
            Ok(ExitCode::FAILURE)
        }
    }
}
