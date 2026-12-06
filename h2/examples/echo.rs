use clap::{Command, arg, value_parser};
use dope::core::dope_sys::io::reactor::event::Report;
use std::{
    convert::Infallible,
    fmt,
    fs::File,
    io::{self, Write},
    net::{Ipv4Addr, SocketAddr},
    os::fd::AsFd as _,
    process::ExitCode,
};

use dope::core::BranchError;
use dope::core::driver::route::KeyTag;
use dope::core::driver::route::table::conn;
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors::Claim;
use dope::core::executor::{self, Build as _, session::OBSERVE};
use dope::core::io::socket;
use dope::core::io::socket::option;
use dope::core::platform::affinity::Cpu;
use dope::core::topology::lending;
use dope::manifold::network::listener::{self, config, handler::failures};
use dope::manifold::network::wire;
use dope::manifold::{self, app::env::quota, timing};
use dope::net::tcp;
use dope::runtime::process::{self, Context};
use dope::runtime::random::HashState;
use o3::buffer::{resident::bound, segments};
use sark_core::manifold::{Invoke, Route};
use sark_core::route::Schema;
use sark_h2::server::{
    Config, ConfigError,
    runtime::{self, app},
    service::{self, Request},
};
use sark_http::{
    field::{self, storage::Lower},
    literal,
    payload::response::{self, Static, dispatch, headers::Application, status::Code},
    request,
};

const FIELDS: &[field::Entry<'static, Application>; 1] = &[field::Entry::new(
    literal!(Lower::try_header(b"content-type")),
    literal!(field::Value::try_bytes(b"text/plain")),
)];

struct Echo;

impl Route<Self> for Echo {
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
    > for Echo
{
    type Response<'req>
        = response::Output<&'d [field::Entry<'d, Application>; 1], &'d [u8; 19], Static>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: request::Source + 'req>(
        _: <Request as Schema>::View<
            'req,
            'd,
            O,
            &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        >,
        _: &'state Self,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req,
    {
        response::Output::new(Code::OK, FIELDS, b"hello from sark-h2\n")
    }
}

type Admission = BranchError<ConfigError, Claim>;
type Execution = BranchError<Option<io::Error>, io::Error>;
type Failure = BranchError<Admission, Execution>;

fn serve<'run>(
    bind: SocketAddr,
    context: Context<'run>,
) -> Result<executor::Requested<process::Shutdown<'run>>, Failure> {
    let plan = runtime::Plan::<KeyTag<0>>::new(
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
            transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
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
    let layout = Needs::from_tree(&plan)
        .and_then(|needs| needs.apply_to(settings::Config::for_profile::<timing::Throughput>()))
        .map_err(|cause| Failure::First(Admission::Second(cause)))?;
    let mut output = Output { error: None };
    let mut place = Default::default();
    let native = match context.try_build(layout, &mut place) {
        Ok(native) => native,
        Err(cause) => {
            output.write(format_args!(
                "echo_server: driver creation: {:?}",
                cause.kind()
            ));
            return Err(Failure::Second(Execution::First(output.error)));
        }
    };
    native.observe(
        (),
        plan,
        |plan, _storage, core| {
            let (install, protocol) = plan.into_install::<wire::Identity, _>(wire::Identity);
            let route = service::Route::<_, bound::AtMost<0>>::new(Echo);
            let app = app::App::try_sync(route, protocol, failures::Close)
                .map_err(manifold::BuildError::Factory)
                .map_err(lending::Error::Build)?;
            let hash = HashState::new(core.driver(), listener::Domain::for_listener(0));
            let prepared = install
                .prepare(hash, core.driver())
                .map_err(manifold::BuildError::Create)
                .map_err(lending::Error::Build)?;
            let mut watch = listener::Watch::new();
            let done = {
                let (watch, wait) = watch.split();
                let native = prepared
                    .build(app, watch, core.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(lending::Error::Build)?;
                OBSERVE.run(core, native, |app| app.drive_until(wait))
            };
            watch.finish(done).map_err(lending::Error::Run)
        },
        &mut output,
        |output, result| {
            match result {
                Ok(Ok((Ok(done), None))) => {
                    return match output.error.take() {
                        Some(error) => Err(Failure::Second(Execution::Second(error))),
                        None => Ok(done),
                    };
                }
                Ok(Ok((_, Some(cause)))) => output.write(format_args!(
                    "echo_server: session: {:?}",
                    cause.cause::<Infallible>()
                )),
                Ok(Ok((Err(cause), None))) => {
                    output.write(format_args!("echo_server: execution: {cause:?}"))
                }
                Ok(Err(lending::Error::Build(cause))) => {
                    output.write(format_args!("echo_server: construction: {cause:?}"));
                }
                Ok(Err(lending::Error::Run(cause))) => {
                    output.write(format_args!("echo_server: session: {:?}", cause.cause()));
                }
                Err((failure, _prior)) => output.write(format_args!(
                    "echo_server: native retirement: {:?}",
                    dope::core::driver::life::domain::Cause::<&Infallible>::Close {
                        storage: None,
                        failure
                    }
                )),
            }
            Err(Failure::Second(Execution::First(output.error.take())))
        },
    )
}

struct Output {
    error: Option<io::Error>,
}

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;

impl Report for Output {
    type Event = <Arena as host::raw::Drain>::Reported;

    fn report(&mut self, event: Self::Event) {
        self.write(format_args!("reclaimed completion: {event:?}"));
    }
}

impl Output {
    fn write(&mut self, message: fmt::Arguments<'_>) {
        if let Err(error) = write(message) {
            self.error.get_or_insert(error);
        }
    }
}

fn write(message: fmt::Arguments<'_>) -> io::Result<()> {
    let mut stderr = File::from(io::stderr().as_fd().try_clone_to_owned()?);
    writeln!(stderr, "{message}")
}

fn main() -> ExitCode {
    let mut args = Command::new("echo")
        .arg(
            arg!(--port <PORT>)
                .env("PORT")
                .default_value("18080")
                .value_parser(value_parser!(u16)),
        )
        .get_matches();
    match args.remove_one("port") {
        Some(port) => run(port).unwrap_or(ExitCode::FAILURE),
        None => ExitCode::FAILURE,
    }
}

fn run(port: u16) -> io::Result<ExitCode> {
    let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    write(format_args!("echo_server: listening on {bind}"))?;
    let cpus = match Cpu::current() {
        Ok(cpus) => cpus,
        Err(error) => {
            write(format_args!("echo_server: CPU affinity: {error:?}"))?;
            return Ok(ExitCode::FAILURE);
        }
    };
    let runtime = match process::Runtime::pinned(cpus.take(1)) {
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
