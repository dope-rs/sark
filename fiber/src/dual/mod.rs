use crate::{Throughput, run::Log};
use dope::{
    core::{
        BranchError,
        dope_sys::thread::affinity,
        driver::{
            self,
            life::domain,
            route::{Identity, KeyTag, table::conn::Capacity},
            settings::{self, Profile, Resource, claim, errors},
        },
        executor::{self, Build as _, Requested, session},
        platform::affinity::Cpu,
    },
    manifold::{
        app::creation,
        network::{
            listener::{self, config::Prepared, conn},
            wire::{self, domain::Owner, open, terminal},
        },
    },
    net,
    runtime::{
        process::{
            self,
            failure::{create, execute},
        },
        random::HashState,
    },
};
use dope_fiber::task::storage::fixed::schedule::queue::PrepareError;
use dope_quic::{
    dope_tls::tls::{Tls, endpoint},
    rustls::{ServerConfig, ServerConnection},
};
use o3::{
    base::{cell::region, time::Positive},
    buffer::pool::Growing,
};
use sark_core::{
    http::field::date,
    life::session::report::{Event, Sink},
    manifold::deadline::{self, config},
};
use sark_h1::server::{
    listener::{Config, bind},
    run,
};
use sark_h2::server::{
    self,
    app::link,
    runtime::{self, startup},
};
use sark_h3::manifold::server::{
    Writes,
    startup::{BindError, Plan},
};
use std::{
    cell::Cell, convert::Infallible, fmt::Debug, io, net::SocketAddr, num::NonZero,
    ops::ControlFlow, path::Path, sync::Arc, time::Duration,
};
use tls::Ext as _;
use watch::{Signal, Stop, Target};

pub mod tls;
pub mod watch;

type Key<'d, const ID: u8> = region::Seed<'d, <KeyTag<ID> as Identity>::Path>;

#[pin_project::pin_project]
#[derive(Default, dope::Application)]
#[repr(C)]
pub struct Pair<T, U> {
    #[pin]
    #[app]
    pub tcp: T,
    #[pin]
    #[app]
    pub udp: U,
}

impl<T: Resource, U: Resource> Resource for Pair<T, U> {
    type Domains = <(T, U) as Resource>::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        (&self.tcp, &self.udp).include_in(needs)
    }
}

type Wire = Tls<ServerConnection, Growing>;
type Id = KeyTag<0>;
type Plans<'g, T> = Pair<<T as Protocol>::Plan, Plan<'g, 2>>;
type Domains<'g, T> = <Plans<'g, T> as Resource>::Domains;
type Storage<T> = <<T as Protocol>::Plan as Resource>::Domains;
type Done<'r> = Requested<process::Shutdown<'r>>;

#[derive(Debug)]
pub enum Error {
    ZeroPort,
    Affinity(affinity::Error),
    Create(create::Error),
    Run(execute::Error<Infallible, Failure>),
}

#[derive(Debug)]
pub enum Failure {
    Plan(Build),
    Worker(BranchError<(Fault, Option<io::Error>), io::Error>),
}

impl From<Build> for Failure {
    fn from(cause: Build) -> Self {
        Self::Plan(cause)
    }
}

#[derive(Debug)]
pub enum Build {
    Tls(tls::Error),
    Date(date::Error),
    Owner(net::Resource),
    H2(server::ConfigError),
    Quic(tls::PlanError),
    Layout(errors::Claim),
}

#[derive(Debug)]
pub enum Bind {
    Http(bind::Error),
    H2(startup::Failure<PrepareError>),
    Tcp(creation::Error),
    H3(BindError<PrepareError>),
}

#[derive(Debug)]
pub enum Fault {
    Bind(Bind),
    Stop(Stop),
    Reported(Phase, Option<Stop>),
}

#[derive(Debug)]
pub enum Phase {
    Create,
    Session,
    Drive,
    Quiesce,
    Close,
}

pub trait Protocol: Sized {
    type Plan: Resource;
    type Wire;

    fn admit(
        addr: SocketAddr,
        limit: Capacity,
        h3: &ServerConfig,
    ) -> Result<(Self, Self::Plan, Self::Wire), Build>;
}

pub struct Http(pub date::Clock);

impl Protocol for Http {
    type Plan = run::Plan<Id, KeyTag<1>, Throughput>;
    type Wire = wire::Identity;

    fn admit(
        addr: SocketAddr,
        limit: Capacity,
        _h3: &ServerConfig,
    ) -> Result<(Self, Self::Plan, Self::Wire), Build> {
        let clock = date::Clock::new().map_err(Build::Date)?;
        let plan = Config::tcp(addr, limit, Duration::from_secs(10)).plan();
        Ok((Self(clock), plan, wire::Identity))
    }
}

pub struct H2(pub Owner<Wire, Id>);

impl Protocol for H2 {
    type Plan = runtime::Plan<Id>;
    type Wire = endpoint::Config<ServerConnection, Growing>;

    fn admit(
        addr: SocketAddr,
        limit: Capacity,
        h3: &ServerConfig,
    ) -> Result<(Self, Self::Plan, Self::Wire), Build> {
        let config = server::Config {
            max_request_body_bytes: 16 << 20,
            max_request_body_chunks: server::DEFAULT_MAX_REQUEST_BODY_CHUNKS,
            max_connection_body_bytes: 64 << 20,
            max_connection_body_chunks: server::DEFAULT_MAX_CONNECTION_BODY_CHUNKS,
            max_outbound_bytes: 64 << 10,
        };
        let plan = runtime::Plan::new(Prepared::tcp(addr, limit), Throughput::RECEIVE, config)
            .map_err(Build::H2)?;
        let owner = Owner::try_new(limit).map_err(Build::Owner)?;
        let wire = endpoint::Config::from(Arc::new(h3.h2().map_err(Build::Tls)?))
            .with_growth(NonZero::<u32>::MIN);
        Ok((Self(owner), plan, wire))
    }
}

pub struct Ports<'a, 'd, 'g: 'd, T: Protocol>
where
    Storage<T>: 'd,
{
    pub owner: &'a T,
    pub plan: Plans<'g, T>,
    pub wire: T::Wire,
    pub domains: &'d mut Domains<'g, T>,
    pub keys: Pair<Key<'d, 0>, Key<'d, 2>>,
    pub watch: Pair<&'a listener::Watch<'d>, Target<'a, 'd>>,
    pub log: Log<'a>,
    pub tasks: crate::Config,
}

impl Ports<'_, '_, '_, H2> {
    pub fn hash<'d>(driver: &driver::Local<'d>) -> HashState<'d> {
        HashState::new(driver, listener::Domain::for_listener(0))
    }
}

pub const DEADLINE: config::Config =
    config::Config::new(deadline::Phase::Total, Positive::from_secs::<30>());

pub trait Listen<S: Default>: Sized {
    type Tcp: Protocol;
    const WRITES: Writes = Writes::WithData;

    fn attach<'a, 'd: 'a, 'g: 'd, 't: 'a, 'u: 'a>(
        state: &'a S,
        driver: &mut driver::Local<'d>,
        ports: Ports<'a, 'd, 'g, Self::Tcp>,
        tcp: region::Token<region::Identity<'t>>,
        udp: region::Token<region::Identity<'u>>,
    ) -> Result<impl executor::raw::App<'d> + 'a, Bind>
    where
        Storage<Self::Tcp>: 'd;

    fn try_pair<const LIMIT: usize>(
        bind: SocketAddr,
        cert: &Path,
        key: &Path,
    ) -> Result<(), Error> {
        if bind.port() == 0 {
            return Err(Error::ZeroPort);
        }
        let cpus = Cpu::current().map_err(Error::Affinity)?;
        process::Runtime::pinned(cpus.take(1))
            .map_err(Error::Create)?
            .run([(bind, cert, key)], worker::<Self, S, LIMIT>)
            .map_err(Error::Run)
    }
}

fn worker<'r, A: Listen<S>, S: Default, const LIMIT: usize>(
    (addr, cert, key): (SocketAddr, &Path, &Path),
    context: process::Context<'r>,
) -> Result<Done<'r>, Failure> {
    use sark_h3::manifold::server::Config;

    let limit = Capacity::fixed::<LIMIT>();
    let h3 = ServerConfig::load(cert, key, b"h3").map_err(Build::Tls)?;
    let (owner, tcp, wire) = A::Tcp::admit(addr, limit, &h3)?;
    let udp = h3
        .quic(
            addr,
            limit.nonzero(),
            Config {
                writes: A::WRITES,
                ..Config::default()
            },
            Default::default(),
        )
        .map_err(Build::Quic)?;
    let plan = Pair { tcp, udp };
    let layout = claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Throughput>())
        .map_err(Build::Layout)?;
    let errors = Cell::new(None);
    let log = Log(&errors);
    match drive::<A, S, LIMIT>(context, layout, owner, plan, wire, log) {
        Ok(done) => log.finish(done),
        Err(fault) => Err(BranchError::First((fault, errors.take()))),
    }
    .map_err(Failure::Worker)
}

fn drive<'r, A: Listen<S>, S: Default, const LIMIT: usize>(
    context: process::Context<'r>,
    layout: settings::Config,
    owner: A::Tcp,
    plan: Plans<'r, A::Tcp>,
    wire: <A::Tcp as Protocol>::Wire,
    log: Log<'_>,
) -> Result<Done<'r>, Fault> {
    let mut place = domain::Place::default();
    let native = context.try_build(layout, &mut place).map_err(|cause| {
        log.write(format_args!("worker domain: {:?}", cause.kind()));
        Fault::Reported(Phase::Create, None)
    })?;
    let mut report = log;
    let result = native.run(
        (),
        (plan, wire),
        |(plan, wire), _storage, core, domains, seed| {
            let state = S::default();
            let mut watch = Pair::<listener::Watch, Signal>::default();
            let (keys, tcp) = seed.split().1.split();
            let udp = keys.split().0.split().1.rank();
            let result = region::Seed::scope(&mut (), |first, ()| {
                region::Seed::scope(&mut (), |second, ()| {
                    let (watch, wait) = watch.split();
                    let ports = Ports {
                        owner: &owner,
                        plan,
                        wire,
                        domains,
                        keys: Pair {
                            tcp: tcp.rank(),
                            udp,
                        },
                        watch,
                        log,
                        tasks: crate::Config::new(LIMIT),
                    };
                    let app =
                        A::attach(&state, core.driver(), ports, first.token(), second.token())
                            .map_err(Fault::Bind)?;
                    Ok(session::OBSERVE.run(core, app, (), |app| app.drive_until((), wait)))
                })
            })?;
            let stop = watch.error();
            let (output, shutdown) = match result {
                Ok(value) => value,
                Err(cause) => {
                    log.write(format_args!("worker session: {:?}", cause.cause()));
                    return Err(Fault::Reported(Phase::Session, stop));
                }
            };
            if let Some(cause) = shutdown {
                log.write(format_args!(
                    "worker quiesce: {cause:?}, drive: {:?}",
                    output.as_ref().err()
                ));
                return Err(Fault::Reported(Phase::Quiesce, stop));
            }
            match output {
                Ok(ControlFlow::Continue(done)) => match stop {
                    Some(cause) => Err(Fault::Stop(cause)),
                    None => Ok(done),
                },
                Ok(ControlFlow::Break(cause)) => Err(Fault::Stop(stop.unwrap_or(cause))),
                Err(cause) => {
                    log.write(format_args!("worker drive: {cause:?}"));
                    Err(Fault::Reported(Phase::Drive, stop))
                }
            }
        },
        &mut report,
    );
    result.map_err(|error| {
        let prior = error.output().as_ref().err();
        log.write(format_args!(
            "worker close: {:?}, output: {prior:?}",
            error.cause()
        ));
        let stop = match prior {
            Some(Fault::Stop(cause)) => Some(*cause),
            Some(Fault::Reported(_, stop)) => *stop,
            Some(Fault::Bind(_)) | None => None,
        };
        Fault::Reported(Phase::Close, stop)
    })?
}

#[derive(Clone, Copy)]
pub struct Report<'a>(pub Log<'a>);

impl<C: Debug, S: Debug, P: Debug> Sink<C, S, P> for Report<'_> {
    fn report<A: Debug + ?Sized>(&mut self, event: Event<'_, C, S, P, A>) {
        if let Event::Failure(scope, cause) = event {
            self.0.write(format_args!("HTTP/2 {scope:?}: {cause:?}"));
        }
    }
}

impl<'d, B: Debug> link::Wire<'d, Wire, Id, B> for Report<'_> {
    fn construction(&mut self, cause: B) {
        self.0.write(format_args!("HTTP/2 construction: {cause:?}"));
    }

    fn open<'w>(&mut self, cause: open::Error<'w, Wire>)
    where
        'd: 'w,
    {
        self.0
            .write(format_args!("HTTP/2 open: {:?}", cause.cause()));
    }

    fn wire<'w>(&mut self, id: conn::Id<'d, Id>, cause: terminal::Error<'w, Wire>)
    where
        'd: 'w,
    {
        let (cause, closing) = cause.causes();
        self.0.write(format_args!(
            "HTTP/2 wire {}: {cause:?}, closing: {closing:?}",
            id.index().get()
        ));
    }
}
