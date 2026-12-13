//! One-call TCP serving on every permitted CPU.

use std::{
    cell::Cell,
    convert::Infallible,
    fmt,
    fs::File,
    io::{self, Write as _},
    net::SocketAddr,
    os::fd::AsFd as _,
    time::Duration,
};

use dope::{
    core::{
        BranchError,
        client::provider,
        dope_sys::io::reactor::event,
        dope_sys::thread::affinity,
        driver::route::{KeyTag, table::conn},
        platform::affinity::Cpu,
    },
    manifold::app::receive,
    runtime::process::{
        self,
        failure::{create, execute},
    },
};
use sark_h1::server::{listener, run};

use crate::{
    Config, Throughput,
    server::{Place, Serve},
};

type Plan = run::Plan<KeyTag<0>, KeyTag<1>, Throughput>;

/// A worker's first failure with its output error, or an output error after a clean run.
type Worker<E = Option<io::Error>> = BranchError<E, io::Error>;

#[derive(Debug)]
pub enum Error {
    Affinity(affinity::Error),
    Create(create::Error),
    Run(execute::Error<Infallible, Worker>),
}

/// TCP serving with one worker per permitted CPU.
pub trait Listen<S: Default>:
    Serve<S, Config = Config, Input = receive::Delivery<receive::Borrowed, false, true>>
{
    /// Serves on `bind` with `CONNECTIONS` per worker until the process is asked to stop.
    fn listen<const CONNECTIONS: usize>(bind: SocketAddr) -> Result<(), Error> {
        let cpus = Cpu::current().map_err(Error::Affinity)?;
        let workers = cpus.len();
        let layout = process::Runtime::pinned(cpus).map_err(Error::Create)?;
        let plans = (0..workers).map(|_worker| -> Plan {
            listener::Config::tcp(
                bind,
                conn::Capacity::fixed::<CONNECTIONS>(),
                Duration::from_secs(10),
            )
            .plan()
        });
        layout
            .run(plans, |plan, context| {
                let mut place = Place::default();
                let errors = Cell::new(None);
                let mut report = Log(&errors);
                let result = place.run::<Self, _, _, _>(
                    plan,
                    context,
                    S::default(),
                    Config::new(CONNECTIONS),
                    &mut report,
                );
                report.resolve(result)
            })
            .map_err(Error::Run)
    }
}

impl<A, S> Listen<S> for A
where
    A: Serve<S, Config = Config, Input = receive::Delivery<receive::Borrowed, false, true>>,
    S: Default,
{
}

#[derive(Clone, Copy)]
pub struct Log<'a>(pub &'a Cell<Option<io::Error>>);

impl event::Report for Log<'_> {
    type Event = crate::Reported;

    fn report(&mut self, event: Self::Event) {
        self.write(format_args!("reclaimed completion: {event:?}"));
    }
}

impl Log<'_> {
    pub fn resolve<B: fmt::Debug, T, E: fmt::Debug, X: fmt::Debug, Q>(
        &self,
        result: Result<T, provider::Failure<'_, B, T, E, X, Q>>,
    ) -> Result<T, Worker> {
        match result {
            Ok(value) => self.finish(value),
            Err(error) => {
                self.write(format_args!(
                    "worker failure: {:?}",
                    error.diagnostic().cause
                ));
                Err(BranchError::First(self.0.take()))
            }
        }
    }

    pub fn finish<Q, E>(&self, value: Q) -> Result<Q, Worker<E>> {
        match self.0.take() {
            Some(error) => Err(BranchError::Second(error)),
            None => Ok(value),
        }
    }

    pub fn try_write(message: fmt::Arguments<'_>) -> io::Result<()> {
        let mut stderr = File::from(io::stderr().as_fd().try_clone_to_owned()?);
        writeln!(stderr, "{message}")
    }

    pub fn write(&self, message: fmt::Arguments<'_>) {
        if let Err(error) = Self::try_write(message) {
            self.0.set(self.0.take().or(Some(error)));
        }
    }
}
