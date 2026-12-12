//! One-call TCP serving on every permitted CPU.

use std::{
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
        dope_sys::io::reactor::event,
        driver::route::{KeyTag, table::conn},
        client::provider::Failure,
        platform::affinity,
    },
    manifold::app::receive,
    runtime::process::{
        self,
        failure::{create, execute},
    },
};
use sark_h1::server::{listener, run};

use crate::{Config, Throughput, server::{Place, Serve}};

type Plan = run::Plan<KeyTag<0>, KeyTag<1>, Throughput>;

/// A worker's first failure with its output error, or an output error after a clean run.
type Worker = BranchError<Option<io::Error>, io::Error>;

#[derive(Debug)]
pub enum Error {
    Affinity(affinity::Error),
    Create(create::Error),
    Run(execute::Error<Infallible, Worker>),
}

/// TCP serving with one worker per permitted CPU.
pub trait Listen<S: Clone + Send>:
    Serve<S, Config = Config, Input = receive::Delivery<receive::Borrowed, false, true>>
{
    /// Serves on `bind` with `CONNECTIONS` per worker until the process is asked to stop.
    fn listen<const CONNECTIONS: usize>(bind: SocketAddr, state: S) -> Result<(), Error> {
        let cpus = affinity::Cpu::current().map_err(Error::Affinity)?;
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
            .run(plans, move |plan, context| {
                let mut place = Place::default();
                let mut report = Stderr::default();
                let result = place.run::<Self, _, _, _>(
                    plan,
                    context,
                    state.clone(),
                    Config::new(CONNECTIONS),
                    &mut report,
                );
                report.finish(result)
            })
            .map_err(Error::Run)
    }
}

impl<A, S> Listen<S> for A
where
    A: Serve<S, Config = Config, Input = receive::Delivery<receive::Borrowed, false, true>>,
    S: Clone + Send,
{
}

#[derive(Default)]
struct Stderr {
    error: Option<io::Error>,
}

impl event::Report for Stderr {
    type Event = crate::Reported;

    fn report(&mut self, event: Self::Event) {
        self.write(format_args!("reclaimed completion: {event:?}"));
    }
}

impl Stderr {
    fn finish<B: fmt::Debug, T, E: fmt::Debug, X: fmt::Debug, Q>(
        &mut self,
        result: Result<T, Failure<'_, B, T, E, X, Q>>,
    ) -> Result<T, Worker> {
        match result {
            Ok(value) => match self.error.take() {
                Some(error) => Err(BranchError::Second(error)),
                None => Ok(value),
            },
            Err(error) => {
                self.write(format_args!(
                    "worker failure: {:?}",
                    error.diagnostic().cause
                ));
                Err(BranchError::First(self.error.take()))
            }
        }
    }

    fn write(&mut self, message: fmt::Arguments<'_>) {
        let result = io::stderr()
            .as_fd()
            .try_clone_to_owned()
            .and_then(|fd| writeln!(File::from(fd), "{message}"));
        if let Err(error) = result {
            self.error.get_or_insert(error);
        }
    }
}
