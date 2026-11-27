use std::convert::Infallible;

use dope::{
    core::driver::{life::domain, schedule::clock, settings::errors},
    core::topology::lending,
    manifold::app::creation,
};
use dope_test::fibers;
use sark_client::{config, dynamic::channel};

#[derive(Debug)]
pub enum Failure {
    Plan(config::Error),
    Claim(errors::Claim),
    Clock(clock::Range),
    Port(creation::Error),
    DynamicPort(channel::CreateError),
    Connector(creation::Error),
}

impl From<Infallible> for Failure {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

fn finish<'report, R, Q, X: std::fmt::Debug>(
    result: Result<
        lending::Result<'report, Failure, R, X>,
        domain::Error<'_, Infallible, lending::Result<'report, Failure, R, X>, Q>,
    >,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) -> R {
    match result {
        Ok(Ok(value)) => value,
        Ok(Err(lending::Error::Build(error))) => terminal(&("client setup", &error)),
        Ok(Err(lending::Error::Run(error))) => terminal(&("client session", error.cause())),
        Err(error) => terminal(&("client native retirement", error.cause())),
    }
}

pub mod calls;
pub mod origins;

pub mod pools;

pub mod peer;

pub mod tls;

/// Failure while waiting for an HTTP endpoint.
#[derive(Debug)]
pub enum WaitError {
    Drive(fibers::Run),
    Connector(sark_client::Error),
}

pub mod cases;

pub mod sockets;

pub mod server;
