use dope::core::{
    driver::{life::domain, schedule::clock},
    executor::session,
};
use dope::manifold::app::creation;
use dope_test::fibers;
use sark_client::dynamic::channel;

#[derive(Debug)]
pub enum Failure {
    Clock(clock::Range),
    Port(creation::Error),
    DynamicPort(channel::CreateError),
    Connector(creation::Error),
}

fn completed<T: std::fmt::Debug, X: std::fmt::Debug, Report>(
    _: &mut Report,
    native: domain::Observation<'_, session::LoanResult<Failure, T, X, ()>>,
) -> T {
    native
        .expect("client native retirement")
        .expect("client session")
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
