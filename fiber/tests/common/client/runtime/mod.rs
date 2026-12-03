use std::convert::Infallible;

use dope::{
    core::{
        client::provider,
        driver::{schedule::clock, settings::errors},
    },
    manifold::app::creation,
};
use dope_test::fibers;
use o3::alloc;
use sark_client::{config, dynamic::channel};

#[derive(Debug)]
pub enum Failure {
    Host(alloc::Exhausted),
    Plan(config::Error),
    Claim(errors::Claim),
    Clock(clock::Range),
    Port(creation::Error),
    DynamicPort(channel::CreateError),
    Connector(creation::Error),
}

type Error<R, E = Infallible> = provider::Error<(), Failure, R, E>;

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
