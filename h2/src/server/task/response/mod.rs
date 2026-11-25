use o3::buffer::resident;
use sark_core::{
    decode::{request, state},
    duplex::{self, input::PushError},
    life::{self, exchange},
    manifold::{schedule, stream::Boundary},
};
use sark_http::{field::metadata::section::rules, owner::cause, payload::response::status::Code};

use crate::{
    conn::{self, event},
    server::{
        payload,
        response::{Head, Pending},
    },
    stream,
};

pub(super) type Stored<'d, P, D, X> = Response<'d, P, D, X>;
pub(super) type Entry<'a, 'd, P, D, X> =
    schedule::Entry<'a, stream::Key, Response<'d, P, D, X>>;
pub(super) type Vacancy<'a, 'd, P, D, X> =
    schedule::Vacancy<'a, stream::Key, Response<'d, P, D, X>>;

pub(super) mod deadline;
mod driver;
pub(in crate::server) mod expiry;
pub(super) mod input;
mod opening;
pub(super) mod raw;
pub(super) use driver::Driver;

pub(super) enum Duplex<I, E = PushError<I, payload::Error>> {
    Other(I),
    Applied(Result<(), E>),
}

#[repr(u8)]
pub(super) enum Response<'d, P: request::Prepared<'d>, D: duplex::Session<'d>, X> {
    Status(Code),
    Sync(state::Ready<'d, P>),
    Fixed { id: sark_http::request::Id<'d>, output: X },
    Task,
    End,
    Head(Head<'d>),
    Body { pending: Pending<'d>, state: sark_core::manifold::task::response::State } = raw::BODY,
    DuplexOpen { request: input::Request<'d, P> },
    DuplexHead { input: input::Input<'d, D> },
    Duplex { input: input::Input<'d, D> },
}

impl<'d, P: request::Prepared<'d>, D: duplex::Session<'d>, X> Response<'d, P, D, X> {
    pub(in crate::server::task) fn push(
        &mut self,
        data: event::DataPayload<resident::Shared<'d>>,
        boundary: Boundary,
    ) -> Duplex<event::DataPayload<resident::Shared<'d>>> {
        match self {
            Self::DuplexOpen { request } => Duplex::Applied(match boundary {
                Boundary::More => request.append(data).map_err(PushError::Buffer),
                Boundary::End => request.try_end(data).map_err(PushError::Buffer),
            }),
            Self::DuplexHead { input, .. } | Self::Duplex { input } =>
                Duplex::Applied(input.push(data, boundary)),
            _ => Duplex::Other(data),
        }
    }

    pub(in crate::server::task) fn finish(&mut self) -> Duplex<(), input::Error> {
        match self {
            Self::DuplexOpen { request } =>
                Duplex::Applied(request.try_finish().map_err(input::Error::Input)),
            Self::DuplexHead { input, .. } | Self::Duplex { input } =>
                Duplex::Applied(input.finish().map_err(input::Error::Machine)),
            _ => Duplex::Other(()),
        }
    }
}

pub(in crate::server::task) fn discard<'d, C, P, D, F, M, X>(
    mut value: o3::mem::slot::Occupied<'_, Stored<'d, P, D, X>>,
    connection: &mut conn::machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
    exchange: exchange::Id<C, stream::Key>,
    mode: &mut M,
    cause: cause::Staging,
) where
    C: Copy,
    P: request::Prepared<'d>,
    D: duplex::Session<'d>,
    F: rules::Policy,
    M: life::Mode<C, stream::Key>,
{
    match value.get_mut() {
        Response::Body { pending, .. } => {
            let charge = if M::ENABLED { pending.retention() } else { o3::buffer::hold::Charge::default() };
            drop(value);
            if M::ENABLED {
                life::owners::Projection::new(mode).apply(sark_http::owner::Effect::new(
                    exchange, charge, sark_http::owner::Change::StagingReleased(cause),
                ));
            }
        }
        Response::Head(_) => {
            connection.streams().headers().discard(exchange.stream());
            drop(value);
        }
        Response::DuplexHead { .. } => {
            connection.streams().headers().discard(exchange.stream());
            drop(value);
            connection.release_duplex(exchange.stream());
        }
        Response::Duplex { .. } => {
            drop(value);
            connection.release_duplex(exchange.stream());
        }
        _ => drop(value),
    }
}
