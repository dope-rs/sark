use o3::buffer::resident;
use sark_core::{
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

pub(super) type Stored<'d, D, X> = Response<'d, D, X>;
pub type Entry<'a, 'd, D, X> =
    schedule::Entry<'a, stream::Key, Response<'d, D, X>>;
pub type Vacancy<'a, 'd, D, X> =
    schedule::Vacancy<'a, stream::Key, Response<'d, D, X>>;

pub(super) mod deadline;
mod driver;
pub(in crate::server) mod expiry;
pub mod input;
mod opening;
pub mod raw;
pub use driver::Driver;

pub(super) enum Duplex<I, E = PushError<I, payload::Error>> {
    Other(I),
    Applied(Result<(), E>),
}

#[repr(u8)]
pub enum Response<'d, D: duplex::Session<'d>, X> {
    Status(Code),
    Input,
    Fixed { id: sark_http::request::Id<'d>, output: X },
    Task,
    End,
    Head(Head<'d>) = raw::HEAD,
    Body { pending: Pending<'d>, state: sark_core::manifold::task::response::State } = raw::BODY,
    DuplexHead { input: input::Input<'d, D> },
    Duplex { input: input::Input<'d, D> },
}

/// # Safety
/// `head` is initialized in this exact response vacancy's Head field.
pub unsafe fn commit<'a, 'head, 'd, D, X, C, M, F>(
    mut vacant: Vacancy<'head, 'd, D, X>,
    staged: crate::server::response::Staged<'a, 'd, F, event::Retirement>,
    head: o3::mem::slot::Occupied<'head, Head<'d>>,
    progress: std::ops::ControlFlow<crate::conn::outputs::Full>,
    mode: &mut M,
    call: exchange::Id<C, stream::Key>,
)
where
    D: duplex::Session<'d>,
    C: Copy,
    M: crate::server::state::Transitions<C>,
    F: rules::Policy,
{
    M::ready(mode, call);
    match progress {
        std::ops::ControlFlow::Break(_) => {
            drop(head.into_uninit());
            unsafe { vacant.as_mut_ptr().as_ptr().cast::<u8>().write(raw::HEAD) };
            let entry = unsafe { vacant.assume_init() };
            std::mem::forget(staged);
            schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(entry);
        }
        std::ops::ControlFlow::Continue(()) => {
            head.observe(mode, call);
            if head.pending.is_empty() {
                let outcome = match head.state {
                    sark_core::manifold::task::response::State::Complete(outcome) => Some(outcome),
                    sark_core::manifold::task::response::State::Streaming => None,
                };
                std::mem::forget(staged);
                drop(head);
                if let Some(outcome) = outcome { call.retire(mode, outcome); }
            } else {
                drop(head.into_uninit());
                unsafe { vacant.as_mut_ptr().as_ptr().cast::<u8>().write(raw::BODY) };
                let entry = unsafe { vacant.assume_init() };
                std::mem::forget(staged);
                schedule::ControlTurn::<conn::DataBlock>::progress(schedule::WorkClass::Data).apply(entry);
            }
        }
    }
}

impl<'d, D: duplex::Session<'d>, X> Response<'d, D, X> {
    pub(in crate::server::task) fn push(
        &mut self,
        data: event::DataPayload<'d>,
        boundary: Boundary,
    ) -> Duplex<event::DataPayload<'d>> {
        match self {
            Self::DuplexHead { input, .. } | Self::Duplex { input } =>
                Duplex::Applied(input.push(data, boundary)),
            _ => Duplex::Other(data),
        }
    }

    pub(in crate::server::task) fn finish(&mut self) -> Duplex<(), duplex::machine::FinishError> {
        match self {
            Self::DuplexHead { input, .. } | Self::Duplex { input } =>
                Duplex::Applied(input.finish()),
            _ => Duplex::Other(()),
        }
    }
}

pub(in crate::server::task) fn discard<'d, C, D, F, M, X>(
    mut value: o3::mem::slot::Occupied<'_, Stored<'d, D, X>>,
    connection: &mut conn::machine::Connection<'d, crate::ServerRole, F, resident::Shared<'d>>,
    exchange: exchange::Id<C, stream::Key>,
    mode: &mut M,
    cause: cause::Staging,
) where
    C: Copy,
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
