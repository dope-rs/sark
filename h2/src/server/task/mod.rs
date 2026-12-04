//! Generated-task HTTP/2 execution with pre-FIN request construction.

use crate::{
    conn::{event, machine},
    stream,
};
use core::convert::Infallible;
use dope::{
    core::driver::route::Identity,
    manifold::network::listener::{conn, handler},
    net::link::egress::data,
};
use o3::{
    alloc,
    buffer::{resident, segments, storage::Shared},
    mem::slot,
};
use sark_core::life::{self, exchange, mode};
use sark_core::{body::flow, decode::incoming, route};
use sark_http::request::Id;
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause},
};

pub(in crate::server) mod input;
pub mod raw;
pub mod registry;
pub mod response;
pub mod timers;
pub mod works;

type Connection<'d, F, E = event::Retirement> = machine::Connection<
    'd,
    crate::ServerRole,
    F,
    Shared<resident::State<'d>>,
    rules::RejectPush,
    E,
>;

type Product<'d, Tag, Q, Phase> = incoming::raw::Buffered<
    Tag,
    <Q as route::Own<'d, Infallible, Infallible>>::Fields,
    flow::raw::Receiver<
        'd,
        <Q as route::Own<'d, Infallible, Infallible>>::Codec,
        Infallible,
        Infallible,
        Phase,
    >,
    Id<'d>,
>;

#[derive(Debug, Eq, PartialEq)]
pub enum Build<E = Infallible> {
    Book(alloc::Error),
    Tasks(alloc::Error),
    Service(E),
}

fn identify<C: Copy>(conn: C, stream: stream::Key) -> exchange::Id<C, stream::Key> {
    exchange::Id::new(conn, stream)
}

pub trait Transport<'d, ID: Identity>: life::Mode<conn::Id<'d, ID>, stream::Key> {
    type Tag: Copy + From<stream::Key> + 'd;

    fn release(
        egress: slot::Occupied<'_, segments::raw::Data<'d, (), Infallible>>,
        tag: Self::Tag,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>>;
}

impl<'d, ID: Identity> Transport<'d, ID> for mode::Disabled {
    type Tag = [u8; 0];

    fn release(
        _: slot::Occupied<'_, segments::raw::Data<'d, (), Infallible>>,
        _: [u8; 0],
        _: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>> {
        None
    }
}

impl<'d, ID: Identity, O> Transport<'d, ID> for mode::Observed<O>
where
    O: life::Observer<conn::Id<'d, ID>, stream::Key>,
{
    type Tag = stream::Key;

    fn release(
        egress: slot::Occupied<'_, segments::raw::Data<'d, (), Infallible>>,
        tag: stream::Key,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>> {
        let charge = data::raw::Payload::charge(&*egress);
        drop(egress);
        let cause = match cause {
            handler::Disposition::Sent => cause::Transport::Sent,
            handler::Disposition::Closed => cause::Transport::Closed,
        };
        Some(owner::Effect::new(
            tag,
            charge,
            owner::Change::TransportReleased(cause),
        ))
    }
}
