//! Generated-task HTTP/2 execution with pre-FIN request construction.

use crate::{
    server::{Connection, RequestHead},
    stream,
};
use core::convert::Infallible;
use dope::{
    core::{driver::route::Identity, executor::task::storage::fixed::schedule},
    manifold::network::listener::{conn, handler},
    net::link::egress::data,
};
use o3::{alloc, buffer::segments, mem::slot};
use sark_core::life::{self, exchange, mode};
use sark_core::{
    body::{admit, flow},
    decode, manifold, route,
};
use sark_http::owner::{self, cause};
use sark_http::request::Id;

pub(in crate::server) mod input;
pub mod raw;
pub mod registry;
pub mod response;
pub mod timers;
pub mod works;

type Pool<'d, Flat, ID> = schedule::Pool<'d, Flat, ID, crate::server::Target<'d, ID>>;

type Product<'d, I, Q, Phase> = decode::raw::Buffered<
    <I as raw::Incoming<'d>>::Tag,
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

type Layout<'d, I, H, B> = decode::raw::Buffered<
    <I as raw::Incoming<'d>>::Tag,
    H,
    B,
    <I as raw::Incoming<'d>>::BufferedPrefix,
>;
type Buffered<'d, I, H, C, Phase = admit::Open, A = <C as flow::raw::Buffer<'d>>::Credit> =
    Layout<'d, I, H, flow::raw::Receiver<'d, C, Infallible, Infallible, Phase, A>>;

type Ready<'d, Q> = flow::raw::Receiver<
    'd,
    <Q as route::Schema>::Body,
    Infallible,
    Infallible,
    admit::Buffered,
    <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Parts,
>;
type Admitted<'d, I, Q> = Layout<'d, I, RequestHead<Q>, Ready<'d, Q>>;
type Buffer<'d, Q> =
    <<Q as route::Own<'d, Infallible, Infallible>>::Codec as flow::raw::Codec<'d>>::Buffer;
type Value<'d, R, S> =
    <<<R as manifold::Route<S>>::Request as route::Schema>::Body as flow::raw::Buffer<'d>>::Output<
        Infallible,
        Infallible,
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
        let (_, charge) = data::raw::Payload::measure::<false>(&*egress);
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
