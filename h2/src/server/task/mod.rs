//! Generated-task HTTP/2 execution with pre-FIN request construction.

use crate::server::{
    Buffered, Connection, ParsedHead, RequestHead, lane::Plan, response::guard::Selection,
};
use core::convert::Infallible;
use dope::{
    core::driver::route::Identity,
    manifold::network::listener::{conn, handler},
    net::link::egress::data::Payload,
};
use dope_fiber::task::storage::fixed::schedule::{self, entry};
use o3::{
    alloc,
    buffer::segments::scatter,
    mem::{Lease, lease, slot},
};
use sark_core::life::{self, exchange, mode};
use sark_core::{
    body::{admit, credit, flow},
    manifold, route,
};
use sark_http::owner::{self, cause};
use sark_http::request::Id;

pub(in crate::server) mod input;
pub mod registry;
pub mod response;
pub mod run;
pub mod timers;
pub mod works;

pub const WORK_LANES: usize = works::ADMISSION_LANE + 1;
const _: () = assert!(WORK_LANES == 9);

type Pool<'d, Flat, ID> = schedule::Pool<'d, Flat, ID, crate::server::Target<'d, ID>>;
type Dequeued<'p, 'd, F, T> = Lease<entry::Record<'p, 'd, F, T, T, true>, lease::Open>;
type Tasks<'a, 'brand, 'd, F, ID, Case, const N: usize> =
    run::Streams<'a, 'brand, 'd, F, ID, Case, &'a mut [u32; N]>;
type Resources<'a, 'meta, 'work, 'd, L, X> = (
    L,
    &'a mut Connection<'d, <X as Plan<'d>>::Fields, <X as Plan<'d>>::Evidence>,
    &'a mut run::Turn<'meta, 'work, 'd, X>,
);

type Product<'d, Q, Phase> = slot::Product<
    (),
    Id<'d>,
    <Q as route::Own<'d, Infallible, Infallible>>::Fields,
    flow::Receiver<
        'd,
        <Q as route::Own<'d, Infallible, Infallible>>::Codec,
        Infallible,
        Infallible,
        Phase,
    >,
>;

type Waiting<'d, Q, P = admit::Open, C = <Q as route::Schema>::Body> =
    Buffered<'d, ParsedHead<Q>, C, P>;
type Guarded<'row, 'd, I, Q, O, P, C = Buffer<'d, Q>> =
    Selection<'row, I, credit::Loan<Waiting<'d, Q, P, C>, O>>;
type Request<'d, Q, P = admit::Open> = Buffered<'d, RequestHead<Q>, <Q as route::Schema>::Body, P>;
type Ready<'d, Q> = BufferedBody<'d, <Q as route::Schema>::Body>;
type Admitted<'d, Q> = Request<'d, Q, admit::Buffered>;
type Buffer<'d, Q> =
    <<Q as route::Own<'d, Infallible, Infallible>>::Codec as flow::Codec<'d>>::Buffer;
type Value<'d, R, S> =
    <<<R as manifold::Route<S>>::Request as route::Schema>::Body as flow::Buffer<'d>>::Output<
        Infallible,
        Infallible,
    >;

type BufferedBody<'d, C> = flow::Receiver<'d, C, Infallible, Infallible, admit::Buffered>;

pub trait Completion<'d, I, H, C: flow::Buffer<'d>, O: credit::Origin, const ADMIT: bool> {
    fn complete(
        self,
        head: H,
        body: credit::Loan<BufferedBody<'d, C>, O>,
        ledger: &mut credit::Ledger<'_, O>,
        evidence: &mut impl credit::Evidence,
    ) -> I;
}

impl<'d, I, H, C, O, F> Completion<'d, I, H, C, O, true> for F
where
    C: flow::Buffer<'d>,
    O: credit::Origin,
    F: FnOnce(Buffered<'d, H, C, admit::Buffered>) -> I,
{
    fn complete(
        self,
        head: H,
        body: credit::Loan<BufferedBody<'d, C>, O>,
        ledger: &mut credit::Ledger<'_, O>,
        evidence: &mut impl credit::Evidence,
    ) -> I {
        let body = body.admit(ledger, evidence);
        credit::Mutation::BuildReady.record(evidence);
        self(slot::Product {
            tag: (),
            prefix: (),
            head,
            body,
        })
    }
}

impl<'d, I, H, C, O, F> Completion<'d, I, H, C, O, false> for F
where
    C: flow::Buffer<'d>,
    O: credit::Origin,
    F: FnOnce(credit::Loan<Buffered<'d, H, C, admit::Buffered>, O>) -> I,
{
    fn complete(
        self,
        head: H,
        body: credit::Loan<BufferedBody<'d, C>, O>,
        _: &mut credit::Ledger<'_, O>,
        _: &mut impl credit::Evidence,
    ) -> I {
        self(body.product((), head))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum Build<E = Infallible> {
    Book(alloc::Error),
    Tasks(alloc::Error),
    Service(E),
}

fn identify<C: Copy>(conn: C, stream: crate::Key) -> exchange::Id<C, crate::Key> {
    exchange::Id::new(conn, stream)
}

pub trait Transport<'d, ID: Identity>: life::Mode<conn::Id<'d, ID>, crate::Key> {
    type Tag: Copy + 'd;

    fn tag(key: crate::Key) -> Self::Tag;

    fn release(
        egress: slot::Occupied<'_, scatter::raw::Retained<'d, (), Infallible>>,
        tag: Self::Tag,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<crate::Key>>;
}

impl<'d, ID: Identity> Transport<'d, ID> for mode::Disabled {
    type Tag = [u8; 0];

    fn tag(_: crate::Key) -> Self::Tag {
        []
    }

    fn release(
        _: slot::Occupied<'_, scatter::raw::Retained<'d, (), Infallible>>,
        _: [u8; 0],
        _: handler::Disposition,
    ) -> Option<owner::Effect<crate::Key>> {
        None
    }
}

impl<'d, ID: Identity, O> Transport<'d, ID> for mode::Observed<O>
where
    O: life::Observer<conn::Id<'d, ID>, crate::Key>,
{
    type Tag = crate::Key;

    fn tag(key: crate::Key) -> Self::Tag {
        key
    }

    fn release(
        egress: slot::Occupied<'_, scatter::raw::Retained<'d, (), Infallible>>,
        tag: crate::Key,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<crate::Key>> {
        let (_, charge) = egress.measure::<false>();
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
