//! Generated-task HTTP/2 execution with pre-FIN request construction.

use core::convert::Infallible;

use dope::{
    core::driver::route::Identity,
    manifold::network::listener::{conn, handler},
};
use o3::{
    alloc,
    buffer::{hold, resident},
    mem::slot,
    depot::heap,
};
use sark_core::{
    decode, duplex, life,
    life::{exchange, mode, owners},
    manifold::task::app::Runtime,
};
use sark_http::owner::{self, cause};

use crate::{
    conn::event,
    frame::numbers,
    stream,
};

type Resident<'d, R> = response::Stored<
    'd,
    <R as decode::Decode<'d>>::Prepared,
    <R as duplex::Application<'d>>::Duplex,
    <R as Runtime<'d>>::Fixed,
>;

type Book<'d, R> = book::Book<
    'd,
    <R as decode::Decode<'d>>::Prepared,
    <R as decode::Decode<'d>>::Guarded<crate::server::state::exchange::Accepted<'d>>,
    <R as Runtime<'d>>::Build,
    <R as duplex::Application<'d>>::Duplex,
    <R as Runtime<'d>>::Fixed,
>;

type Carrier<'d, ID, R, M, D, A> =
    crate::server::runtime::app::State<'d, ID, A, (R, M, D)>;

mod app;
mod book;
mod ingress;
pub(in crate::server) mod registry;
pub(in crate::server) mod response;
pub mod service;
mod state;
pub mod timers;
pub mod works;

pub use app::retire::Retire;
pub(in crate::server) use state::State;

use crate::server::Target;

#[derive(Debug, Eq, PartialEq)]
pub enum Build<E = Infallible> {
    Connection(crate::conn::Build),
    Book(alloc::Error),
    Tasks(alloc::Error),
    Deadlines(heap::Error),
    Service(E),
}

fn identify<C: Copy>(conn: C, stream: stream::Key) -> exchange::Id<C, stream::Key> {
    exchange::Id::new(conn, stream)
}

pub trait Transport<'d, ID: Identity>: life::Mode<conn::Id<'d, ID>, stream::Key> {
    type Tag: Copy + 'd;
    type Write: event::Receipt<resident::Shared<'d>>;
    type Receipt: Default;

    fn owned(stream: stream::Key) -> Self::Tag;
    fn retained(write: Self::Write, charge: hold::Charge) -> (Self::Tag, Self::Receipt);

    fn observe(
        _: Self::Receipt,
        _: &mut Self,
        _: conn::Id<'d, ID>,
        _: owner::Change,
    ) {}

    fn release(
        egress: slot::Occupied<'_, resident::Shared<'d>>,
        tag: Self::Tag,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>>;
}

impl<'d, ID: Identity> Transport<'d, ID> for mode::Disabled {
    type Tag = ();
    type Write = ();
    type Receipt = ();

    fn owned(_: stream::Key) {}
    fn retained(_: (), _: hold::Charge) -> ((), ()) { ((), ()) }

    fn release(
        _: slot::Occupied<'_, resident::Shared<'d>>,
        _: (),
        _: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>> { None }
}

impl<'d, ID: Identity, O> Transport<'d, ID> for mode::Observed<O>
where
    O: life::Observer<conn::Id<'d, ID>, stream::Key>,
{
    type Tag = stream::Key;
    type Write = (stream::Key, usize);
    type Receipt = Option<event::Retirement>;

    fn owned(stream: stream::Key) -> stream::Key { stream }

    fn retained((stream, bytes): Self::Write, charge: hold::Charge) -> (Self::Tag, Self::Receipt) {
        (stream, Some(event::Retirement {
            stream_id: stream,
            charge: hold::Charge::from_owner(bytes, charge.resident_bytes),
        }))
    }

    fn observe(
        receipt: Self::Receipt,
        mode: &mut Self,
        conn: conn::Id<'d, ID>,
        change: owner::Change,
    ) {
        if let Some(receipt) = receipt {
            owners::Projection::new(mode).apply(owner::Effect::new(
                identify(conn, receipt.stream_id), receipt.charge, change,
            ));
        }
    }

    fn release(
        egress: slot::Occupied<'_, resident::Shared<'d>>,
        tag: stream::Key,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>> {
        let charge = dope::net::link::egress::data::raw::Payload::charge(&*egress);
        drop(egress);
        let cause = match cause {
            handler::Disposition::Sent => cause::Transport::Sent,
            handler::Disposition::Closed => cause::Transport::Closed,
        };
        Some(owner::Effect::new(tag, charge, owner::Change::TransportReleased(cause)))
    }
}

pub(in crate::server::task) enum Sync {
    Armed,
    Finished,
}

fn release_retired<C: Copy, M: life::Mode<C, stream::Key>>(
    mode: &mut M,
    conn: C,
    write: event::Retirement,
    cause: cause::Staging,
) {
    let charge = write.charge;
    owners::Projection::new(mode).apply(owner::Effect::new(
        identify(conn, write.stream_id),
        charge,
        owner::Change::StagingReleased(cause),
    ));
}

fn rejected<'d, R: Runtime<'d>>(
    failure: sark_core::manifold::schedule::Insert<stream::Key, Resident<'d, R>>,
) -> (stream::Key, numbers::ErrorCode) {
    use sark_core::manifold::schedule::Insert;
    match failure {
        Insert::Full { stream, .. } => (stream, numbers::ErrorCode::EnhanceYourCalm),
        Insert::Occupied { stream, .. } | Insert::Excluded { stream, .. } => {
            (stream, numbers::ErrorCode::InternalError)
        }
    }
}
