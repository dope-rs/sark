//! Generated-task HTTP/2 execution with pre-FIN request construction.

use core::convert::Infallible;

use dope::{
    core::driver::route::Identity,
    manifold::network::listener::{conn, handler},
};
use o3::{
    alloc,
    buffer::hold,
    mem::slot,
    depot::heap,
};
use sark_core::{
    duplex, life,
    life::{exchange, mode, owners},
    manifold::task::app::Spec,
};
use sark_http::owner::{self, cause};

use crate::{
    conn::event,
    frame::numbers,
    stream,
};

type Resident<'d, ID, R> = response::Stored<
    'd,
    <R as duplex::Application<'d>>::Duplex,
    <R as Application<'d, ID>>::Fixed,
>;

type Book<'d, ID, R> = book::Book<
    'd,
    <R as Application<'d, ID>>::Incoming,
    <R as duplex::Application<'d>>::Duplex,
    <R as Application<'d, ID>>::Fixed,
>;

type Carrier<'d, ID, R, M, D, A> =
    crate::server::runtime::app::State<'d, ID, A, (R, M, D)>;

mod app;
mod book;
mod ingress;
pub(in crate::server) mod registry;
pub mod response;
pub mod service;
mod state;
pub mod timers;
pub mod works;

pub(in crate::server) use state::State;
pub use app::drive::Input;
pub use app::turn::schedule::Schedule;
pub use app::handoffs::Completion;
pub use ingress::{Admission, Build as Building, AdmissionLink, BuildLink, Inputs, Turn as IncomingTurn};
pub use ingress::errors::{reject as incoming_error, reject_code};
pub use ingress::{Occupied as IncomingSlot, Vacancy as IncomingVacant};
pub use registry::{Vacant as TaskVacant, Entry as TaskEntry, Removed as RemovedTask};
pub use response::{Driver as ResponseTurn, Entry as ResponseSlot, Vacancy as ResponseVacant, Response};
pub use response::commit as commit_response;
pub use crate::server::response::{Encoder, Done as Encoded, Head as ResponseHead, Count as ResponseCount, Staged};
pub use crate::server::payload::Error as PayloadError;
pub use crate::server::state::Transitions;

pub trait Application<'d, ID: Identity + 'd>:
    Spec<'d, Target = Target<'d, ID>> + Sized
{
    type Task;
    type Incoming: Inputs;
    type Fixed: sark_core::manifold::task::response::Completion<'d>;
    type Work: Schedule<'d, ID, Self>;

    fn rejection(error: &sark_core::manifold::task::Error<Self::Admission>) -> sark_core::route::Reject;

    fn register(
        self: std::pin::Pin<&Self>,
        owner: dope::core::driver::schedule::ready::task::owner::Owner<Self::Target>,
    ) -> Result<(), Self::OwnerCause>;

    fn try_retire(
        self: std::pin::Pin<&Self>,
        owner: dope::core::driver::schedule::ready::task::owner::Owner<Self::Target>,
    ) -> Result<(), Self::RetireCause>;

    fn resume(
        self: std::pin::Pin<&mut Self>,
        task: TaskEntry<'_, Self::Task>,
    ) -> sark_core::manifold::task::response::Access<()>;

    fn consume_head<'a, 'head, M, F>(
        self: std::pin::Pin<&mut Self>,
        task: TaskEntry<'_, Self::Task>,
        encoder: Encoder<'a, 'head, 'd, F, event::Retirement, M, (), (), conn::Id<'d, ID>>,
    ) -> sark_core::manifold::task::response::Access<Result<
        (Staged<'a, 'd, F, event::Retirement>, slot::Occupied<'head, ResponseHead<'d>>),
        (crate::conn::Error, stream::Key),
    >>
    where
        M: Transitions<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy;

    fn has_work(
        self: std::pin::Pin<&Self>,
        scope: dope::core::driver::schedule::ready::task::owner::Scope<Self::Target>,
    ) -> bool;

    fn wake(
        self: std::pin::Pin<&mut Self>,
        scope: dope::core::driver::schedule::ready::task::owner::Scope<Self::Target>,
    ) -> bool;

    fn cancel(self: std::pin::Pin<&mut Self>, task: RemovedTask<'_, Self::Task>) -> bool;

    fn drive_tasks<'a, 'turn, M, P, F, S>(
        self: std::pin::Pin<&mut Self>,
        native: Completion<'a, 'd, ID, Self, M, P, F>,
        work: dope::core::driver::schedule::app::Work<'turn, 'd>,
        driver: &mut dope::core::driver::Local<'d>,
    ) -> sark_core::manifold::server::drain::Progress
    where
        M: Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy,
        S: service::Select<'d, Self, Fields = F>;

    fn begin_incoming<O, M, F, P>(
        self: std::pin::Pin<&mut Self>,
        head: Self::Head,
        input: sark_core::body::credit::Loan<
            slot::Occupied<'_, Result<
                IncomingVacant<'_, Self::Incoming>,
                o3::depot::map::direct::Error<stream::Key>,
            >>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        native: &mut Input<'_, 'd, ID, Self, F, O>,
        mode: &mut M,
        key: stream::Key,
        boundary: sark_core::manifold::stream::Boundary,
        report: &mut P,
    ) -> Result<(), crate::conn::Error>
    where
        O: sark_core::body::credit::Origin,
        M: Transitions<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy,
        P: crate::server::app::Response<conn::Id<'d, ID>>;

    fn push_incoming<O, M, F, P>(
        self: std::pin::Pin<&mut Self>,
        input: sark_core::body::credit::Loan<
            slot::Occupied<'_, IncomingSlot<'_, Self::Incoming>>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        native: &mut Input<'_, 'd, ID, Self, F, O>,
        mode: &mut M,
        data: event::DataPayload<'d>,
        boundary: sark_core::manifold::stream::Boundary,
        budget: std::num::NonZero<usize>,
        report: &mut P,
    ) -> Result<(), crate::conn::Error>
    where
        O: sark_core::body::credit::Origin,
        M: Transitions<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy,
        P: crate::server::app::Response<conn::Id<'d, ID>>;

    fn finish_incoming<O, M, F, P>(
        self: std::pin::Pin<&mut Self>,
        input: sark_core::body::credit::Loan<
            slot::Occupied<'_, IncomingSlot<'_, Self::Incoming>>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        native: &mut Input<'_, 'd, ID, Self, F, O>,
        mode: &mut M,
        budget: std::num::NonZero<usize>,
        report: &mut P,
    ) -> Result<(), crate::conn::Error>
    where
        O: sark_core::body::credit::Origin,
        M: Transitions<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy,
        P: crate::server::app::Response<conn::Id<'d, ID>>;

    fn admit_incoming<O, M, F, P>(
        self: std::pin::Pin<&mut Self>,
        input: sark_core::body::credit::Loan<
            slot::Occupied<'_, IncomingSlot<
                '_, Self::Incoming, ingress::Admission,
            >>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        native: &mut Input<'_, 'd, ID, Self, F, O>,
        mode: &mut M,
        report: &mut P,
    ) -> Result<(), crate::conn::Error>
    where
        O: sark_core::body::credit::Origin,
        M: Transitions<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy,
        P: crate::server::app::Response<conn::Id<'d, ID>>;

    fn respond_incoming<O, M, F, P>(
        self: std::pin::Pin<&mut Self>,
        input: sark_core::body::credit::Loan<
            slot::Occupied<'_, IncomingSlot<'_, Self::Incoming>>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        native: &mut ResponseTurn<'_, 'd, ID, Self, M, F, P>,
        response: ResponseSlot<'_, 'd, Self::Duplex, Self::Fixed>,
    ) -> sark_core::manifold::schedule::ControlTurn<crate::conn::DataBlock>
    where
        O: sark_core::body::credit::Origin,
        M: Transitions<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy,
        P: crate::server::app::Response<conn::Id<'d, ID>>;

    fn poll_incoming<Q, O, M, F>(
        self: std::pin::Pin<&mut Self>,
        input: sark_core::body::credit::Loan<
            slot::Occupied<'_, IncomingTurn<'_, Self::Incoming, Q>>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        native: &mut Input<'_, 'd, ID, Self, F, O>,
        mode: &mut M,
        budget: std::num::NonZero<usize>,
    )
    where
        O: sark_core::body::credit::Origin,
        M: Transitions<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy;
}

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
    type Write: event::Receipt;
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
        egress: slot::Occupied<'_, o3::buffer::segments::Source<'d>>,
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
        _: slot::Occupied<'_, o3::buffer::segments::Source<'d>>,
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

    fn retained((stream, _): Self::Write, charge: hold::Charge) -> (Self::Tag, Self::Receipt) {
        (stream, Some(event::Retirement {
            stream_id: stream,
            charge,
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
        egress: slot::Occupied<'_, o3::buffer::segments::Source<'d>>,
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

fn rejected<'d, ID: Identity + 'd, R: Application<'d, ID>>(
    failure: sark_core::manifold::schedule::Insert<stream::Key, Resident<'d, ID, R>>,
) -> (stream::Key, numbers::ErrorCode) {
    use sark_core::manifold::schedule::Insert;
    match failure {
        Insert::Full { stream, .. } => (stream, numbers::ErrorCode::EnhanceYourCalm),
        Insert::Occupied { stream, .. } | Insert::Excluded { stream, .. } => {
            (stream, numbers::ErrorCode::InternalError)
        }
    }
}
