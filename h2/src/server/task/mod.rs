//! Generated-task HTTP/2 execution with pre-FIN request construction.

use core::convert::Infallible;

use dope::{
    core::driver::route::Identity,
    manifold::network::listener::{conn, handler},
};
use o3::{alloc, buffer::hold, depot::heap, mem::slot};
use sark_core::{
    life,
    life::{exchange, mode, owners},
    manifold::schedule,
};
use sark_http::owner::{self, cause};

use crate::{conn::event, frame::numbers, stream};

pub use requests::Requests;
type Carrier<'d, ID, R, M, D, A, G> = crate::server::runtime::app::State<'d, ID, A, (R, M, D), G>;

mod app;
pub(in crate::server) mod registry;
pub(in crate::server) mod requests;
pub mod response;
mod state;
pub mod timers;
pub mod works;

pub use crate::server::payload::Error as PayloadError;
pub use crate::server::state::Transitions;
pub use app::drive::{
    ConsumeHead, Diagnostics, Output, OutputLayout, Streams, begin_buffered, begin_duplex,
    begin_guarded, begin_guarded_duplex, begin_guarded_task, begin_task, cancel, consume_complete,
    consume_stream, guard_buffered_finished, guard_buffered_open, guard_duplex,
    guard_task_finished, guard_task_open, guarded_ready, ready, receive, receive_duplex,
    receive_finished, receive_output, receive_pending_duplex, receive_ready, receive_task_finished,
    reject_duplex, respond_duplex, resume_body, task_finished, task_open, task_receive, write_body,
    write_duplex, write_duplex_head, write_end, write_fixed, write_head, write_status, write_task,
};
pub use app::handoffs::Completion;
pub use app::turn::schedule::Schedule;
pub use registry::{
    Entry as TaskEntry, Index as TaskIndex, Removed as RemovedTask, Table as TaskTable,
    Vacant as TaskVacant,
};
pub(in crate::server) use state::State;

pub trait Inputs<'d>: Sized {
    fn reset<C: Copy, F, E, O, M, const LOCAL: bool, const CLOSED: bool>(
        input: sark_core::body::credit::raw::Loan<o3::mem::slot::Occupied<'_, Self>, O>,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            sark_http::field::metadata::section::rules::RejectPush,
            E,
        >,
        connection_id: C,
        key: crate::stream::Key,
        mode: &mut M,
        code: crate::frame::numbers::ErrorCode,
    ) -> Result<(), crate::server::payload::Error>
    where
        F: sark_http::field::metadata::section::rules::Policy,
        E: crate::conn::event::Evidence,
        O: sark_core::body::credit::Origin,
        M: sark_core::life::Mode<C, crate::stream::Key>;
}

impl<'d> Inputs<'d> for core::convert::Infallible {
    fn reset<C: Copy, F, E, O, M, const LOCAL: bool, const CLOSED: bool>(
        input: sark_core::body::credit::raw::Loan<o3::mem::slot::Occupied<'_, Self>, O>,
        _: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        _: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            sark_http::field::metadata::section::rules::RejectPush,
            E,
        >,
        _: C,
        _: crate::stream::Key,
        _: &mut M,
        _: crate::frame::numbers::ErrorCode,
    ) -> Result<(), crate::server::payload::Error>
    where
        F: sark_http::field::metadata::section::rules::Policy,
        E: crate::conn::event::Evidence,
        O: sark_core::body::credit::Origin,
        M: sark_core::life::Mode<C, crate::stream::Key>,
    {
        match *input.get() {}
    }
}

pub trait RequestTypes<'d>: Sized {
    type Incoming: Inputs<'d> + OutputLayout<'d>;
}

pub trait Worker<'d, ID: Identity + 'd>:
    sark_core::manifold::task::app::Spec<'d, Target = Target<'d, ID>> + RequestTypes<'d> + Sized
{
    type Task;
    type Work: Schedule<'d, ID, Self>;

    fn rejection(
        error: &sark_core::manifold::task::Error<Self::Admission>,
    ) -> sark_core::route::Reject;

    fn register(
        self: std::pin::Pin<&Self>,
        owner: dope::core::driver::schedule::ready::task::owner::Owner<Self::Target>,
    ) -> Result<(), Self::OwnerCause>;

    fn try_retire(
        self: std::pin::Pin<&Self>,
        owner: dope::core::driver::schedule::ready::task::owner::Owner<Self::Target>,
    ) -> Result<(), Self::RetireCause>;

    fn has_work(
        self: std::pin::Pin<&Self>,
        scope: dope::core::driver::schedule::ready::task::owner::Scope<Self::Target>,
    ) -> bool;

    fn wake(
        self: std::pin::Pin<&mut Self>,
        scope: dope::core::driver::schedule::ready::task::owner::Scope<Self::Target>,
    ) -> bool;

    fn cancel(self: std::pin::Pin<&mut Self>, task: RemovedTask<'_, Self::Task>) -> bool;

    fn drive_tasks<'turn, M, P, F>(
        self: std::pin::Pin<&mut Self>,
        native: &mut Completion<'_, 'd, ID, Self::Task, Self, M, P, F>,
        work: dope::core::driver::schedule::app::Work<'turn, 'd>,
        driver: &mut dope::core::driver::Local<'d>,
    ) -> (sark_core::manifold::server::drain::Progress, bool)
    where
        M: Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy;
}

pub trait SyncCases<'d>: RequestTypes<'d> + sark_core::decode::Decode<'d, Egress: 'd> {
    fn begin<E, C: Copy, P>(
        &self,
        head: sark_http::field::metadata::section::state::RetainedHead<
            <Self::Plan as sark_http::field::metadata::section::Policy>::Block,
            sark_http::field::metadata::section::state::Selected<Self::Plan>,
        >,
        requests: &mut Requests<'d, Self, 7>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            Self::Plan,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            sark_http::field::metadata::section::rules::RejectPush,
            E,
        >,
        key: stream::Key,
        boundary: sark_core::manifold::stream::Boundary,
        owner: C,
        work: dope::core::driver::schedule::app::Work<'_, 'd>,
        limits: crate::server::Config,
        report: &mut P,
    ) -> Result<core::ops::ControlFlow<crate::frame::numbers::ErrorCode>, crate::conn::Error>
    where
        E: crate::conn::event::Evidence,
        P: crate::server::app::Diagnostic<Infallible, C>;

    fn data<O: sark_core::body::credit::Origin, E, const DATA: usize>(
        &self,
        input: sark_core::body::credit::raw::Loan<
            o3::mem::slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 7>>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            Self::Plan,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            sark_http::field::metadata::section::rules::RejectPush,
            E,
        >,
        data: [crate::conn::event::DataPayload<'d>; DATA],
        boundary: sark_core::manifold::stream::Boundary,
        limits: crate::server::Config,
    ) -> schedule::ControlTurn<crate::conn::DataBlock>
    where
        E: crate::conn::event::Evidence;

    unsafe fn select<O: sark_core::body::credit::Origin, E, C: Copy, P>(
        &self,
        input: sark_core::body::credit::raw::Loan<
            o3::mem::slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 7>>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            Self::Plan,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            sark_http::field::metadata::section::rules::RejectPush,
            E,
        >,
        owner: C,
        limits: crate::server::Config,
        report: &mut P,
    ) -> schedule::ControlTurn<crate::conn::DataBlock>
    where
        E: crate::conn::event::Evidence,
        P: crate::server::app::Diagnostic<Infallible, C>;
}

pub trait TaskCases<'d, ID: Identity + 'd>: Worker<'d, ID> {
    fn begin<M, P>(
        self: core::pin::Pin<&mut Self>,
        head: sark_http::field::metadata::section::state::RetainedHead<
            <Self::Plan as sark_http::field::metadata::section::Policy>::Block,
            sark_http::field::metadata::section::state::Selected<Self::Plan>,
        >,
        requests: &mut Requests<'d, Self, 9>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            Self::Plan,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
        key: stream::Key,
        boundary: sark_core::manifold::stream::Boundary,
        owner: conn::Id<'d, ID>,
        parent: dope::core::driver::schedule::ready::Target<'d>,
        tasks: &mut registry::Table,
        index: &mut registry::Index<Self::Task>,
        work: dope::core::driver::schedule::app::Work<'_, 'd>,
        limits: crate::server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> Result<core::ops::ControlFlow<crate::frame::numbers::ErrorCode>, crate::conn::Error>
    where
        M: Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>;

    fn begin_prefixed<M, P, const PREFIX: usize>(
        self: core::pin::Pin<&mut Self>,
        head: sark_http::field::metadata::section::state::RetainedHead<
            <sark_http::field::metadata::section::rules::RetainRaw<PREFIX> as sark_http::field::metadata::section::Policy>::Block,
            sark_http::field::metadata::section::state::Selected<sark_http::field::metadata::section::rules::RetainRaw<PREFIX>>,
        >,
        requests: &mut Requests<'d, Self, 9>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            sark_http::field::metadata::section::rules::RetainRaw<PREFIX>,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
        key: stream::Key,
        boundary: sark_core::manifold::stream::Boundary,
        owner: conn::Id<'d, ID>,
        parent: dope::core::driver::schedule::ready::Target<'d>,
        tasks: &mut registry::Table,
        index: &mut registry::Index<Self::Task>,
        work: dope::core::driver::schedule::app::Work<'_, 'd>,
        limits: crate::server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> Result<core::ops::ControlFlow<crate::frame::numbers::ErrorCode>, crate::conn::Error>
    where
        M: Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>;

    fn data<O: sark_core::body::credit::Origin, F, M, P, const DATA: usize>(
        self: core::pin::Pin<&mut Self>,
        input: sark_core::body::credit::raw::Loan<
            o3::mem::slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 9>>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
        data: [crate::conn::event::DataPayload<'d>; DATA],
        boundary: sark_core::manifold::stream::Boundary,
        owner: conn::Id<'d, ID>,
        parent: dope::core::driver::schedule::ready::Target<'d>,
        tasks: &mut registry::Table,
        index: &mut registry::Index<Self::Task>,
        limits: crate::server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<crate::conn::DataBlock>
    where
        F: sark_http::field::metadata::section::rules::Policy,
        M: Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>;

    unsafe fn select<O: sark_core::body::credit::Origin, F, M, P, const LANE: usize>(
        self: core::pin::Pin<&mut Self>,
        input: sark_core::body::credit::raw::Loan<
            o3::mem::slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 9>>,
            O,
        >,
        ledger: &mut sark_core::body::credit::raw::Ledger<'_, O>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
        owner: conn::Id<'d, ID>,
        parent: dope::core::driver::schedule::ready::Target<'d>,
        tasks: &mut registry::Table,
        index: &mut registry::Index<Self::Task>,
        limits: crate::server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<crate::conn::DataBlock>
    where
        F: sark_http::field::metadata::section::rules::Policy,
        M: Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>;
}

/// # Safety
/// The case matches the original selected task product and its request phase.
pub unsafe trait Queued<'d, ID: Identity + 'd, R: RequestTypes<'d>>:
    sark_core::manifold::task::Storage<'d> + BodyResume<'d, ID>
{
    fn poll_selected<'plane, 'call, 'turn, 'row, Task, M, P, F>(
        selected: o3::mem::Lease<
            dope::core::executor::task::storage::fixed::schedule::selected::State<
                'plane,
                'd,
                Self,
                Target<'d, ID>,
                Target<'d, ID>,
            >,
            o3::mem::lease::Open,
        >,
        cx: dope::core::executor::task::Context<'call, 'd>,
        permit: dope::core::driver::schedule::app::Permit<'turn, 'd>,
        quotas: &mut Self::Quotas,
        native: &mut Completion<'row, 'd, ID, Task, R, M, P, F>,
        published: &mut bool,
    ) -> (
        dope::core::driver::schedule::app::step::Flow,
        schedule::ControlTurn<crate::conn::DataBlock>,
    )
    where
        'd: 'call,
        'turn: 'call,
        M: Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy;

    /// # Safety
    /// Entry and row name the same published Head. The exclusive native
    /// connection retains its idle-header admission through consumption.
    unsafe fn consume_head<'slot, 'reg, 'row, Task, M, P, F>(
        entry: dope::core::executor::task::storage::fixed::schedule::Entry<
            'slot,
            'd,
            Self,
            Target<'d, ID>,
            Target<'d, ID>,
        >,
        registered: registry::Entry<'reg, Task>,
        row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
        quotas: &mut Self::Quotas,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        M: Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>,
        F: sark_http::field::metadata::section::rules::Policy;
}

/// # Safety
/// Only the held Body selected by the original committed stream may resume.
pub unsafe trait BodyResume<'d, ID: Identity + 'd>: Sized {
    /// # Safety
    /// The original Streaming output owns this task's held Body permission.
    unsafe fn resume(
        entry: dope::core::executor::task::storage::fixed::schedule::Entry<
            '_,
            'd,
            Self,
            Target<'d, ID>,
            Target<'d, ID>,
        >,
    );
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

    fn observe(_: Self::Receipt, _: &mut Self, _: conn::Id<'d, ID>, _: owner::Change) {}

    fn release(
        egress: slot::Occupied<'_, o3::buffer::segments::raw::Data<'d, (), Infallible>>,
        tag: Self::Tag,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>>;
}

impl<'d, ID: Identity> Transport<'d, ID> for mode::Disabled {
    type Tag = ();
    type Write = ();
    type Receipt = ();

    fn owned(_: stream::Key) {}
    fn retained(_: (), _: hold::Charge) -> ((), ()) {
        ((), ())
    }

    fn release(
        _: slot::Occupied<'_, o3::buffer::segments::raw::Data<'d, (), Infallible>>,
        _: (),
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
    type Write = (stream::Key, usize);
    type Receipt = Option<event::Retirement>;

    fn owned(stream: stream::Key) -> stream::Key {
        stream
    }

    fn retained((stream, _): Self::Write, charge: hold::Charge) -> (Self::Tag, Self::Receipt) {
        (
            stream,
            Some(event::Retirement {
                stream_id: stream,
                charge,
            }),
        )
    }

    fn observe(
        receipt: Self::Receipt,
        mode: &mut Self,
        conn: conn::Id<'d, ID>,
        change: owner::Change,
    ) {
        if let Some(receipt) = receipt {
            owners::Projection::new(mode).apply(owner::Effect::new(
                identify(conn, receipt.stream_id),
                receipt.charge,
                change,
            ));
        }
    }

    fn release(
        egress: slot::Occupied<'_, o3::buffer::segments::raw::Data<'d, (), Infallible>>,
        tag: stream::Key,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>> {
        let charge = dope::net::link::egress::data::raw::Payload::charge(&*egress);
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

pub(in crate::server::task) enum Sync {
    Armed,
    Finished,
}

pub(in crate::server) fn release_retired<C: Copy, M: life::Mode<C, stream::Key>>(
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

pub fn incoming_error(
    slot: sark_core::manifold::schedule::Insert<crate::stream::Key, ()>,
    released: Result<(), crate::server::payload::Error>,
) -> crate::conn::Error {
    match released {
        Ok(()) => crate::conn::Error::Incoming(slot),
        Err(crate::server::payload::Error::Body(error)) => {
            crate::conn::Error::IncomingBody { slot, error }
        }
        Err(crate::server::payload::Error::Segments(error)) => {
            crate::conn::Error::IncomingSegments { slot, error }
        }
    }
}

pub fn reject_code(error: sark_core::route::Reject) -> numbers::ErrorCode {
    match error {
        sark_core::route::Reject::BadRequest => numbers::ErrorCode::ProtocolError,
        sark_core::route::Reject::Internal => numbers::ErrorCode::InternalError,
        sark_core::route::Reject::Unavailable => numbers::ErrorCode::RefusedStream,
        sark_core::route::Reject::PayloadTooLarge => numbers::ErrorCode::EnhanceYourCalm,
    }
}
