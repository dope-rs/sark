//! Generated-task HTTP/2 execution with pre-FIN request construction.

use core::convert::Infallible;
use std::pin;

use dope::core::executor::task::storage::fixed::schedule::queue::Wake;

use dope::{
    core::driver::{
        self,
        route::Identity,
        schedule::{
            app::Work,
            ready::task::owner::{Owner, Scope},
        },
    },
    manifold::network::listener::{conn, handler},
    net::link::egress::data,
};
use o3::{
    alloc,
    buffer::segments,
    depot::{heap, map::direct},
    mem::slot,
};
use sark_core::{
    life,
    life::{exchange, mode},
    manifold::{server::drain, task, task::app::Spec},
    route,
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause},
};

use crate::{
    server::{self, app::Response},
    stream,
};

pub(in crate::server) mod app;
pub mod raw;
pub mod registry;
pub mod response;
pub mod timers;
pub mod works;

use app::turn::Schedule;
use timers::Transitions;

pub trait RequestTypes<'d>: Sized {
    type Incoming: raw::Inputs<'d> + raw::OutputLayout<'d>;
}

pub trait Worker<'d, ID: Identity + 'd>:
    Spec<'d, Target = Target<'d, ID>> + RequestTypes<'d> + Sized
{
    type Task;
    type Work: Schedule<'d, ID, Self>;

    fn rejection(error: &task::Error<Self::Admission>) -> route::Reject;

    fn register(self: pin::Pin<&Self>, owner: Owner<Self::Target>) -> Result<(), Self::OwnerCause>;

    fn try_retire(
        self: pin::Pin<&Self>,
        owner: Owner<Self::Target>,
    ) -> Result<(), Self::RetireCause>;

    fn has_work(self: pin::Pin<&Self>, scope: Scope<Self::Target>) -> bool;

    fn wake(self: pin::Pin<&mut Self>, scope: Scope<Self::Target>) -> Wake;

    fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self: pin::Pin<&mut Self>,
        task: raw::Removed<'_, Self::Task>,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    );

    fn drive_tasks<'turn, M, P, F>(
        self: pin::Pin<&mut Self>,
        native: &mut raw::Completion<'_, 'd, ID, Self, M, P, F>,
        requests: &mut raw::Requests<'d, Self, 9>,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, Self::Task>,
        limits: &server::Config,
        work: Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> (drain::Progress, bool)
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;
}

use crate::server::Target;

pub struct State<'d, ID: Identity + 'd, R: Worker<'d, ID>, D: timers::Policy<'d>> {
    pub(in crate::server) book: raw::Requests<'d, R, 9>,
    pub(in crate::server) task_index: direct::Table<stream::Key, R::Task>,
    pub(in crate::server) deadlines: D::State,
}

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

    fn owned(stream: stream::Key) -> Self::Tag;

    fn release(
        egress: slot::Occupied<'_, segments::raw::Data<'d, (), Infallible>>,
        tag: Self::Tag,
        cause: handler::Disposition,
    ) -> Option<owner::Effect<stream::Key>>;
}

impl<'d, ID: Identity> Transport<'d, ID> for mode::Disabled {
    type Tag = ();

    fn owned(_: stream::Key) {}

    fn release(
        _: slot::Occupied<'_, segments::raw::Data<'d, (), Infallible>>,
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

    fn owned(stream: stream::Key) -> stream::Key {
        stream
    }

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
