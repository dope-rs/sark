use crate::manifold::server;
use dope::core::driver::schedule::ready::task::owner::Scope::Any;
use dope::core::executor::task::storage::fixed::schedule::ready::owned;
use dope::core::{
    driver::schedule::{app::step::Flow, ready},
    executor::task::{
        context,
        storage::fixed::schedule::{self, queue::Wake},
    },
};
use dope_quic::{conn::id, wire::stream};
use o3::mem::{Lease, lease};
use sark_core::life::exchange::Id;
use sark_core::life::{self, Event};
use std::pin;

pub mod ingress;
pub(super) mod receive;

type Place<'a, 'd, const ID: u8> = owned::Dequeued<'a, 'd, server::Handle<'d, ID>>;
type Record<'a, 'd, Q, P, const ID: u8> =
    schedule::raw::Record<'a, 'd, Q, server::Handle<'d, ID>, Place<'a, 'd, ID>, P>;

pub(super) fn pending<'plane, 'd, const POLLED: bool, Q, P, O, const ID: u8>(
    selected: Lease<Record<'plane, 'd, Q, P, ID>, lease::Open>,
    requeue: context::Requeue,
    life: &mut O,
    parent: Option<ready::Target<'d>>,
) -> Flow
where
    P: schedule::raw::Variant<Q>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>,
{
    let mut entry = if requeue == context::Requeue::Requested {
        selected.into_parts().0.enqueue()
    } else {
        selected.into_parts().0.idle()
    };
    if POLLED {
        let target = *entry.target();
        life.observe(Event::TaskPollPending(Id::new(
            target.connection(),
            target.stream(),
        )));
    }
    if let Some(parent) = parent {
        parent.wake();
        return Flow::Batch;
    }
    if requeue == context::Requeue::Requested || !matches!(entry.try_wake(Any), Wake::Idle) {
        Flow::Batch
    } else {
        Flow::Yield
    }
}

pub(super) fn flow<'d, const ID: u8>(
    queue: pin::Pin<&owned::Queue<'d, server::Handle<'d, ID>>>,
    build: bool,
) -> Flow {
    if build || !matches!(queue.readiness(Any), Wake::Idle) {
        Flow::Batch
    } else {
        Flow::Yield
    }
}
