use crate::manifold::server;
use dope::core::driver::schedule::ready::node::owner::Scope::Any;
use dope::core::driver::schedule::{app::step::Flow, ready};
use dope_fiber::task::storage::fixed::schedule::ready::owned;
use dope_fiber::task::{context, storage::fixed::schedule::queue::Wake};
use dope_quic::{conn::id, wire::stream};
use sark_core::life::exchange::Id;
use sark_core::life::{self, Event};

pub mod ingress;
pub(super) mod receive;

pub(super) fn pending<'plane, 'd, const POLLED: bool, Q, O, const ID: u8>(
    selected: server::Selected<'plane, 'd, Q, ID>,
    requeue: context::Requeue,
    life: &mut O,
    parent: Option<ready::Target<'d>>,
) -> Flow
where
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
    queue: owned::Queue<'_, 'd, server::Handle<'d, ID>>,
    build: bool,
) -> Flow {
    if build || !matches!(queue.readiness(Any), Wake::Idle) {
        Flow::Batch
    } else {
        Flow::Yield
    }
}
