use crate::manifold::server::Handle;
use dope::core::driver::schedule::ready::node::owner::Scope::Any;
use dope::core::driver::schedule::{app::step::Flow, ready};
use dope_quic::{conn::id, wire::stream};
use sark_core::life::{self, Event, exchange::Id};
use sark_core::manifold::task::entry::{Attached as _, Detached, Record as _};

pub mod ingress;
pub(super) mod receive;

pub(super) fn pending<'d, const POLLED: bool, R, O, const ID: u8>(
    selected: R,
    requeue: bool,
    life: &mut O,
    parent: Option<ready::Target<'d>>,
) -> Flow
where
    R: Detached<Target = Handle<'d, ID>>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>,
{
    let mut entry = selected.resume(requeue);
    if POLLED {
        let target = *entry.target();
        life.observe(Event::TaskPollPending(Id::new(
            target.connection(),
            target.stream(),
        )));
    }
    if let Some(parent) = parent {
        parent.wake();
    } else if !requeue {
        return entry.notify(Any);
    }
    Flow::Batch
}
