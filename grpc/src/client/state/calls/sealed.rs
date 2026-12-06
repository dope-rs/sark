use o3::depot::{
    self,
    arena::linked::{self, fifo},
};
use sark_core::manifold::stream::Boundary;

use crate::client::state::calls::{Pending, Response};

pub(in crate::client) struct Record<'d> {
    pub(in crate::client) response: Option<Response<'d>>,
    pub(super) requests: fifo::Fifo,
    pub(super) boundary: Boundary,
}

pub(super) fn queue<'a>(
    record: &'a mut Record<'_>,
    arena: &'a depot::raw::Arena<Pending>,
) -> linked::raw::Bound<'a, Pending> {
    // SAFETY: A live call holds one disjoint partition of its Store's request arena.
    unsafe { arena.queue(&mut record.requests) }
}

pub(super) fn clear(record: &mut Record<'_>, arena: &depot::raw::Arena<Pending>) {
    let mut queue = queue(record, arena);
    while queue.pop_front().is_some() {}
}

pub(super) fn back<'a>(
    record: &mut Record<'_>,
    arena: &'a mut depot::raw::Arena<Pending>,
) -> Option<&'a mut Pending> {
    let back = record.requests.back()?;
    // SAFETY: This unchanged tail belongs to the same Store as the call.
    Some(unsafe { arena.back_mut(back) })
}

pub(super) fn append(
    record: &mut Record<'_>,
    claim: linked::raw::Live<Pending, &linked::raw::Store<Pending>>,
) {
    // SAFETY: Store::send and Store::end claim from this call's own request arena.
    let same = unsafe { depot::raw::Proof::new((claim, &mut record.requests)) };
    linked::raw::Live::push_back(same);
}

pub(super) fn try_permit(
    arena: &mut depot::raw::Arena<Pending>,
) -> Result<linked::raw::Permit<'_, Pending, ()>, crate::Status> {
    let Some(permit) = arena.permit() else {
        return Err(crate::Status::new(
            crate::Code::ResourceExhausted,
            crate::Reason::PendingRequests,
        ));
    };
    Ok(permit)
}
