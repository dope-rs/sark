use std::{convert::Infallible, mem::ManuallyDrop, ptr};

use dope_quic::{stream::send, wire::stream::Id};
use o3::{
    buffer::{
        hold::{self, evidence},
        storage::inline,
    },
    depot::{self, arena::linked, capacity, queue::group},
};

use sark_core::manifold::stream::Boundary;

use crate::{conn, conn::output, frame::Prefix, qpack::decoder::state::State, stream};

pub(crate) mod budget;
mod credit;
mod entry;
pub(in crate::conn) mod feedback;
mod permit;
pub(crate) mod plan;

pub(in crate::conn) use credit::Credit;
pub(in crate::conn) use entry::Entry;
pub(crate) use entry::Stage;
pub(in crate::conn) use permit::Permit;

pub(crate) struct Queues<'d> {
    pub(crate) writes: group::Ledger<output::Write<'d>, 2>,
    pub(in crate::conn) regular_write_limit: usize,
    pub(crate) write_budget: budget::WriteBudget,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Gate {
    Open,
    Held,
}

#[must_use = "the front retains its write until consumed"]
pub(crate) struct Front<'q, 'd> {
    source: group::Front<'q, output::Write<'d>, 2, false>,
    class: budget::WriteClass,
    budget: &'q mut budget::WriteBudget,
}

impl<'q, 'd> Front<'q, 'd> {
    pub(crate) fn target(&self) -> stream::Target {
        self.source.get().target()
    }

    pub(crate) fn retained(&self) -> hold::Charge {
        self.source.get().retained()
    }

    pub(crate) fn into_output(self) -> output::Write<'d> {
        <Self as send::raw::Batch<'d>>::admit(self).remove()
    }
}

pub(in crate::conn) const fn regular_limit(capacity: usize, maximum: usize) -> usize {
    capacity
        - match capacity / 16 {
            0 => 1,
            reserve if reserve < maximum => reserve,
            _ => maximum,
        }
}

impl<'d> Queues<'d> {
    /// Classifies a returned error after its exclusive admission guard has ended.
    /// Free slots and the two disjoint lanes then partition the fixed capacity.
    pub(crate) fn is_pressure(&self, error: &conn::Error) -> bool {
        match error {
            conn::Error::Egress(group::Error::Entries(shortage)) => {
                let capacity = self.writes.available()
                    + self.writes.lane_len(budget::WriteClass::Regular.lane())
                    + self.writes.lane_len(budget::WriteClass::Critical.lane());
                shortage.requested.get() <= capacity
            }
            _ => error.is_pressure(),
        }
    }

    pub(in crate::conn) fn enqueue(
        &mut self,
        target: stream::Target,
        entry: impl Stage<'d>,
    ) -> Result<(), conn::Error> {
        match Permit::new(self, [(target, entry)]) {
            Ok(permit) => {
                permit.commit::<evidence::Off>();
                Ok(())
            }
            Err(rejected) => Err(rejected.discard()),
        }
    }

    pub(crate) fn has_write(&self, feedback: &State) -> bool {
        !feedback.is_empty() || !self.writes.is_empty()
    }

    pub(crate) fn front(&mut self) -> Option<Front<'_, 'd>> {
        let order = [budget::WriteClass::Critical, budget::WriteClass::Regular]
            .map(|class| (class.lane(), class));
        let (class, source) = self.writes.select(order)?;
        Some(Front {
            source,
            class,
            budget: &mut self.write_budget,
        })
    }

    pub(crate) fn discard(
        &mut self,
        stream: Id,
    ) -> Result<hold::Charge, (conn::Error, hold::Charge)> {
        use group::drain::Drain;

        let class = budget::WriteClass::Regular;
        let mut retired = hold::Charge::default();
        let Some(mut drain) = Drain::new(&mut self.writes, stream.get(), class.lane()) else {
            return Ok(retired);
        };
        while let Some(item) = drain.next_entry() {
            let write = item.get();
            let charge = write.charge();
            let retained = write.retained();
            let next = match retired.try_add(retained) {
                Ok(next) => next,
                Err(error) => return Err((conn::Error::Retention(error), retired)),
            };
            drop(item.remove());
            self.write_budget.release(class, charge);
            retired = next;
        }
        Ok(retired)
    }
}

// SAFETY: the admitted Write fixes its exact counts and remains in this slot.
unsafe impl<'q, 'd> send::raw::Batch<'d> for Front<'q, 'd> {
    type Admitted = group::Front<'q, output::Write<'d>, 2, true>;
    type Error = Infallible;

    fn demand(&self) -> Result<(usize, usize, usize, capacity::Count), Infallible> {
        Ok(self.source.get().demand())
    }

    fn admit(self) -> Self::Admitted {
        let charge = self.source.get().charge();
        let source = self.source.unlink();
        self.budget.release(self.class, charge);
        source
    }

    unsafe fn publish(
        owner: Self::Admitted,
        nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    ) -> send::Boundary {
        let mut front = ManuallyDrop::new(owner);
        let boundary = match front.get().boundary() {
            Boundary::More => send::Boundary::More,
            Boundary::End => send::Boundary::End,
        };
        let value = ptr::from_mut(front.get_mut());
        let mut nodes = ManuallyDrop::new(nodes);
        // SAFETY: this same initialized owner consumes each field exactly once.
        // The admitted DATA length is unchanged; publication has no fallible step.
        unsafe {
            match &mut *ptr::addr_of_mut!((*value).content) {
                output::Content::Wire { prefix, payload } => {
                    match prefix {
                        Prefix::Inline(bytes) => {
                            if !bytes.is_empty() {
                                linked::raw::Reserve::append(
                                    depot::raw::Proof::new(&mut nodes),
                                    send::Buffer::Inline(ptr::read(bytes)),
                                );
                            }
                        }
                        Prefix::Owned(bytes) => owned(bytes, &mut nodes),
                    }
                    if let Some(bytes) = payload {
                        owned(bytes, &mut nodes);
                    }
                }
                output::Content::Data { length, payload } => {
                    let packed = length.pack();
                    let mut prefix = inline::Bytes::new();
                    let fill = inline::Fill::new(&mut prefix);
                    let (fill, _) = fill.write::<1, 23>(b"\0".into());
                    let (_, _) = fill.write::<8, 15>((&packed).into());
                    linked::raw::Reserve::append(
                        depot::raw::Proof::new(&mut nodes),
                        send::Buffer::Inline(prefix),
                    );
                    if let Some(payload) = payload {
                        if length.get() == 0 {
                            ptr::drop_in_place(payload);
                        } else {
                            linked::raw::Reserve::append(
                                depot::raw::Proof::new(&mut nodes),
                                ptr::read(payload),
                            );
                        }
                    }
                }
            }
        }
        ManuallyDrop::into_inner(front).forget();
        boundary
    }
}

unsafe fn owned<'d>(
    bytes: &mut Vec<u8>,
    nodes: &mut ManuallyDrop<
        linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    >,
) {
    // SAFETY: the original admitted front consumes this field once.
    // The same exact reserve contains one slot for every nonempty field.
    unsafe {
        if bytes.is_empty() {
            ptr::drop_in_place(bytes);
        } else {
            linked::raw::Reserve::append(
                depot::raw::Proof::new(nodes),
                send::Buffer::Owned(ptr::read(bytes)),
            );
        }
    }
}
