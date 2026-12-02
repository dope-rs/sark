use dope_quic::{stream::send, wire::stream::Id};
use o3::{
    buffer::hold,
    depot::queue::{group, ring},
};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::section::rules;

use crate::{conn, conn::output, qpack::decoder::state::State, stream};

pub(crate) mod budget;
mod credit;
mod entry;
pub(in crate::conn) mod feedback;
mod permit;
pub(in crate::conn) mod plan;

pub(in crate::conn) use credit::Credit;
pub(in crate::conn) use entry::{Entry, Stage};
pub(in crate::conn) use permit::Permit;

impl<'d> Stage<'d> for crate::frame::Prefix {
    fn class(&self) -> budget::WriteClass {
        budget::WriteClass::Critical
    }

    fn charge(&self) -> output::WriteCharge {
        self.charge()
    }

    fn into_write(self, target: stream::Target) -> output::Write<'d> {
        output::Write::single(target, self, Boundary::More)
    }
}

impl<'d> Stage<'d> for ring::Front<'_, ring::Fifo<(crate::frame::Prefix, u64)>> {
    fn class(&self) -> budget::WriteClass {
        budget::WriteClass::Critical
    }

    fn charge(&self) -> output::WriteCharge {
        self.get().0.charge()
    }

    fn into_write(self, target: stream::Target) -> output::Write<'d> {
        output::Write::single(target, self.remove().0, Boundary::More)
    }
}

impl<'d, P: rules::Policy, A: rules::Push, H: sark_http::field::metadata::block::Initial>
    conn::Connection<'d, P, A, H>
{
    pub(crate) fn publish_encoder(&mut self) -> Result<(), conn::Error> {
        let Some(front) = self
            .qpack
            .pending_encoder
            .as_mut()
            .and_then(ring::Fifo::front_entry)
        else {
            return Ok(());
        };
        let target = self
            .session
            .qpack_encoder
            .ok_or(conn::Error::EncoderMissing)?;
        self.queues.enqueue(target, front)
    }
}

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

    fn into_owning(self) -> group::Front<'q, output::Write<'d>, 2, true> {
        let charge = self.source.get().charge();
        let source = self.source.unlink();
        self.budget.release(self.class, charge);
        source
    }

    pub(crate) fn into_output(self) -> output::Write<'d> {
        self.into_owning().remove()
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
                permit.commit::<hold::evidence::Off>();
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
        let result = (|| {
            let Some(mut drain) = Drain::new(&mut self.writes, stream.get(), class.lane()) else {
                return Ok(());
            };
            while let Some(item) = drain.next_entry() {
                let write = item.get();
                let charge = write.charge();
                let retained = write.retained();
                let next = retired.try_add(retained).map_err(conn::Error::Retention)?;
                drop(item.remove());
                self.write_budget.release(class, charge);
                retired = next;
            }
            Ok(())
        })();
        result.map(|()| retired).map_err(|error| (error, retired))
    }
}

mod raw {
    use super::*;
    use o3::{
        depot::{arena::linked, capacity},
        mem::slot,
    };
    use std::{
        convert::Infallible,
        mem::{ManuallyDrop, MaybeUninit},
        ptr,
    };

    // SAFETY: the admitted Write fixes its exact counts and remains in this slot.
    unsafe impl<'q, 'd> send::raw::Batch<'d> for Front<'q, 'd> {
        type Admitted = group::Front<'q, output::Write<'d>, 2, true>;
        type Error = Infallible;

        fn demand(&self) -> Result<(usize, usize, usize, capacity::Count), Infallible> {
            Ok(self.source.get().demand())
        }

        fn admit(self) -> Self::Admitted {
            self.into_owning()
        }

        unsafe fn publish(
            owner: Self::Admitted,
            nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
        ) -> send::Boundary {
            let mut front = ManuallyDrop::new(owner);
            let boundary = {
                // The owning front retains this initialized Write until all fields move.
                let value = unsafe {
                    slot::raw::Vacant::new(
                        &mut *ptr::from_mut(front.get_mut())
                            .cast::<MaybeUninit<output::Write<'d>>>(),
                    )
                    .assume_init()
                };
                unsafe { output::Write::publish(value, nodes) }
            };
            ManuallyDrop::into_inner(front).forget();
            boundary
        }
    }
}
