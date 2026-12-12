use dope_quic::{stream::release, wire::stream::Id};
use o3::{
    buffer::hold::{self, evidence},
    depot::queue::group,
    mem::Rejected,
};

use crate::{
    conn,
    conn::{Refusal, io::{Batch, sealed}, output},
    qpack::decoder::state::State,
    stream,
};

pub(crate) mod budget;
mod credit;
mod entry;
pub(in crate::conn) mod feedback;
pub(crate) mod plan;

pub(in crate::conn) use credit::Credit;
pub(crate) use entry::Stage;
pub(in crate::conn) use entry::{Entry, Fin};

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

pub(in crate::conn) const fn regular_limit(capacity: usize, maximum: usize) -> usize {
    capacity
        - match capacity / 16 {
            0 => 1,
            reserve if reserve < maximum => reserve,
            _ => maximum,
        }
}

impl<'d> Queues<'d> {
    pub(in crate::conn) fn enqueue<const CRITICAL: bool>(
        &mut self,
        target: stream::Target,
        entry: impl Stage<'d>,
    ) -> Result<(), Refusal> {
        let charge = entry.charge();
        let zero = output::WriteCharge::default();
        let (regular, critical) = if CRITICAL {
            (zero, charge)
        } else {
            (charge, zero)
        };
        let [] = self
            .try_write::<evidence::Off, _, 1, CRITICAL>([(target, entry)], Ok(regular), critical)
            .map_err(Rejected::discard)?;
        Ok(())
    }

    pub(in crate::conn) fn try_write<
        M: release::Mode,
        T: Stage<'d>,
        const N: usize,
        const CRITICAL_FIRST: bool,
    >(
        &mut self,
        entries: Batch<T, N>,
        regular: Result<output::WriteCharge, output::Overflow>,
        critical: output::WriteCharge,
    ) -> Result<M::Projection, Rejected<Batch<T, N>, Refusal>> {
        let entries = (entries, [const { [] }; N]);
        sealed::append::<M, T, (), N, 0, CRITICAL_FIRST>(self, entries, regular, critical, ())
            .map_err(|rejected| {
                let ((entries, _), Ok(error)) = rejected.into_parts();
                Rejected::new(entries, error)
            })
    }

    pub(crate) fn has_write(&self, feedback: &State) -> bool {
        !feedback.is_empty() || !self.writes.is_empty()
    }

    pub(crate) fn front(&mut self) -> Option<sealed::Front<'_, 'd>> {
        let order = [budget::WriteClass::Critical, budget::WriteClass::Regular]
            .map(|class| (class.lane(), class));
        let (class, source) = self.writes.select(order)?;
        Some(sealed::Front {
            source,
            class,
            budget: &mut self.write_budget,
            output: [],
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
            let next = match retired.try_add(write.content.retained()) {
                Ok(next) => next,
                Err(error) => return Err((conn::Error::Retention(error), retired)),
            };
            let debit = write.content.charge();
            drop(item.remove());
            self.write_budget.release(class, debit);
            retired = next;
        }
        Ok(retired)
    }
}
