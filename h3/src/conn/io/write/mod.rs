use dope_quic::{stream::release, wire::stream::Id};
use o3::{
    buffer::hold::{self, evidence},
    depot::queue::group,
    mem::Rejected,
};

use sark_core::route::fault;

use crate::{
    conn::{
        self, Refusal,
        io::sealed,
        output::{self, WriteCharge},
    },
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
    pub(super) fn regular(
        &self,
        charge: WriteCharge,
        count: usize,
    ) -> Result<WriteCharge, conn::Error> {
        if count > self.regular_write_limit {
            return Err(conn::Error::QueueRegular(fault::Full {
                used: 0,
                added: count,
                limit: self.regular_write_limit,
            }));
        }
        self.write_budget
            .check(charge, budget::WriteClass::Regular)?;
        Ok(charge)
    }

    pub(in crate::conn) fn enqueue<const CRITICAL: bool>(
        &mut self,
        target: stream::Target,
        entry: impl Stage<'d>,
    ) -> Result<(), Refusal> {
        let [] = self
            .try_write::<evidence::Off, _, CRITICAL>(target, entry)
            .map_err(Rejected::discard)?;
        Ok(())
    }

    pub(super) fn try_write<M: release::Mode, T: Stage<'d>, const CRITICAL: bool>(
        &mut self,
        target: stream::Target,
        entry: T,
    ) -> Result<M::Projection, Rejected<(T, WriteCharge), Refusal>> {
        let charge = entry.charge();
        let zero = WriteCharge::default();
        let (regular, critical) = if CRITICAL {
            (zero, charge)
        } else {
            (charge, zero)
        };
        sealed::append::<M, _, _, 1, 0, CRITICAL>(
            self,
            [(target, entry)],
            [[]],
            Ok(regular),
            critical,
            (),
        )
        .map_err(|rejected| {
            let (([(_, entry)], _), Ok(error)) = rejected.into_parts();
            Rejected::new((entry, charge), error)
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

        let key = stream.get();
        let mut retired = hold::Charge::default();
        for class in [budget::WriteClass::Critical, budget::WriteClass::Regular] {
            let Some(mut drain) = Drain::new(&mut self.writes, key, class.lane()) else {
                continue;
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
        }
        Ok(retired)
    }
}
