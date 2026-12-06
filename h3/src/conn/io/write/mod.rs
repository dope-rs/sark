use dope_quic::{stream::release, wire::stream::Id};
use o3::{
    buffer::hold::{self, evidence},
    depot::queue::group,
    mem::Rejected,
};

use crate::{
    conn,
    conn::{io, output},
    qpack::decoder::state::State,
    stream,
};

pub(crate) mod budget;
mod credit;
mod entry;
pub(in crate::conn) mod feedback;
pub(crate) mod plan;

pub(in crate::conn) use credit::Credit;
pub(in crate::conn) use entry::Entry;
pub(crate) use entry::Stage;

type Batch<T, const N: usize> = [(stream::Target, T); N];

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
        let [] = self
            .try_write::<evidence::Off, _, 1>([(target, entry)])
            .map_err(Rejected::discard)?;
        Ok(())
    }

    pub(in crate::conn) fn try_write<M: release::Mode, T: Stage<'d>, const N: usize>(
        &mut self,
        entries: Batch<T, N>,
    ) -> Result<M::Projection, Rejected<Batch<T, N>, conn::Error>> {
        let lane = budget::WriteClass::Regular.lane();
        let mut rest = entries.iter();
        let first = rest.next().map(|item| (&item.1, item.1.class()));
        let added = usize::from(
            first
                .as_ref()
                .is_some_and(|item| item.1 == budget::WriteClass::Regular),
        ) + rest
            .clone()
            .filter(|item| item.1.class() == budget::WriteClass::Regular)
            .count();
        if added != 0 {
            let queued = self.writes.lane_len(lane);
            if queued
                .checked_add(added)
                .is_none_or(|count| count > self.regular_write_limit)
            {
                return Err(Rejected::new(
                    entries,
                    conn::Error::QueueRegular {
                        queued,
                        additional: added,
                        limit: self.regular_write_limit,
                    },
                ));
            }
        }
        let mut regular = output::WriteCharge::default();
        let mut critical = output::WriteCharge::default();
        if let Some((entry, class)) = first {
            *match class {
                budget::WriteClass::Regular => &mut regular,
                budget::WriteClass::Critical => &mut critical,
            } = entry.charge();
        }
        for (_, entry) in rest {
            let class = entry.class();
            let charge = match class {
                budget::WriteClass::Regular => &mut regular,
                budget::WriteClass::Critical => &mut critical,
            };
            *charge = match class.try_add(*charge, entry.charge()) {
                Ok(next) => next,
                Err(error) => return Err(Rejected::new(entries, error)),
            };
        }
        let change = match self.write_budget.try_reserve(regular, critical) {
            Ok(change) => change,
            Err(error) => return Err(Rejected::new(entries, error)),
        };
        let slots = match group::Batch::new(&mut self.writes).and_then(|slot| {
            slot.bind(
                entries
                    .each_ref()
                    .map(|(target, entry)| (entry.class().lane(), target.stream_id().get())),
            )
        }) {
            Ok(slots) => slots,
            Err(error) => return Err(Rejected::new(entries, conn::Error::Egress(error))),
        };
        change.commit();
        let mut retained = hold::Charge::default();
        slots.insert_with(entries, |lane, write| {
            if M::ENABLED && lane == budget::WriteClass::Regular.lane() {
                let charge = write.retained();
                retained.logical_bytes += charge.logical_bytes;
                retained.resident_bytes += charge.resident_bytes;
                retained.owners += charge.owners;
            }
        });
        Ok(if M::ENABLED {
            retained.into()
        } else {
            M::Projection::default()
        })
    }

    pub(crate) fn has_write(&self, feedback: &State) -> bool {
        !feedback.is_empty() || !self.writes.is_empty()
    }

    pub(crate) fn front(&mut self) -> Option<io::raw::Front<'_, 'd>> {
        let order = [budget::WriteClass::Critical, budget::WriteClass::Regular]
            .map(|class| (class.lane(), class));
        let (class, source) = self.writes.select(order)?;
        Some(io::raw::Front {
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
