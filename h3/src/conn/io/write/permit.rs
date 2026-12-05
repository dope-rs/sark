use dope_quic::stream::release;
use o3::{buffer::hold, depot::queue::group, mem};

use crate::{
    conn,
    conn::{
        io::write::{Entry, Queues, Stage, budget},
        output,
    },
    stream,
};

pub(in crate::conn) struct Permit<'a, 'd, const N: usize, T = Entry<'d>> {
    slots: group::raw::Entry<'a, output::Write<'d>, 2, N>,
    change: budget::Change<'a>,
    entries: [(stream::Target, T); N],
}

impl<'a, 'd, const N: usize, T: Stage<'d>> Permit<'a, 'd, N, T> {
    pub(in crate::conn) fn new(
        queues: &'a mut Queues<'d>,
        entries: [(stream::Target, T); N],
    ) -> Result<Self, mem::Rejected<[(stream::Target, T); N], conn::Error>> {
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
            let queued = queues.writes.lane_len(lane);
            if queued
                .checked_add(added)
                .is_none_or(|count| count > queues.regular_write_limit)
            {
                return Err(mem::Rejected::new(
                    entries,
                    conn::Error::QueueRegular {
                        queued,
                        additional: added,
                        limit: queues.regular_write_limit,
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
                Err(error) => return Err(mem::Rejected::new(entries, error)),
            };
        }
        let change = match queues.write_budget.try_reserve(regular, critical) {
            Ok(change) => change,
            Err(error) => return Err(mem::Rejected::new(entries, error)),
        };
        let slots = match group::Batch::new(&mut queues.writes).and_then(|slot| {
            slot.bind(
                entries
                    .each_ref()
                    .map(|(target, entry)| (entry.class().lane(), target.stream_id().get())),
            )
        }) {
            Ok(slots) => slots,
            Err(error) => return Err(mem::Rejected::new(entries, conn::Error::Egress(error))),
        };
        Ok(Self {
            slots,
            change,
            entries,
        })
    }

    pub(in crate::conn) fn commit<M: release::Mode>(self) -> M::Projection {
        self.change.commit();
        let mut retained = hold::Charge::default();
        self.slots.insert_with(self.entries, |lane, write| {
            if M::ENABLED && lane == budget::WriteClass::Regular.lane() {
                let charge = write.retained();
                retained.logical_bytes += charge.logical_bytes;
                retained.resident_bytes += charge.resident_bytes;
                retained.owners += charge.owners;
            }
        });
        if M::ENABLED {
            retained.into()
        } else {
            M::Projection::default()
        }
    }
}
