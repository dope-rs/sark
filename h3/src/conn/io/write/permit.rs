use dope_quic::stream::release;
use o3::{
    buffer::hold,
    depot::queue::{group, group::vacant},
    mem,
};

use crate::{
    conn,
    conn::{
        io::write::{Entry, Queues, Stage, budget},
        output,
    },
    stream,
};

pub(in crate::conn) struct Permit<'a, 'd, const N: usize, T = Entry<'d>> {
    slots: vacant::Entry<'a, output::Write<'d>, 2, N>,
    change: budget::Change<'a>,
    entries: [(stream::Target, T); N],
}

impl<'a, 'd, const N: usize, T: Stage<'d>> Permit<'a, 'd, N, T> {
    pub(in crate::conn) fn new<S, B>(
        queues: &'a mut Queues<'d, S, B>,
        entries: [(stream::Target, T); N],
    ) -> Result<Self, mem::Rejected<[(stream::Target, T); N], conn::Error>> {
        let lane = budget::WriteClass::Regular.lane();
        let mut rest = entries.iter();
        let first = rest.next().map(|(_, entry)| (entry, entry.class()));
        let added = usize::from(
            first
                .as_ref()
                .is_some_and(|(_, class)| *class == budget::WriteClass::Regular),
        ) + rest
            .clone()
            .filter(|(_, entry)| entry.class() == budget::WriteClass::Regular)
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
        let batch = match group::Batch::new(&mut queues.writes) {
            Ok(batch) => batch,
            Err(error) => return Err(mem::Rejected::new(entries, conn::Error::Egress(error))),
        };
        let slots = match batch.bind(
            entries
                .each_ref()
                .map(|(target, entry)| (entry.class().lane(), target.stream_id().get())),
        ) {
            Ok(slots) => slots,
            Err(error) => return Err(mem::Rejected::new(entries, conn::Error::Egress(error))),
        };
        Ok(Self {
            slots,
            change,
            entries,
        })
    }
}

mod raw {
    use super::*;

    impl<'d, const N: usize, T: Stage<'d>> Permit<'_, 'd, N, T> {
        pub(in crate::conn) fn commit<M: release::Mode>(self) -> M::Projection {
            let Self {
                mut slots,
                change,
                entries,
            } = self;
            change.commit();
            let mut retained = hold::Charge::default();
            for (index, (target, entry)) in entries.into_iter().enumerate() {
                let class = entry.class();
                let write = entry.into_write(target);
                if M::ENABLED && class == budget::WriteClass::Regular {
                    let charge = write.retained();
                    retained.logical_bytes += charge.logical_bytes;
                    retained.resident_bytes += charge.resident_bytes;
                    retained.owners += charge.owners;
                }
                // This exact N-element array retains each admitted entry through conversion.
                unsafe { slots.value_ptr(index).as_ptr().write(write) };
            }
            // Every exact destination was written once; no fallible operation intervenes.
            unsafe { slots.assume_init() };
            if M::ENABLED {
                retained.into()
            } else {
                M::Projection::default()
            }
        }
    }
}
