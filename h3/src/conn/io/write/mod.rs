use dope_quic::{stream::release, wire::stream::Id};
use o3::{
    buffer::hold::{self, evidence},
    depot::queue::group,
    mem::Rejected,
};
use sark_core::route::fault::Overflow;

use crate::{
    conn::{
        self, Refusal,
        io::{Heads, sealed},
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

type Regular = Result<WriteCharge, output::Overflow>;

pub(super) struct Batch<T, const N: usize, const FIRST: bool> {
    heads: Heads<T, N>,
    regular: Regular,
    critical: WriteCharge,
}

impl<T, const N: usize> Batch<T, N, false> {
    pub(super) fn regular(heads: Heads<T, N>, regular: Regular) -> Self {
        const { assert!(N != 0) }
        Self {
            heads,
            regular,
            critical: WriteCharge::default(),
        }
    }
}

impl<T, const N: usize> Batch<T, N, true> {
    pub(super) fn critical<'d>(heads: Heads<T, N>, regular: Regular) -> Self
    where
        T: Stage<'d>,
    {
        const { assert!(N > 1) }
        Self {
            critical: heads[0].1.charge(),
            heads,
            regular,
        }
    }
}

impl<T> Batch<T, 1, true> {
    pub(super) fn control<'d>(target: stream::Target, entry: T) -> Self
    where
        T: Stage<'d>,
    {
        Self {
            critical: entry.charge(),
            heads: [(target, entry)],
            regular: Ok(WriteCharge::default()),
        }
    }

    pub(super) const fn debit(&self) -> WriteCharge {
        self.critical
    }
}

impl<T, const N: usize, const FIRST: bool> Batch<T, N, FIRST> {
    pub(super) const fn regular_len<const R: usize>() -> usize {
        if FIRST {
            assert!(R == 0);
            N - 1
        } else {
            N * (R + 1)
        }
    }

    pub(super) fn into_parts(self) -> (Heads<T, N>, Regular, WriteCharge) {
        (self.heads, self.regular, self.critical)
    }

    pub(super) fn publish<'d, M: release::Mode>(
        self,
        queues: &mut Queues<'d>,
    ) -> Result<M::Projection, Refusal>
    where
        T: Stage<'d>,
    {
        queues
            .try_write::<M, _, N, FIRST>(self)
            .map_err(Rejected::discard)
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
        let [] = if CRITICAL {
            Batch::control(target, entry).publish::<evidence::Off>(self)?
        } else {
            let charge = entry.charge();
            Batch::regular([(target, entry)], Ok(charge)).publish::<evidence::Off>(self)?
        };
        Ok(())
    }

    pub(super) fn try_write<M: release::Mode, T: Stage<'d>, const N: usize, const FIRST: bool>(
        &mut self,
        batch: Batch<T, N, FIRST>,
    ) -> Result<M::Projection, Rejected<Heads<T, N>, Refusal>> {
        sealed::append::<M, T, (), N, 0, FIRST>(self, batch, [const { [] }; N], ()).map_err(
            |rejected| {
                let ((entries, _), Ok(error)) = rejected.into_parts();
                Rejected::new(entries, error)
            },
        )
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
                let next = match Overflow::try_add(retired, write.content.retained()) {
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
