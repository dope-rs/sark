use dope_quic::{stream::send, wire::stream::Id};
use o3::{
    buffer::hold,
    depot::queue::{group, ring},
};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::section::rules;

use crate::{
    conn,
    conn::{event, io::ingress::wait, output},
    qpack::decoder::state::State,
    stream,
};

pub(crate) mod budget;
mod credit;
mod entry;
pub(in crate::conn) mod feedback;
mod permit;
pub(in crate::conn) mod plan;
mod single;

pub(in crate::conn) use credit::Credit;
pub(in crate::conn) use entry::{Entry, Stage};
pub(in crate::conn) use permit::Permit;
pub(in crate::conn) use single::Single;

type Events<'d, S, B> = ring::Fifo<event::Event<'d, S, B, event::Token>>;

impl<'d> Stage<'d> for output::WritePrefix {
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

impl<'d> Stage<'d> for ring::Front<'_, ring::Fifo<(output::WritePrefix, u64)>> {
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

impl<'d, P: rules::Policy, A: rules::Push> conn::Connection<'d, P, A> {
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

pub(crate) struct Queues<'d, S, B> {
    pub(in crate::conn) waiters: wait::Table,
    pub(in crate::conn) receive_credits: ring::Fifo<(Credit, usize)>,
    pub(in crate::conn) events: Events<'d, S, B>,
    // Exact queued cancellation count; token-based discard preserves these events.
    pub(in crate::conn) cancellations: usize,
    pub(in crate::conn) writes: group::Ledger<output::Write<'d>, 2>,
    pub(in crate::conn) regular_write_limit: usize,
    pub(in crate::conn) write_budget: budget::WriteBudget,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Gate {
    Open,
    Held,
}

#[must_use = "the front retains its write until consumed"]
pub(crate) struct Front<'q, 'd> {
    source: Source<'q, 'd, false>,
    class: budget::WriteClass,
    budget: &'q mut budget::WriteBudget,
}

pub(crate) enum Source<'q, 'd, const OWNED: bool> {
    Queued(group::Front<'q, output::Write<'d>, 2, OWNED>),
    DecoderFeedback {
        bytes: o3::buffer::storage::inline::Bytes,
        target: stream::Target,
        wire: &'q mut State,
    },
}

impl<const OWNED: bool> Source<'_, '_, OWNED> {
    pub(crate) fn target(&self) -> stream::Target {
        match self {
            Self::Queued(front) => front.get().target(),
            Self::DecoderFeedback { target, .. } => *target,
        }
    }

    pub(crate) fn retained(&self) -> hold::Charge {
        match self {
            Self::Queued(front) => front.get().retained(),
            Self::DecoderFeedback { .. } => hold::Charge::default(),
        }
    }

    pub(crate) const fn completion(&self) -> Completion {
        match self {
            Self::Queued(_) => Completion::Queued,
            Self::DecoderFeedback { .. } => Completion::Feedback,
        }
    }
}

impl<'q, 'd> Front<'q, 'd> {
    pub(crate) fn target(&self) -> stream::Target {
        self.source.target()
    }

    pub(crate) fn retained(&self) -> hold::Charge {
        self.source.retained()
    }

    pub(crate) const fn completion(&self) -> Completion {
        self.source.completion()
    }

    fn into_owning(self) -> Source<'q, 'd, true> {
        match self.source {
            Source::Queued(front) => {
                let charge = front.get().charge();
                let source = Source::Queued(front.unlink());
                self.budget.release(self.class, charge);
                source
            }
            Source::DecoderFeedback {
                bytes,
                target,
                wire,
            } => {
                self.budget.release(
                    budget::WriteClass::Critical,
                    output::WriteCharge::new(bytes.len(), 0),
                );
                wire.clear();
                Source::DecoderFeedback {
                    bytes,
                    target,
                    wire,
                }
            }
        }
    }

    pub(crate) fn into_output(self) -> output::Write<'d> {
        match self.into_owning() {
            Source::Queued(front) => front.remove(),
            Source::DecoderFeedback { bytes, target, .. } => {
                output::Write::single(target, output::WritePrefix::Inline(bytes), Boundary::More)
            }
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Completion {
    Queued,
    Feedback,
}

impl Completion {
    pub(crate) const fn is_feedback(self) -> bool {
        matches!(self, Self::Feedback)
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

impl<'d, S, B> Queues<'d, S, B> {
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

    pub(in crate::conn) fn try_event(
        &mut self,
    ) -> Result<ring::Vacant<'_, Events<'d, S, B>>, conn::Error> {
        let len = self.events.len();
        let capacity = self.events.capacity();
        match self.events.vacant() {
            Some(vacancy) => Ok(vacancy),
            None => Err(conn::Error::EventCapacity { len, capacity }),
        }
    }

    pub(in crate::conn) fn try_credit(
        &mut self,
    ) -> Result<ring::Vacant<'_, ring::Fifo<(Credit, usize)>>, conn::Error> {
        let len = self.receive_credits.len();
        let capacity = self.receive_credits.capacity();
        match self.receive_credits.vacant() {
            Some(vacancy) => Ok(vacancy),
            None => Err(conn::Error::CreditCapacity { len, capacity }),
        }
    }

    pub(in crate::conn) fn enqueue(
        &mut self,
        target: stream::Target,
        entry: impl Stage<'d>,
    ) -> Result<(), conn::Error> {
        match Single::new(self, target, entry) {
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

    pub(crate) fn front<'q>(
        &'q mut self,
        wire: &'q mut State,
        target: Option<stream::Target>,
    ) -> Option<Front<'q, 'd>> {
        if let Some(target) = target
            && !wire.is_empty()
        {
            let bytes = wire.bytes();
            return Some(Front {
                source: Source::DecoderFeedback {
                    bytes,
                    target,
                    wire,
                },
                class: budget::WriteClass::Critical,
                budget: &mut self.write_budget,
            });
        }
        let order = [budget::WriteClass::Critical, budget::WriteClass::Regular]
            .map(|class| (class.lane(), class));
        let (class, front) = self.writes.select(order)?;
        Some(Front {
            source: Source::Queued(front),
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
                item.remove();
                self.write_budget.release(class, charge);
                retired = next;
            }
            Ok(())
        })();
        result.map(|()| retired).map_err(|error| (error, retired))
    }

    pub(crate) fn close(mut self, mut release: impl FnMut(Id, hold::Charge)) {
        let order = [budget::WriteClass::Critical, budget::WriteClass::Regular]
            .map(|class| (class.lane(), ()));
        while let Some((id, charge)) = self
            .writes
            .take_first(order)
            .map(|((), (write, _))| (write.stream_id(), write.retained()))
        {
            release(id, charge);
        }
    }
}

const _: () = assert!(core::mem::size_of::<Completion>() == 1);

mod raw {
    use super::*;
    use o3::{
        buffer::storage::inline,
        depot::{arena::linked::slots, capacity},
        mem::slot,
    };
    use std::{
        convert::Infallible,
        mem::{ManuallyDrop, MaybeUninit},
        ptr,
    };

    // SAFETY: the private Plan or inline owner proves these exact counts.
    // The original source remains unchanged through admission and publication.
    unsafe impl<'q, 'd> send::raw::Batch<'d> for Front<'q, 'd> {
        type Admitted = Source<'q, 'd, true>;
        type Error = Infallible;

        fn demand(&self) -> Result<(usize, usize, usize, capacity::Count), Infallible> {
            match &self.source {
                Source::Queued(front) => Ok(front.get().demand()),
                Source::DecoderFeedback { bytes, .. } => {
                    <inline::Bytes as send::raw::Batch<'d>>::demand(bytes)
                }
            }
        }

        fn admit(self) -> Self::Admitted {
            self.into_owning()
        }

        unsafe fn publish(
            owner: Self::Admitted,
            nodes: slots::Reserve<send::Buffer<'d>, slots::Bound<'_, send::Buffer<'d>>>,
        ) -> send::Boundary {
            match owner {
                Source::Queued(front) => {
                    let mut front = ManuallyDrop::new(front);
                    let boundary = {
                        // SAFETY: this owning front retains the initialized Write.
                        // The original value's fields are consumed exactly once below.
                        let value = unsafe {
                            slot::Vacant::new(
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
                Source::DecoderFeedback { bytes, .. } => unsafe {
                    <inline::Bytes as send::raw::Batch<'d>>::publish(bytes, nodes)
                },
            }
        }
    }
}
