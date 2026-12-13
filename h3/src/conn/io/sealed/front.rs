use std::{convert::Infallible, mem::MaybeUninit, num::NonZero};

use dope_quic::{
    conn::{scope::Sender, stream::resident},
    stream::{Charge, Recv, send},
    wire::stream::{Id, Kind},
};
use o3::{
    buffer::{hold, storage::inline},
    depot::{capacity, queue::group},
    mem::slot,
};
use sark_core::http::owner::{Change, Effect, cause::Staging};
use sark_core::{
    life::{self, owners::Sink},
    manifold::stream::Boundary,
};
use send::admit;

use crate::{
    conn::{
        io::write::{Stage as _, budget},
        output::{self, Content},
    },
    frame::Prefix,
    qpack::decoder::state::State,
};

pub(crate) struct Feedback<'a> {
    source: &'a mut State,
    budget: &'a mut budget::WriteBudget,
    len: NonZero<usize>,
}

impl<'a> Feedback<'a> {
    pub(crate) fn new(source: &'a mut State, budget: &'a mut budget::WriteBudget) -> Option<Self> {
        let len = NonZero::new(source.len())?;
        Some(Self {
            source,
            budget,
            len,
        })
    }

    fn consume(self) {
        self.budget.release(
            budget::WriteClass::Critical,
            output::WriteCharge::new(self.len.get(), 0),
        );
        self.source.clear();
    }
}

impl<'d> send::Batch<'d> for Feedback<'_> {
    type Error = Infallible;
    type Plan = ();
    type Rejected = send::Retained;

    fn demand<'out>(
        &self,
        out: slot::Vacant<'out, send::Demand<()>>,
    ) -> Result<slot::Occupied<'out, send::Demand<()>>, Infallible> {
        Ok(out.insert(send::Demand::inline(self.len.get(), ())))
    }

    fn discard(discard: send::Discard<'_, 'd, Self>) {
        let (owner, _) = discard.into_parts();
        owner.consume();
    }

    fn publish(grant: send::Grant<'_, 'd, Self>) -> send::Boundary {
        let (owner, _, mut nodes) = grant.into_parts();
        nodes.append(send::Buffer::Inline(owner.source.bytes()));
        owner.consume();
        send::Boundary::More
    }
}

#[must_use = "the front retains its write until consumed"]
pub(crate) struct Front<'q, 'd, const N: usize = 0> {
    pub(in crate::conn::io) source: group::Front<'q, output::Write<'d>, 2>,
    pub(in crate::conn::io) class: budget::WriteClass,
    pub(in crate::conn::io) budget: &'q mut budget::WriteBudget,
    pub(in crate::conn::io) output: [&'q mut hold::Charge; N],
}

impl<'q, 'd, const N: usize> Front<'q, 'd, N> {
    pub(crate) fn into_output(self) -> output::Write<'d> {
        let debit = self.source.get().content.charge();
        self.unlink(debit).remove()
    }

    fn unlink(self, debit: output::WriteCharge) -> group::Detached<'q, output::Write<'d>, 2> {
        let source = self.source.unlink();
        self.budget.release(self.class, debit);
        source
    }
}

impl<'d> Front<'_, 'd> {
    pub(crate) fn submit<'conn, B: Recv, C: Copy, O: life::Mode<C, Id>, const TRACKED: usize>(
        self,
        sender: Sender<'_, 'conn, 'd, B, TRACKED>,
        owner: resident::Owner<'conn>,
        life: &mut O,
        handle: C,
    ) -> Result<bool, resident::Error> {
        let (id, key) = self.source.get().target();
        if !O::ENABLED || id.kind() != Kind::ClientBidi {
            return super::progressed(sender.try_write_at(owner, id, key, self));
        }
        let mut charge = hold::Charge::default();
        let front = Front {
            source: self.source,
            class: self.class,
            budget: self.budget,
            output: [&mut charge],
        };
        let change = match sender.try_write_at(owner, id, key, front) {
            admit::Outcome::Published => Change::Handoff,
            admit::Outcome::Discarded(cause) => Change::StagingReleased(match cause {
                admit::Cause::PeerRetired => Staging::PeerRetired,
                admit::Cause::Reset => Staging::Reset,
                admit::Cause::Finished | admit::Cause::Retired => Staging::Closed,
            }),
            admit::Outcome::Blocked { .. } => return Ok(false),
            admit::Outcome::Failed { error, .. } => return Err(error),
        };
        Sink::new(life, handle).apply(Effect::new(id, charge, change));
        Ok(true)
    }
}

pub(crate) struct Plan {
    resident: usize,
    parts: [bool; 2],
}

impl<'d, const N: usize> send::Batch<'d> for Front<'_, 'd, N> {
    type Error = Infallible;
    type Plan = Plan;
    type Rejected = send::Retained;

    fn demand<'out>(
        &self,
        out: slot::Vacant<'out, send::Demand<Plan>>,
    ) -> Result<slot::Occupied<'out, send::Demand<Plan>>, Infallible> {
        let (wire, held, resident, segments, [head, tail]) = match &self.source.get().content {
            Content::Wire { prefix, payload } => {
                let prefix = prefix.charge();
                let (wire, held) = payload.as_ref().map_or((0, 0), |v| (v.len(), v.capacity()));
                let first = prefix.wire_bytes != 0;
                let second = wire != 0;
                (
                    prefix.wire_bytes + wire,
                    prefix.resident_bytes + held,
                    if first { prefix.resident_bytes } else { 0 } + if second { held } else { 0 },
                    usize::from(first) + usize::from(second),
                    [first, second],
                )
            }
            Content::Data { length, payload } => {
                let body = length.get() as usize;
                let send = body != 0;
                let (held, segments) = match payload {
                    Some(send::Buffer::Retained(data)) if send => {
                        let (held, count, _) = data.measure::<true>();
                        (held, count.get() as usize)
                    }
                    Some(bytes) => (bytes.resident(), usize::from(send)),
                    None => (0, 0),
                };
                let data = segments != 0;
                (
                    output::data_head(*length) + body,
                    held,
                    if data { held } else { 0 },
                    1 + segments,
                    [true, data],
                )
            }
        };
        Ok(out.insert(send::Demand {
            charge: Charge {
                wire_bytes: wire,
                resident_bytes: resident,
                segments,
            },
            chunks: capacity::Count::new(u32::from(head) + u32::from(tail)),
            plan: Plan {
                resident: held,
                parts: [head, tail],
            },
        }))
    }

    fn discard(discard: send::Discard<'_, 'd, Self>) {
        let (mut owner, demand) = discard.into_parts();
        let content = &owner.source.get().content;
        if let Some(out) = owner.output.first_mut() {
            **out = content.retained();
        }
        let debit = match demand {
            Some(demand) => {
                output::WriteCharge::new(demand.charge.wire_bytes, demand.plan.resident)
            }
            None => content.charge(),
        };
        drop(owner.unlink(debit));
    }

    fn publish(grant: send::Grant<'_, 'd, Self>) -> send::Boundary {
        let (owner, demand, mut nodes) = grant.into_parts();
        let [head, tail] = demand.plan.parts;
        let debit = output::WriteCharge::new(demand.charge.wire_bytes, demand.plan.resident);
        let front = owner.source.unlink();
        owner.budget.release(owner.class, debit);
        let output = owner.output.into_iter().next();
        let write = front.remove();
        let boundary = match write.boundary() {
            Boundary::More => send::Boundary::More,
            Boundary::End => send::Boundary::End,
        };
        match write.content {
            Content::Wire { prefix, payload } => {
                if let Some(out) = output {
                    *out = output::wire_retained(&prefix, payload.as_ref());
                }
                if head {
                    nodes.append(match prefix {
                        Prefix::Inline(bytes) => send::Buffer::Inline(bytes),
                        Prefix::Owned(bytes) => send::Buffer::Owned(bytes),
                    });
                }
                if tail && let Some(bytes) = payload {
                    nodes.append(send::Buffer::Owned(bytes));
                }
            }
            Content::Data { length, payload } => {
                if let Some(out) = output {
                    *out = if demand.charge.segments == 2 {
                        hold::Charge::from_owner(length.get() as usize, demand.plan.resident)
                    } else if let Some(body) = &payload {
                        *body.write_charge(&mut MaybeUninit::uninit())
                    } else {
                        hold::Charge::default()
                    };
                }
                let mut prefix = inline::Bytes::new();
                let fill = inline::Fill::new(&mut prefix);
                let (fill, _) = fill.write::<1, 23>(b"\0".into());
                length.write(fill);
                nodes.append(send::Buffer::Inline(prefix));
                if tail && let Some(body) = payload {
                    nodes.append(body);
                }
            }
        }
        boundary
    }
}
