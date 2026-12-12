use std::{
    convert::Infallible,
    mem::{ManuallyDrop, MaybeUninit},
    num::NonZero,
    ptr,
};

use dope_quic::{
    conn::{scope::Sender, stream::resident},
    stream::{Charge, Recv, send},
    wire::stream::{Id, Kind},
};
use o3::{
    buffer::{hold, storage::inline},
    depot::{self, arena::linked, capacity, queue::group},
    mem::slot,
};
use sark_core::{
    life::{self, owners::Sink},
    manifold::stream::Boundary,
};
use sark_http::owner::{Change, Effect, cause::Staging};
use send::admit;

use crate::{
    conn::{
        io::write::{Stage as _, budget},
        output::{self, Content},
    },
    frame::Prefix,
    qpack::decoder::state::State,
};

type Nodes<'a, 'd> =
    linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'a, send::Buffer<'d>>>;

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

// SAFETY: this exclusive source retains one unchanged nonempty inline buffer.
unsafe impl<'d> send::raw::Batch<'d> for Feedback<'_> {
    type Error = Infallible;
    type Plan = ();
    type Rejected = send::raw::Retained;

    fn demand<'out>(
        &self,
        out: slot::Vacant<'out, send::raw::Demand<()>>,
    ) -> Result<slot::Occupied<'out, send::raw::Demand<()>>, Infallible> {
        Ok(out.insert(send::raw::Demand::inline(self.len.get(), ())))
    }

    unsafe fn discard(self, _: Option<&send::raw::Demand<Self::Plan>>) {
        self.consume();
    }

    unsafe fn publish(
        self,
        _: &send::raw::Demand<Self::Plan>,
        nodes: Nodes<'_, 'd>,
    ) -> send::Boundary {
        let mut nodes = ManuallyDrop::new(nodes);
        // SAFETY: the nonempty feedback owns the reserved node until publication.
        let mut slot = linked::raw::Reserve::vacant(unsafe { depot::raw::Proof::new(&mut nodes) });
        send::Buffer::write_inline(slot.get_mut(), self.source.inline());
        // SAFETY: the unchanged feedback initialized this exact reserved node.
        unsafe { slot.assume_init() }.publish::<false>();
        self.consume();
        send::Boundary::More
    }
}

#[must_use = "the front retains its write until consumed"]
pub(crate) struct Front<'q, 'd, const N: usize = 0> {
    pub(in crate::conn::io) source: group::Front<'q, output::Write<'d>, 2>,
    pub(in crate::conn::io) class: budget::WriteClass,
    pub(in crate::conn::io) budget: &'q mut budget::WriteBudget,
    pub(in crate::conn::io) output: [slot::Vacant<'q, hold::Charge>; N],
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
        let mut charge = MaybeUninit::uninit();
        let front = Front {
            source: self.source,
            class: self.class,
            budget: self.budget,
            output: [slot::Vacant::new(&mut charge)],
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
        // SAFETY: this exact front initializes the lent slot in both consuming
        // paths. The other outcomes end its loan without touching the slot.
        let charge = unsafe { charge.assume_init() };
        Sink::new(life, handle).apply(Effect::new(id, charge, change));
        Ok(true)
    }
}

pub(crate) struct Plan {
    resident: usize,
    parts: [bool; 2],
}

// SAFETY: the admitted Write fixes its exact counts and remains in this slot.
unsafe impl<'d, const N: usize> send::raw::Batch<'d> for Front<'_, 'd, N> {
    type Error = Infallible;
    type Plan = Plan;
    type Rejected = send::raw::Retained;

    fn demand<'out>(
        &self,
        mut out: slot::Vacant<'out, send::raw::Demand<Plan>>,
    ) -> Result<slot::Occupied<'out, send::raw::Demand<Plan>>, Infallible> {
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
        let place = out.get_mut().as_mut_ptr();
        // SAFETY: the exclusive destination is initialized field by field.
        unsafe {
            ptr::addr_of_mut!((*place).charge).write(Charge {
                wire_bytes: wire,
                resident_bytes: resident,
                segments,
            });
            ptr::addr_of_mut!((*place).chunks)
                .write(capacity::Count::new(u32::from(head) + u32::from(tail)));
            ptr::addr_of_mut!((*place).plan).write(Plan {
                resident: held,
                parts: [head, tail],
            });
            Ok(slot::raw::Init::assume_init(out))
        }
    }

    unsafe fn discard(mut self, demand: Option<&send::raw::Demand<Self::Plan>>) {
        if let Some(out) = self.output.first_mut() {
            self.source.get().content.retained_in(out.get_mut());
        }
        let debit = demand.map_or_else(
            || self.source.get().content.charge(),
            |demand| output::WriteCharge::new(demand.charge.wire_bytes, demand.plan.resident),
        );
        drop(self.unlink(debit));
    }

    unsafe fn publish(
        mut self,
        demand: &send::raw::Demand<Self::Plan>,
        nodes: Nodes<'_, 'd>,
    ) -> send::Boundary {
        let [head, tail] = demand.plan.parts;
        let debit = output::WriteCharge::new(demand.charge.wire_bytes, demand.plan.resident);
        let mut front = ManuallyDrop::new(self.source.unlink());
        self.budget.release(self.class, debit);
        let output = self.output.first_mut().map(slot::Vacant::get_mut);
        let write = front.get_mut();
        let boundary = match write.boundary() {
            Boundary::More => send::Boundary::More,
            Boundary::End => send::Boundary::End,
        };
        let mut nodes = ManuallyDrop::new(nodes);
        // SAFETY: this same initialized owner consumes each field exactly once.
        // The original H3 slot and reserved QUIC slots are disjoint. Publication
        // transfers the exact admitted fields without fallible work.
        unsafe {
            match &mut write.content {
                output::Content::Wire { prefix, payload } => {
                    if let Some(out) = output {
                        out.write(output::wire_retained(prefix, payload.as_ref()));
                    }
                    match prefix {
                        Prefix::Inline(bytes) => {
                            if head {
                                let mut slot = linked::raw::Reserve::vacant(
                                    depot::raw::Proof::new(&mut nodes),
                                );
                                send::Buffer::write_inline(slot.get_mut(), bytes);
                                slot.assume_init().publish::<false>();
                            }
                        }
                        Prefix::Owned(bytes) => owned(bytes, head, &mut nodes),
                    }
                    if let Some(bytes) = payload {
                        owned(bytes, tail, &mut nodes);
                    }
                }
                output::Content::Data { length, payload } => {
                    if let Some(out) = output {
                        if demand.charge.segments == 2 {
                            out.write(hold::Charge::from_owner(
                                length.get() as usize,
                                demand.plan.resident,
                            ));
                        } else if let Some(payload) = payload {
                            payload.write_charge(out);
                        } else {
                            out.write(hold::Charge::default());
                        }
                    }
                    let mut slot = linked::raw::Reserve::vacant(depot::raw::Proof::new(&mut nodes));
                    let prefix = send::Buffer::init_inline(slot.get_mut());
                    let fill = inline::Fill::new(prefix);
                    let (fill, _) = fill.write::<1, 23>(b"\0".into());
                    length.write(fill);
                    slot.assume_init().publish::<false>();
                    if let Some(payload) = payload {
                        if !tail {
                            ptr::drop_in_place(payload);
                        } else {
                            let mut slot =
                                linked::raw::Reserve::vacant(depot::raw::Proof::new(&mut nodes));
                            ptr::copy_nonoverlapping(payload, slot.get_mut().as_mut_ptr(), 1);
                            slot.assume_init().publish::<false>();
                        }
                    }
                }
            }
        }
        ManuallyDrop::into_inner(front).forget();
        boundary
    }
}

unsafe fn owned<'d>(bytes: &mut Vec<u8>, emit: bool, nodes: &mut ManuallyDrop<Nodes<'_, 'd>>) {
    // SAFETY: the original admitted front consumes this field once.
    // The same exact reserve contains one slot for every nonempty field.
    unsafe {
        if !emit {
            ptr::drop_in_place(bytes);
        } else {
            linked::raw::Reserve::append(
                depot::raw::Proof::new(nodes),
                send::Buffer::Owned(ptr::read(bytes)),
            );
        }
    }
}
