use std::{convert::Infallible, mem::ManuallyDrop, ptr};

use dope_quic::stream::send;
use o3::{
    buffer::{hold, storage::inline},
    depot::{self, arena::linked, capacity, queue::group},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    conn::{io::write::budget, output},
    frame::Prefix,
    stream,
};

#[must_use = "the front retains its write until consumed"]
pub(crate) struct Front<'q, 'd> {
    pub(in crate::conn::io) source: group::Front<'q, output::Write<'d>, 2>,
    pub(in crate::conn::io) class: budget::WriteClass,
    pub(in crate::conn::io) budget: &'q mut budget::WriteBudget,
}

impl<'d> Front<'_, 'd> {
    pub(crate) fn target(&self) -> stream::Target {
        self.source.get().target()
    }

    pub(crate) fn retained(&self) -> hold::Charge {
        self.source.get().retained()
    }

    pub(crate) fn into_output(self) -> output::Write<'d> {
        <Self as send::raw::Batch<'d>>::admit(self).remove()
    }
}

// SAFETY: the admitted Write fixes its exact counts and remains in this slot.
unsafe impl<'q, 'd> send::raw::Batch<'d> for Front<'q, 'd> {
    type Admitted = group::Detached<'q, output::Write<'d>, 2>;
    type Error = Infallible;

    fn demand(&self) -> Result<(usize, usize, usize, capacity::Count), Infallible> {
        Ok(self.source.get().demand())
    }

    fn admit(self) -> Self::Admitted {
        let charge = self.source.get().charge();
        let source = self.source.unlink();
        self.budget.release(self.class, charge);
        source
    }

    unsafe fn publish(
        owner: Self::Admitted,
        nodes: linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    ) -> send::Boundary {
        let mut front = ManuallyDrop::new(owner);
        let write = front.get_mut();
        let boundary = match write.boundary() {
            Boundary::More => send::Boundary::More,
            Boundary::End => send::Boundary::End,
        };
        let mut nodes = ManuallyDrop::new(nodes);
        // SAFETY: this same initialized owner consumes each field exactly once.
        // The admitted DATA length is unchanged; publication has no fallible step.
        unsafe {
            match &mut write.content {
                output::Content::Wire { prefix, payload } => {
                    match prefix {
                        Prefix::Inline(bytes) => {
                            if !bytes.is_empty() {
                                linked::raw::Reserve::append(
                                    depot::raw::Proof::new(&mut nodes),
                                    send::Buffer::Inline(ptr::read(bytes)),
                                );
                            }
                        }
                        Prefix::Owned(bytes) => owned(bytes, &mut nodes),
                    }
                    if let Some(bytes) = payload {
                        owned(bytes, &mut nodes);
                    }
                }
                output::Content::Data { length, payload } => {
                    let packed = length.pack();
                    let mut prefix = inline::Bytes::new();
                    let fill = inline::Fill::new(&mut prefix);
                    let (fill, _) = fill.write::<1, 23>(b"\0".into());
                    let (_, _) = fill.write::<8, 15>((&packed).into());
                    linked::raw::Reserve::append(
                        depot::raw::Proof::new(&mut nodes),
                        send::Buffer::Inline(prefix),
                    );
                    if let Some(payload) = payload {
                        if length.get() == 0 {
                            ptr::drop_in_place(payload);
                        } else {
                            linked::raw::Reserve::append(
                                depot::raw::Proof::new(&mut nodes),
                                ptr::read(payload),
                            );
                        }
                    }
                }
            }
        }
        ManuallyDrop::into_inner(front).forget();
        boundary
    }
}

unsafe fn owned<'d>(
    bytes: &mut Vec<u8>,
    nodes: &mut ManuallyDrop<
        linked::raw::Reserve<send::Buffer<'d>, linked::raw::Bound<'_, send::Buffer<'d>>>,
    >,
) {
    // SAFETY: the original admitted front consumes this field once.
    // The same exact reserve contains one slot for every nonempty field.
    unsafe {
        if bytes.is_empty() {
            ptr::drop_in_place(bytes);
        } else {
            linked::raw::Reserve::append(
                depot::raw::Proof::new(nodes),
                send::Buffer::Owned(ptr::read(bytes)),
            );
        }
    }
}
