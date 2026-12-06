use core::{
    mem::{MaybeUninit, size_of},
    num::NonZero,
    ptr,
};
use o3::{buffer::hold, depot::queue::group, mem::slot::Occupied};

use crate::{
    conn::{
        event,
        machine::ops::state,
        outputs::{
            Payload,
            payloads::{Data, DataSlot, Inline, Mark, Shared, WireSlot},
        },
    },
    flow, frame, stream,
};

/// One admitted destination and the byte account of that exact ledger.
pub(in crate::conn) struct Entry<'a, 'd> {
    pub(super) slot: group::raw::Entry<'a, Shared<'d>, 1>,
    pub(super) bytes: &'a mut usize,
    pub(super) resident: &'a mut usize,
}

impl<'d> Entry<'_, 'd> {
    pub(in crate::conn) fn body(&mut self) -> &mut MaybeUninit<Payload<'d>> {
        // SAFETY: the bound group entry owns slot 0, with room and alignment for a DATA variant.
        let value = unsafe { self.slot.value_ptr(0) }.cast::<DataSlot<'d>>();
        unsafe { &mut *ptr::addr_of_mut!((*value.as_ptr()).body).cast() }
    }

    pub(super) fn wire_body(&mut self) -> &mut MaybeUninit<Payload<'d>> {
        // SAFETY: the bound group entry owns slot 0, with room and alignment for a wire variant.
        let value = unsafe { self.slot.value_ptr(0) }.cast::<WireSlot<'d>>();
        unsafe { &mut *ptr::addr_of_mut!((*value.as_ptr()).body).cast() }
    }

    /// # Safety
    /// The frame's inline bytes and zero or one initialized body have been
    /// admitted. Each supplied charge must belong to that body in this slot.
    pub(in crate::conn) unsafe fn publish_data<const N: usize>(
        mut self,
        mark: Mark,
        header: [u8; frame::HEADER_LEN],
        inline: Inline,
        credit: flow::Reserved,
        body: [(NonZero<usize>, usize); N],
    ) {
        const { assert!(N <= 1) };
        let mut len = inline.wire_len().into_raw();
        for (body_len, resident) in body {
            len += body_len.get();
            *self.resident += resident;
        }
        *self.bytes += len;
        let value = unsafe { self.slot.value_ptr(0) }.cast::<DataSlot<'d>>();
        unsafe {
            ptr::addr_of_mut!((*value.as_ptr()).data).write(Data {
                credit,
                mark,
                header,
                inline,
            });
            ptr::addr_of_mut!((*value.as_ptr()).tag).write(N as u8);
            self.slot.assume_init();
        }
    }

    /// # Safety
    /// The positive wire field and its exact extent are admitted.
    pub(super) unsafe fn publish_wire(
        mut self,
        stream: stream::Key,
        mark: Mark,
        body_len: NonZero<usize>,
    ) {
        *self.bytes += body_len.get();
        let value = unsafe { self.slot.value_ptr(0) }.cast::<WireSlot<'d>>();
        unsafe {
            ptr::addr_of_mut!((*value.as_ptr()).stream).write(stream);
            ptr::addr_of_mut!((*value.as_ptr()).mark).write(mark);
            ptr::addr_of_mut!((*value.as_ptr()).tag).write(2);
            self.slot.assume_init();
        }
    }
}

pub(super) fn release<const RESET: bool, R: crate::block::Initial>(
    payload: Occupied<'_, Shared<'_>>,
    state: &mut state::State<R>,
    observed: Option<&mut Option<event::Retirement>>,
) {
    let mut slot = payload.into_uninit();
    // SAFETY: removal transfers the live record to this sole destructor. Only
    // its active body and affine credit need to be consumed.
    let (data, body) = match unsafe { slot.get_mut().assume_init_mut() } {
        Shared::Wire { body, .. } => {
            unsafe { ptr::drop_in_place(body) };
            return;
        }
        Shared::Prefix(data) => (data, None),
        Shared::Data { data, body } => (data, Some(body)),
    };
    let credit = unsafe { ptr::addr_of!(data.credit).read() };
    if let Some(retired) = observed {
        let charge = match body.as_deref() {
            Some(body) => body.charge(),
            None => hold::Charge::default(),
        };
        match retired {
            Some(previous) => {
                previous.stream_id = credit.stream();
                let total = &mut previous.charge;
                total.logical_bytes = total.logical_bytes.wrapping_add(charge.logical_bytes);
                total.resident_bytes = total.resident_bytes.wrapping_add(charge.resident_bytes);
                total.owners = total.owners.wrapping_add(charge.owners);
            }
            None => {
                *retired = Some(event::Retirement {
                    stream_id: credit.stream(),
                    charge,
                })
            }
        }
    }
    if RESET {
        state.cancel_flow(credit);
        if let Some(body) = body {
            unsafe { ptr::drop_in_place(body) };
        }
    } else {
        if let Some(body) = body {
            unsafe { ptr::drop_in_place(body) };
        }
        state.cancel_flow(credit);
    }
}

const _: () = {
    assert!(
        size_of::<Entry<'_, '_>>()
            == size_of::<(group::raw::Entry<'_, Shared<'_>, 1>, &mut usize, &mut usize)>()
    );
};
