use std::{mem::MaybeUninit, slice};

use o3::buffer::{
    resident, storage,
    write::{Slice, consume},
};
use sark_http::payload::response::{Encode, encoded::Plan};

#[repr(C)]
pub(in crate::server::response) struct Inline {
    _align: [usize; 0],
    bytes: [MaybeUninit<u8>; Inline::CAPACITY],
    extent: u8,
    sent: u8,
}

impl Inline {
    pub(in crate::server::response) const CAPACITY: usize =
        size_of::<resident::Shared<'static>>() - size_of::<usize>() - 2 * size_of::<u8>();

    pub(in crate::server::response) fn try_encode<B: Encode, const EXACT: bool>(
        plan: Plan<B, EXACT>,
    ) -> Result<Self, storage::BuildError<consume::Error>> {
        let mut bytes = [MaybeUninit::uninit(); Self::CAPACITY];
        let mut out = Slice::uninit(&mut bytes);
        plan.write(&mut out)?;
        let extent = out.finish() as u8;
        Ok(Self {
            _align: [],
            bytes,
            extent,
            sent: 0,
        })
    }

    pub(in crate::server::response) fn as_slice(&self) -> &[u8] {
        // SAFETY: encoding initialized exactly the prefix through extent;
        // admitted transmission advances sent only within that owned prefix.
        unsafe {
            slice::from_raw_parts(
                self.bytes.as_ptr().add(usize::from(self.sent)).cast(),
                self.len(),
            )
        }
    }

    pub(in crate::server::response) fn len(&self) -> usize {
        usize::from(self.extent.wrapping_sub(self.sent))
    }

    pub(in crate::server::response) fn advance(&mut self, written: usize) {
        // The H2 outcome admits written within the exact offered suffix.
        self.sent = self.sent.wrapping_add(written as u8);
    }
}

const _: () = {
    assert!(Inline::CAPACITY > 0);
    assert!(Inline::CAPACITY <= u8::MAX as usize);
    assert!(size_of::<Inline>() + size_of::<usize>() == size_of::<resident::Shared<'static>>());
    assert!(align_of::<Inline>() == align_of::<usize>());
};

pub(in crate::server::response) fn head<'a, 'd>(
    mut target: o3::mem::slot::Vacant<'a, super::Head<'d>>,
    state: sark_core::manifold::task::response::State,
    count: super::Count,
) -> o3::mem::slot::Occupied<'a, super::Head<'d>> {
    let target_ptr = target.get_mut().as_mut_ptr();
    // SAFETY: the caller's vacancy retains this exact final head field exclusively.
    unsafe {
        std::ptr::addr_of_mut!((*target_ptr).pending).write(super::Pending::empty());
        std::ptr::addr_of_mut!((*target_ptr).state).write(state);
        std::ptr::addr_of_mut!((*target_ptr).linked).write(o3::buffer::hold::Charge::default());
        std::ptr::addr_of_mut!((*target_ptr).copied).write(false);
        std::ptr::addr_of_mut!((*target_ptr).count).write(count);
        target.assume_init()
    }
}

#[repr(C)]
struct HeadLayout<'d> {
    tag: u8,
    head: super::Head<'d>,
}

#[repr(C)]
struct BodyLayout<'d> {
    tag: u8,
    pending: super::Pending<'d>,
    state: sark_core::manifold::task::response::State,
}

const _: () = {
    assert!(std::mem::offset_of!(HeadLayout<'_>, head)
        + std::mem::offset_of!(super::Head<'_>, pending)
        == std::mem::offset_of!(BodyLayout<'_>, pending));
    assert!(std::mem::offset_of!(HeadLayout<'_>, head)
        + std::mem::offset_of!(super::Head<'_>, state)
        == std::mem::offset_of!(BodyLayout<'_>, state));
};

/// # Safety
/// T has a repr(u8) variant containing only Head at this exact value address.
pub(in crate::server) unsafe fn head_ptr<'d, T>(
    value: std::ptr::NonNull<T>,
) -> std::ptr::NonNull<super::Head<'d>> {
    unsafe { value.byte_add(std::mem::offset_of!(HeadLayout<'d>, head)).cast() }
}

/// # Safety
/// T has a repr(u8) variant containing only Head; its old payload is consumed.
pub(in crate::server) unsafe fn destination<'a, 'd, T>(
    vacant: &mut sark_core::manifold::schedule::Vacancy<'a, crate::stream::Key, T>,
) -> o3::mem::slot::Vacant<'a, super::Head<'d>> {
    let value = unsafe { head_ptr(vacant.as_mut_ptr()) };
    unsafe {
        o3::mem::slot::Vacant::new(
            &mut *value.as_ptr().cast::<MaybeUninit<super::Head<'d>>>(),
        )
    }
}

pub(in crate::server) fn into_pending<'d>(
    head: o3::mem::slot::Occupied<'_, super::Head<'d>>,
) -> super::Pending<'d> {
    let mut vacant = head.into_uninit();
    // Only Pending owns destruction; the remaining Head fields are plain facts.
    unsafe { std::ptr::addr_of!((*vacant.get_mut().as_mut_ptr()).pending).read() }
}
