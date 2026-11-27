use std::ptr;
use sark_core::duplex;
use super::Response;

pub const HEAD: u8 = 5;
pub(super) const BODY: u8 = 6;

/// The matched Head is resident and every field borrow has ended.
pub(in crate::server::task) unsafe fn body<'d, D, X>(value: ptr::NonNull<Response<'d, D, X>>)
where
    D: duplex::Session<'d>,
{
    unsafe { value.as_ptr().cast::<u8>().write(BODY) };
}

/// # Safety
/// The slot contains DuplexHead and no loan of its sole input field remains.
pub(super) unsafe fn duplex<'a, 'd, D, X>(
    slot: super::Entry<'a, 'd, D, X>,
) -> super::Entry<'a, 'd, D, X>
where
    D: duplex::Session<'d>,
{
    let mut vacant = slot.into_uninit();
    let input = unsafe {
        vacant.as_mut_ptr().as_ptr().cast::<u8>()
            .add(align_of::<super::input::Input<'d, D>>())
            .cast::<super::input::Input<'d, D>>()
            .read()
    };
    vacant.insert(Response::Duplex { input })
}
