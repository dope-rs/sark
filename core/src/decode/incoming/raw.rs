use std::ptr::{self, NonNull};

use o3::mem::slot;

use crate::body::{self, credit};

#[repr(C)]
pub struct Buffered<Tag, H, B, Prefix = ()> {
    pub tag: Tag,
    pub prefix: Prefix,
    pub head: H,
    pub body: B,
}

impl<Tag: Copy, H, B> Buffered<Tag, H, B> {
    /// Moves the head while the body keeps its original slot and credit origin.
    pub fn take<'a, O: credit::Origin>(
        owner: credit::raw::Loan<slot::Occupied<'a, Self>, O>,
    ) -> (H, credit::raw::Loan<slot::Occupied<'a, B>, O>) {
        let mut owner = owner.into_uninit();
        let pointer = owner.as_mut_ptr().cast::<Self>();
        // SAFETY: the consumed product owns this initialized head exactly once.
        let head = unsafe { ptr::addr_of!((*pointer.as_ptr()).head).read() };
        // SAFETY: body is initialized in the same exclusive backing; tag is Copy.
        let body = unsafe {
            owner.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*pointer.as_ptr()).body
            )))
        };
        (head, body)
    }
}

impl<Tag: Copy, H, B: body::Release, Prefix> body::Release
    for Buffered<Tag, H, B, Prefix>
{
    fn release<O: credit::Origin>(
        mut loan: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
    ) -> credit::Release<O> {
        let selected = loan.as_mut_ptr();
        let loan = loan.into_uninit();
        // The parent destructor is inactive. Prefix and head are the original
        // remaining fields; only body receives the same credit Origin.
        unsafe {
            ptr::addr_of_mut!((*selected.as_ptr()).prefix).drop_in_place();
            ptr::addr_of_mut!((*selected.as_ptr()).head).drop_in_place();
            B::release(
                loan.project(ptr::NonNull::new_unchecked(ptr::addr_of_mut!(
                    (*selected.as_ptr()).body
                ))),
            )
        }
    }
}
