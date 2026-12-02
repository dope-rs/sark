use std::{convert::Infallible, ptr};

use o3::mem::slot;
use sark_core::body::{self, Release as _, credit};

/// # Safety
/// The pointers select the initialized fields and Body payload of this exact input.
pub unsafe fn release_incoming<'d, I, V, C, P, O>(
    input: credit::raw::Loan<slot::Occupied<'_, I>, O>,
    value: *mut V,
    body: ptr::NonNull<body::Body<'d, C, (), Infallible, P>>,
) -> Option<credit::Release<O>>
where
    C: body::Codec<'d>,
    P: body::admit::Phase,
    O: credit::Origin,
{
    unsafe { ptr::drop_in_place(value) };
    Some(body::Body::release(unsafe { input.project(body) }))
}
