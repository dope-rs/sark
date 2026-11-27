use core::mem::MaybeUninit;

use super::Active;

#[repr(C)]
struct Pending<I, P> {
    tag: u8,
    key: I,
    value: MaybeUninit<P>,
}

/// # Safety
/// Active must be Task or Pending. Restore its tag and field ownership before
/// accessing the whole Active again.
pub unsafe fn pending<I, P>(active: &mut Active<I, P>) -> (&mut u8, &mut MaybeUninit<P>) {
    // SAFETY: repr(u8) fixes the tag and C-layout fields of both occupied variants.
    let value = unsafe { &mut *core::ptr::from_mut(active).cast::<Pending<I, P>>() };
    (&mut value.tag, &mut value.value)
}

#[repr(C)]
pub struct Value<T, V> {
    pub tag: T,
    pub value: V,
}

#[repr(C)]
pub struct Receiving<T, H, P, E, I, A, B, F> {
    pub tag: T,
    pub fields: H,
    pub response: P,
    pub exchange: E,
    pub id: I,
    pub account: A,
    pub body: B,
    pub frame: F,
}

#[repr(C)]
pub struct Input<T, H, P, E, I, A, B, G, F> {
    pub tag: T,
    pub fields: H,
    pub response: P,
    pub exchange: E,
    pub id: I,
    pub account: A,
    pub body: B,
    pub ingress: G,
    pub frame: F,
}
