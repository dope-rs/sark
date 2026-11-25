use sark_h2::server::app::Capacity;

#[repr(u8)]
pub enum Lazy<T> {
    Cold(Capacity),
    Ready(T),
}

#[repr(C)]
struct Ready<T> {
    tag: u8,
    value: T,
}

impl<T> Lazy<T> {
    pub(super) fn insert(&mut self, value: T) -> &mut T {
        *self = Self::Ready(value);
        // repr(u8) gives this variant the repr(C) tag/value layout.
        unsafe { &mut (*std::ptr::from_mut(self).cast::<Ready<T>>()).value }
    }
}
