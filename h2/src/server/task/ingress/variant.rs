use std::{mem, ptr};

use o3::{
    depot,
    depot::{index::Initialized, map::direct, queue::{indexed::keyed, links}},
};
use sark_core::decode::{request, state};
use crate::{
    server::{state::exchange, task::ingress::{Removed, entry::{self, Entry}}},
    stream,
};

#[repr(C)]
struct Fields<T, Q> {
    tag: u8,
    value: T,
    link: keyed::Link<stream::Key, Q>,
}

// The plane names this repr(u8) variant and these exact ordered fields.
pub(super) unsafe trait Variant<E>: Sized {
    type Value;

    fn link(
        live: depot::raw::Proof<
            (&direct::Table<stream::Key, E>, links::Index), Initialized<Self>
        >,
    ) -> &keyed::Link<stream::Key, Self> {
        let (value, _) = direct::Table::project(live);
        unsafe {
            &*ptr::addr_of!((*value.as_ptr().cast::<Fields<Self::Value, Self>>()).link)
        }
    }

    unsafe fn parts<Q>(
        occupied: &mut direct::Occupied<'_, stream::Key, E, Q>,
    ) -> (ptr::NonNull<Self::Value>, ptr::NonNull<keyed::Link<stream::Key, Self>>) {
        let fields = ptr::from_mut(occupied.get_mut()).cast::<Fields<Self::Value, Self>>();
        unsafe {
            (
                ptr::NonNull::new_unchecked(ptr::addr_of_mut!((*fields).value)),
                ptr::NonNull::new_unchecked(ptr::addr_of_mut!((*fields).link)),
            )
        }
    }

    fn take(
        occupied: direct::Occupied<'_, stream::Key, E, Self>,
    ) -> Removed<direct::Vacant<'_, stream::Key, E, Self>, Self::Value, Self> {
        let (vacant, value) = occupied.take();
        let value = mem::ManuallyDrop::new(value);
        let Fields { value, link, .. } = unsafe {
            ptr::from_ref(&*value).cast::<Fields<Self::Value, Self>>().read()
        };
        (vacant, value, link)
    }
}

unsafe impl<'d, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B>
    Variant<Entry<'d, P, F, B>> for entry::Admission
{
    type Value = request::Guarded<F>;
}

unsafe impl<'d, P: request::Prepared<'d>, F: state::body::Flow<exchange::Accepted<'d>>, B>
    Variant<Entry<'d, P, F, B>> for entry::Build
{
    type Value = B;
}
