use std::{marker, mem};

use dope::{
    core::driver::{route, schedule::ready::task::owner},
    manifold::network::listener::conn,
};
use o3::base::num::bounded;

use crate::stream::{Key, Report};

#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(C, align(8))]
pub struct Target<'d, ID: route::Identity> {
    pub(super) report: Report,
    slot: bounded::raw::U32<0, { u32::MAX - 1 }>,
    brand: marker::PhantomData<(&'d mut &'d conn::Id<'d, ID>, *mut conn::Id<'d, ID>)>,
}

impl<'d, ID: route::Identity> owner::Source for Target<'d, ID> {
    type Identity = conn::Id<'d, ID>;
}

impl<'d, ID: route::Identity> Target<'d, ID> {
    pub(super) fn new(key: Key) -> Self {
        Self {
            report: Report::new(key.id),
            slot: key.slot,
            brand: marker::PhantomData,
        }
    }

    pub fn stream(self) -> Key {
        Key {
            id: self.report.stream(),
            slot: self.slot,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Target<'static, route::KeyTag<0>>>() == mem::size_of::<u64>());
    assert!(mem::align_of::<Target<'static, route::KeyTag<0>>>() == mem::align_of::<u64>());
    assert!(mem::size_of::<Option<Target<'static, route::KeyTag<0>>>>() == mem::size_of::<u64>());
};

