use std::{marker, mem};

use dope::{
    core::driver::{route, schedule::ready::task::owner},
    manifold::network::listener::conn,
};
use crate::stream::{self, raw::Marked};

#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Target<'d, ID: route::Identity> {
    key: Marked,
    brand: marker::PhantomData<(&'d mut &'d conn::Id<'d, ID>, *mut conn::Id<'d, ID>)>,
}

impl<'d, ID: route::Identity> owner::Source for Target<'d, ID> {
    type Identity = conn::Id<'d, ID>;
}

impl<'d, ID: route::Identity> Target<'d, ID> {
    pub(in crate::server) fn new(key: stream::Key) -> Self {
        Self {
            key: Marked::new(key, true),
            brand: marker::PhantomData,
        }
    }

    pub fn stream(self) -> stream::Key { self.key.key() }

    pub fn unreported(self) -> bool { self.key.marked() }

    pub(in crate::server) fn reported(&mut self) { self.key.clear(); }
}

const _: () = {
    assert!(mem::size_of::<Target<'static, route::KeyTag<0>>>() == mem::size_of::<u64>());
    assert!(mem::align_of::<Target<'static, route::KeyTag<0>>>() == mem::align_of::<u64>());
};

