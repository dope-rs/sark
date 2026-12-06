use std::{marker, mem, net, num::NonZero};

use dope::core::driver::{
    route::{Identity, KeyTag},
    schedule::ready::wake::{self, queue},
};
use o3::{
    alloc::{self, StrExt as _},
    depot::{
        self, capacity,
        queue::{links, resident::Fixed},
    },
};
use sark_http::uri::target;

use crate::{
    OriginError,
    channel::dynamic::origin::{port, sealed::Registry},
    exchange::net::PoolTag,
};

pub(super) struct Registered<ID: Identity> {
    pub(super) ready: links::raw::Chain,
    pub(super) hash: u32,
    pub(super) index: Index<ID>,
    pub(super) next: Option<Index<ID>>,
    pub(super) origin: Authority,
    pub(super) address: net::SocketAddr,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
#[doc(hidden)]
pub struct Index<ID: Identity> {
    pub(super) value: NonZero<u32>,
    pub(super) driver: marker::PhantomData<fn(ID) -> ID>,
}

impl<ID: Identity> Index<ID> {
    pub(super) fn get(self) -> usize {
        self.value.get() as usize - 1
    }

    fn lane<'a, 'd>(
        self,
        queue: &'a queue::Queue<'d, NonZero<usize>>,
    ) -> depot::raw::Proof<(&'a queue::Queue<'d, NonZero<usize>>, usize), capacity::Physical> {
        // SAFETY: only this Port's published indices reach its waiter queue.
        // The registry and that queue were installed with the same lane count.
        unsafe { depot::raw::Proof::new((queue, self.get())) }
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
#[doc(hidden)]
pub struct Key<'r, ID: Identity> {
    pub(super) entry: &'r Registered<ID>,
}

impl<ID: Identity> Key<'_, ID> {
    pub(crate) fn index(self) -> Index<ID> {
        self.entry.index
    }
    pub(crate) fn address(self) -> net::SocketAddr {
        self.entry.address
    }
}

impl<'d, ID: Identity> PoolTag<'d, ID> for Index<ID> {
    type Origins = Registry<ID>;
    type Lanes = NonZero<usize>;
    type Connections = [queue::Queue<'d, Fixed<1>>; 0];

    fn head(self, origins: &Self::Origins) -> &links::raw::Chain {
        &origins.key(self).entry.ready
    }

    fn wake(self, queue: &queue::Queue<'d, Self::Lanes>) {
        queue::Queue::<NonZero<usize>>::wake_one(self.lane(queue));
    }

    fn register<'target>(
        self,
        queue: &'target queue::Queue<'d, Self::Lanes>,
        entry: &mut queue::Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Waker<'d>,
    ) -> Result<(), queue::Error> {
        entry.try_keep(self.lane(queue), wake).map_err(Into::into)
    }
}

const _: () = {
    assert!(usize::BITS >= u32::BITS);
    assert!(mem::size_of::<Key<'static, KeyTag<0>>>() == mem::size_of::<&Registered<KeyTag<0>>>());
    assert!(
        mem::size_of::<Option<Key<'static, KeyTag<0>>>>()
            == mem::size_of::<Key<'static, KeyTag<0>>>()
    );
};

/// Owned authority retaining its admitted host boundary through ASCII normalization.
pub struct Authority {
    authority: Box<str>,
    host_len: u16,
    pub(super) port: u16,
}

impl Authority {
    pub fn from_uri(uri: &target::Target) -> Result<Self, OriginError> {
        Self::try_copy(uri, port(uri)?).map_err(OriginError::Allocation)
    }

    pub(super) fn try_copy(uri: &target::Target, port: u16) -> Result<Self, alloc::Exhausted> {
        let mut text = uri.authority().try_to_owned()?;
        text.make_ascii_lowercase();
        Ok(Self {
            authority: text.into_boxed_str(),
            host_len: uri.host_raw().len() as u16,
            port,
        })
    }

    pub fn authority(&self) -> &str {
        &self.authority
    }

    pub fn host(&self) -> &str {
        // SAFETY: port admission bounded the entire authority. Target::host_raw
        // is its UTF-8 prefix, and the owned ASCII fold preserves every boundary.
        unsafe { self.authority.get_unchecked(..usize::from(self.host_len)) }
    }
}
