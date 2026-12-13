use std::{mem, net};

use dope::core::driver::{
    route::Identity,
    schedule::ready::wake::{self, queue},
};
use o3::{
    buffer::storage::text::Fold,
    depot::{
        self,
        queue::{links, resident::Fixed},
    },
};
use sark_core::http::uri::target;

use crate::{
    OriginError,
    channel::dynamic::origin::sealed::Registry,
    exchange::net::{PoolTag, waiters::Waiters},
};

pub(super) struct Registered<'d, P> {
    pub(super) hash: u32,
    pub(super) next: Option<Index<'d, P>>,
    pub(super) origin: Authority,
    pub(super) address: net::SocketAddr,
}

type Index<'d, P> = depot::raw::Published<'d, P>;

#[repr(transparent)]
#[doc(hidden)]
pub struct Key<'r, 'd, P> {
    pub(super) entry: &'r depot::raw::Row<'d, P, Registered<'d, P>>,
}

impl<'d, P> Key<'_, 'd, P> {
    pub(crate) fn index(&self) -> Index<'d, P> {
        self.entry.index
    }

    pub(crate) fn address(&self) -> net::SocketAddr {
        self.entry.value.address
    }
}

impl<'d, ID: Identity, P: 'd, N: 'd> PoolTag<'d, ID> for Index<'d, (P, N)> {
    type Origins = Registry<'d, (P, N)>;
    type Lanes = depot::raw::Domain<'d, (P, N)>;
    type Connections = [queue::Queue<'d, Fixed<1>>; 0];
    type Path = P;
    type Head = Self;

    fn head(self) -> links::raw::Head<Self> {
        links::raw::Head::from(self)
    }

    fn wake(self, waiters: &Waiters<'d, ID, Self>) {
        waiters.active.wake_one(self);
    }

    fn register<'target>(
        self,
        queue: &'target queue::Queue<'d, Self::Lanes>,
        entry: &mut queue::Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Address<'d>,
    ) -> Result<(), queue::Error> {
        entry.try_register(queue, self, wake).map_err(Into::into)
    }
}

const _: () = {
    assert!(mem::size_of::<Key<'static, 'static, ()>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Key<'static, 'static, ()>>>() == mem::size_of::<usize>());
};

const MAX_AUTHORITY: usize = 1024;

pub struct Lookup<'a> {
    text: Fold<&'a str>,
    port: u16,
}

impl<'a> Lookup<'a> {
    pub fn try_new(uri: &'a target::Target) -> Result<Self, OriginError> {
        let scheme = uri.scheme_str().ok_or(OriginError::MissingScheme)?;
        if !scheme.eq_ignore_ascii_case("http") {
            return Err(if scheme.eq_ignore_ascii_case("https") {
                OriginError::HttpsRequiresTls
            } else {
                OriginError::UnsupportedScheme
            });
        }
        let (point, parsed) = uri.host_parts();
        let text = Fold::try_bound::<MAX_AUTHORITY>(point).ok_or(OriginError::AuthorityTooLong)?;
        Ok(Self {
            text,
            port: parsed
                .try_port_u16()
                .map_err(OriginError::Port)?
                .unwrap_or(80),
        })
    }

    pub(super) fn hash(&self) -> u32 {
        let mut hash = 0x811c_9dc5_u32;
        let bytes = self
            .text
            .prefix()
            .as_bytes()
            .iter()
            .map(u8::to_ascii_lowercase)
            .chain([0])
            .chain(self.port.to_be_bytes());
        for byte in bytes {
            hash ^= u32::from(byte);
            hash = hash.wrapping_mul(0x0100_0193);
        }
        hash
    }

    pub(super) fn matches(&self, origin: &Authority) -> bool {
        self.port == origin.port() && self.text.prefix().eq_ignore_ascii_case(origin.host())
    }

    pub fn try_copy(self) -> Result<Authority, OriginError> {
        Ok(Authority(
            self.text
                .try_lower(self.port)
                .map_err(OriginError::Allocation)?,
        ))
    }
}

/// Owned authority retaining its admitted host boundary through ASCII normalization.
pub struct Authority(Fold<Box<str>, u16>);

impl Authority {
    pub fn authority(&self) -> &str {
        self.0.as_str()
    }

    pub fn host(&self) -> &str {
        self.0.prefix()
    }

    pub(super) fn port(&self) -> u16 {
        *self.0.data()
    }
}
