use std::{cell, marker, mem, net, num::NonZero};

use crate::{Error, OriginError, connect};
use dope::core::driver::{
    route::{Identity, KeyTag},
    schedule::ready::wake::{self, queue},
};
use o3::{
    alloc::{self, StrExt as _, array},
    depot::{
        self, capacity,
        queue::{links, resident::Fixed},
    },
};
use sark_http::uri::{self, target};

use crate::{
    dynamic,
    exchange::{
        net::PoolTag,
        request::{Admitted, Encoded, Headers, Request},
    },
};

const MAX_AUTHORITY_LEN: usize = 1024;

pub(super) struct Registered<ID: Identity> {
    ready: links::raw::Chain,
    hash: u32,
    index: Index<ID>,
    next: Option<Index<ID>>,
    origin: Origin,
    address: net::SocketAddr,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
#[doc(hidden)]
pub struct Index<ID: Identity> {
    value: NonZero<u32>,
    driver: marker::PhantomData<fn(ID) -> ID>,
}

impl<ID: Identity> Index<ID> {
    pub(crate) fn get(self) -> usize {
        self.value.get() as usize - 1
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
#[doc(hidden)]
pub struct Key<'r, ID: Identity> {
    entry: &'r Registered<ID>,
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
        // SAFETY: only this Port's registered indices enter its private queues.
        queue::Queue::<NonZero<usize>>::wake_one(unsafe {
            depot::raw::Proof::<_, capacity::Physical>::new((queue, self.get()))
        });
    }

    fn register<'target>(
        self,
        queue: &'target queue::Queue<'d, Self::Lanes>,
        entry: &mut queue::Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Waker<'d>,
    ) -> Result<(), queue::Error> {
        // SAFETY: registration admitted this index against this exact queue.
        entry
            .try_keep(
                unsafe { depot::raw::Proof::<_, capacity::Physical>::new((queue, self.get())) },
                wake,
            )
            .map_err(Into::into)
    }
}

const _: () = {
    assert!(usize::BITS >= u32::BITS);
    assert!(MAX_AUTHORITY_LEN <= u16::MAX as usize);
    assert!(mem::size_of::<Key<'static, KeyTag<0>>>() == mem::size_of::<&Registered<KeyTag<0>>>());
    assert!(
        mem::size_of::<Option<Key<'static, KeyTag<0>>>>()
            == mem::size_of::<Key<'static, KeyTag<0>>>()
    );
};

/// Owned authority retaining its admitted host boundary through ASCII normalization.
pub struct Origin {
    authority: Box<str>,
    host_len: u16,
    port: u16,
}

struct Parsed<'a> {
    authority: &'a str,
    host: &'a str,
    host_len: u16,
    port: u16,
}

impl Parsed<'_> {
    fn try_own(self) -> Result<Origin, alloc::Exhausted> {
        let mut value = self.authority.try_to_owned()?;
        value.make_ascii_lowercase();
        Ok(Origin {
            authority: value.into_boxed_str(),
            host_len: self.host_len,
            port: self.port,
        })
    }
}

impl PartialEq for Origin {
    fn eq(&self, other: &Self) -> bool {
        self.host() == other.host() && self.port == other.port
    }
}

impl Eq for Origin {}

impl Origin {
    pub fn from_uri(uri: &target::Target) -> Result<Self, OriginError> {
        Self::parse(uri)?.try_own().map_err(OriginError::Allocation)
    }

    fn parse(uri: &target::Target) -> Result<Parsed<'_>, OriginError> {
        match uri.scheme_str() {
            Some(scheme) if scheme.eq_ignore_ascii_case("http") => {}
            Some(scheme) if scheme.eq_ignore_ascii_case("https") => {
                return Err(OriginError::HttpsRequiresTls);
            }
            Some(_) => {
                return Err(OriginError::UnsupportedScheme);
            }
            None => {
                return Err(OriginError::MissingScheme);
            }
        }
        let auth = uri.authority();
        if auth.len() > MAX_AUTHORITY_LEN {
            return Err(OriginError::AuthorityTooLong);
        }
        let host = uri.host_raw();
        let host_len = host.len() as u16;
        let port = uri
            .parts()
            .try_port_u16()
            .map_err(OriginError::Port)?
            .unwrap_or(80);
        Ok(Parsed {
            authority: auth,
            host,
            host_len,
            port,
        })
    }

    pub fn authority(&self) -> &str {
        &self.authority
    }

    pub fn host(&self) -> &str {
        // SAFETY: parse retains Target::host_raw's prefix boundary in this exact
        // authority. Ownership copies and ASCII normalization preserve its UTF-8
        // boundaries and length; neither field is subsequently mutable.
        unsafe { dynamic::raw::prefix(&self.authority, usize::from(self.host_len)) }
    }

    fn address(&self) -> Result<net::SocketAddr, uri::Host> {
        let ip = uri::Authority::parse_ip(self.host().as_bytes())?;
        Ok(net::SocketAddr::new(ip, self.port))
    }

    pub const fn port(&self) -> u16 {
        self.port
    }
}

enum Probe<'a, ID: Identity> {
    Found(Key<'a, ID>),
    Missing(&'a cell::Cell<Option<Index<ID>>>),
}

pub(crate) struct Registry<ID: Identity> {
    entries: array::raw::Block<cell::UnsafeCell<mem::MaybeUninit<Registered<ID>>>, NonZero<usize>>,
    buckets: array::raw::Block<cell::Cell<Option<Index<ID>>>, NonZero<usize>>,
    base: cell::Cell<Option<Index<ID>>>,
    initialized: cell::Cell<usize>,
}

#[derive(Clone, Copy, Debug)]
pub enum BuildError {
    BucketCapacity { capacity: NonZero<u32> },
    Allocation(alloc::Error),
}

impl<ID: Identity> Registry<ID> {
    pub(super) fn try_new(capacity: NonZero<u32>) -> Result<Self, BuildError> {
        let len = NonZero::<usize>::MIN.saturating_add(capacity.get() as usize - 1);
        let entries = array::raw::Block::try_new(len, ())
            .map_err(BuildError::Allocation)?
            .repeat_with(|| cell::UnsafeCell::new(mem::MaybeUninit::uninit()));
        let count = len
            .checked_next_power_of_two()
            .ok_or(BuildError::BucketCapacity { capacity })?;
        let buckets = array::raw::Block::try_new(count, ())
            .map_err(BuildError::Allocation)?
            .repeat_with(|| cell::Cell::new(None));
        Ok(Self {
            entries,
            buckets,
            base: cell::Cell::new(None),
            initialized: cell::Cell::new(0),
        })
    }

    pub(crate) fn encode<'s, E, M>(
        &'s self,
        requests: &Request,
        request: &Admitted<'_>,
        headers: Headers<'_>,
    ) -> Result<(Key<'s, ID>, Encoded), Error<E, M>> {
        let is_base = request.is_base();
        if is_base && let Some(index) = self.base.get() {
            let key = self.key(index);
            let encoded = requests
                .encode_for(key.entry.origin.authority(), request, headers, true)
                .map_err(|error| error.generalize().widen())?;
            return Ok((key, encoded));
        }
        let uri = if is_base {
            requests.origin()
        } else {
            request.origin()
        };
        let parsed = Origin::parse(uri).map_err(Error::Origin)?;
        let hash = hash(&parsed);
        let (key, encoded) = match self.probe(hash, &parsed) {
            Probe::Found(key) => {
                let encoded = requests
                    .encode_for(key.entry.origin.authority(), request, headers, is_base)
                    .map_err(|error| error.generalize().widen())?;
                (key, encoded)
            }
            Probe::Missing(bucket) => {
                let index = self.initialized.get();
                let Some(entry) = self.entries.get(index) else {
                    return Err(Error::Origin(OriginError::Capacity));
                };
                let origin = parsed
                    .try_own()
                    .map_err(OriginError::Allocation)
                    .map_err(Error::Origin)?;
                let encoded = requests
                    .encode_for(origin.authority(), request, headers, is_base)
                    .map_err(|error| error.generalize().widen())?;
                let address = origin
                    .address()
                    .map_err(connect::Error::Resolve)
                    .map_err(Error::Connect)?;
                let index = Index {
                    value: NonZero::<u32>::MIN.saturating_add(index as u32),
                    driver: marker::PhantomData,
                };
                // SAFETY: this is the uninitialized end of the same bounded prefix.
                let entry = unsafe {
                    dynamic::raw::initialize(
                        entry,
                        Registered {
                            ready: links::raw::Chain::new(),
                            hash,
                            index,
                            next: bucket.get(),
                            origin,
                            address,
                        },
                    )
                };
                bucket.set(Some(index));
                self.initialized.set(index.get() + 1);
                (Key { entry }, encoded)
            }
        };
        if is_base {
            self.base.set(Some(key.entry.index));
        }
        Ok((key, encoded))
    }

    fn key(&self, index: Index<ID>) -> Key<'_, ID> {
        // SAFETY: only indices published after initialization enter these private chains.
        let entry = unsafe { dynamic::raw::registered(&self.entries, index.get()) };
        Key { entry }
    }

    fn probe(&self, hash: u32, parsed: &Parsed<'_>) -> Probe<'_, ID> {
        let bucket = dynamic::raw::bucket(&self.buckets, hash);
        let mut current = bucket.get();
        while let Some(index) = current {
            let key = self.key(index);
            if key.entry.hash == hash
                && key.entry.origin.host().eq_ignore_ascii_case(parsed.host)
                && key.entry.origin.port == parsed.port
            {
                return Probe::Found(key);
            }
            current = key.entry.next;
        }
        Probe::Missing(bucket)
    }
}

impl<ID: Identity> Drop for Registry<ID> {
    fn drop(&mut self) {
        // SAFETY: exactly this prefix was initialized once; keys borrow the Port.
        unsafe { dynamic::raw::drop_registered(&mut self.entries, self.initialized.get()) };
    }
}

fn hash(parsed: &Parsed<'_>) -> u32 {
    let mut hash = 0x811c_9dc5_u32;
    let bytes = parsed
        .host
        .bytes()
        .map(|byte| byte.to_ascii_lowercase())
        .chain([0])
        .chain(parsed.port.to_be_bytes());
    for byte in bytes {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}
