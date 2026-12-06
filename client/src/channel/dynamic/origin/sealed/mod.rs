use std::{cell, marker, net, num::NonZero};

use dope::core::driver::route::Identity;
use o3::{
    alloc::{self, VecExt as _, array},
    depot::queue::links,
};
use sark_http::uri;

use crate::{
    Error, OriginError,
    channel::dynamic::origin::{
        BuildError, hash, port,
        sealed::entries::{Authority, Index, Key, Registered},
    },
    conn::connect,
    exchange::request::{Admitted, Encoded, Headers, Request},
};

pub(super) mod entries;

pub(crate) struct Registry<ID: Identity> {
    entries: cell::UnsafeCell<Vec<Registered<ID>>>,
    buckets: array::raw::Block<cell::Cell<Option<Index<ID>>>, NonZero<usize>>,
    base: cell::Cell<Option<Index<ID>>>,
}

impl<ID: Identity> Registry<ID> {
    pub(crate) fn try_new(capacity: NonZero<u32>) -> Result<Self, BuildError> {
        let len = NonZero::<usize>::MIN.saturating_add(capacity.get() as usize - 1);
        let entries = Vec::try_new(len.get()).map_err(BuildError::Allocation)?;
        let count = len
            .checked_next_power_of_two()
            .ok_or(BuildError::BucketCapacity { capacity })?;
        let buckets = array::raw::Block::try_new(count, ())
            .map_err(BuildError::Allocation)?
            .repeat_with(|| cell::Cell::new(None));
        Ok(Self {
            entries: cell::UnsafeCell::new(entries),
            buckets,
            base: cell::Cell::new(None),
        })
    }

    pub(crate) fn encode(
        &self,
        requests: &Request,
        request: &Admitted<'_>,
        headers: Headers<'_>,
    ) -> Result<(Key<'_, ID>, Encoded), Error> {
        let is_base = request.is_base();
        if is_base && let Some(index) = self.base.get() {
            let key = self.key(index);
            let encoded =
                requests.encode_for(key.entry.origin.authority(), request, headers, true)?;
            return Ok((key, encoded));
        }
        let uri = if is_base {
            requests.origin()
        } else {
            request.origin()
        };
        let port = port(uri).map_err(Error::Origin)?;
        let host = uri.host_raw();
        let hash = hash(host, port);
        let mask = self.buckets.extent().get() - 1;
        // SAFETY: hash & mask is in the nonempty, initialized bucket array.
        let bucket = unsafe { self.buckets.get_unchecked(hash as usize & mask) };
        let (key, encoded) = if let Some(key) = self.find(bucket.get(), hash, host, port) {
            let encoded =
                requests.encode_for(key.entry.origin.authority(), request, headers, is_base)?;
            (key, encoded)
        } else {
            // SAFETY: this thread-bound registry has one synchronous append path.
            // Existing keys borrow individual published elements. This loan of the
            // Vec header never borrows those elements, grows, or removes storage.
            let entries = unsafe { &mut *self.entries.get() };
            let len = entries.len();
            if len == entries.capacity() {
                return Err(Error::Origin(OriginError::Capacity));
            }
            let origin = Authority::try_copy(uri, port)
                .map_err(OriginError::Allocation)
                .map_err(Error::Origin)?;
            let encoded = requests.encode_for(origin.authority(), request, headers, is_base)?;
            let ip = uri::Authority::parse_ip(origin.host().as_bytes())
                .map_err(connect::Error::Resolve)
                .map_err(Error::Connect)?;
            let index = Index {
                value: NonZero::<u32>::MIN.saturating_add(len as u32),
                driver: marker::PhantomData,
            };
            // SAFETY: len < capacity under this uninterrupted loan. Vacant writes
            // only the spare end and publishes Vec::len for its normal Drop.
            unsafe { alloc::raw::Vacant::new(entries) }.insert(Registered {
                ready: links::raw::Chain::new(),
                hash,
                index,
                next: bucket.get(),
                origin,
                address: net::SocketAddr::new(ip, port),
            });
            bucket.set(Some(index));
            (self.key(index), encoded)
        };
        if is_base {
            self.base.set(Some(key.index()));
        }
        Ok((key, encoded))
    }

    fn key(&self, index: Index<ID>) -> Key<'_, ID> {
        // SAFETY: only published indices enter this Port's buckets, cache and
        // queues. Appends never move, borrow mutably, or drop a published entry.
        let entry = unsafe { &*(*self.entries.get()).as_ptr().add(index.get()) };
        Key { entry }
    }

    fn find(
        &self,
        mut next: Option<Index<ID>>,
        hash: u32,
        host: &str,
        port: u16,
    ) -> Option<Key<'_, ID>> {
        while let Some(index) = next {
            let key = self.key(index);
            if key.entry.hash == hash
                && key.entry.origin.host().eq_ignore_ascii_case(host)
                && key.entry.origin.port == port
            {
                return Some(key);
            }
            next = key.entry.next;
        }
        None
    }
}
