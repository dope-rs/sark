use std::{cell::Cell, net};

use o3::{base::cell::region, depot};
use sark_core::http::uri;

use crate::{
    Error, OriginError,
    channel::dynamic::origin::sealed::entries::{Key, Lookup, Registered},
    conn::connect,
    exchange::request::{Admitted, Encoded, Headers, Request},
};

pub(super) mod entries;

pub(crate) struct Registry<'d, P> {
    entries: depot::raw::Table<'d, P, Registered<'d, P>>,
    base: Cell<Option<depot::raw::Published<'d, P>>>,
}

impl<'d, P> Registry<'d, P> {
    pub(crate) fn try_new(plan: depot::raw::Plan<'d, P>) -> Result<Self, depot::raw::BuildError> {
        Ok(Self {
            entries: depot::raw::Table::try_new(plan)?,
            base: Cell::new(None),
        })
    }

    pub(crate) fn encode(
        &self,
        requests: &Request,
        request: &Admitted<'_>,
        headers: Headers<'_>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(Key<'_, 'd, P>, Encoded), Error> {
        let is_base = request.is_base();
        if is_base && let Some(index) = self.base.get() {
            let entry = self.entries.get(index);
            let encoded =
                requests.encode_for(entry.value.origin.authority(), request, headers, true)?;
            return Ok((Key { entry }, encoded));
        }
        let uri = if is_base {
            requests.origin()
        } else {
            request.origin()
        };
        let lookup = Lookup::try_new(uri).map_err(Error::Origin)?;
        let hash = lookup.hash();
        let bucket = self.entries.bucket(hash);
        let next = bucket.get();
        let (key, encoded) = if let Some(key) = self.find(next, hash, &lookup) {
            let encoded = requests.encode_for(
                key.entry.value.origin.authority(),
                request,
                headers,
                is_base,
            )?;
            (key, encoded)
        } else {
            let vacant = self
                .entries
                .vacant(token)
                .ok_or(Error::Origin(OriginError::Capacity))?;
            let origin = lookup.try_copy().map_err(Error::Origin)?;
            let encoded = requests.encode_for(origin.authority(), request, headers, is_base)?;
            let ip = uri::Authority::parse_ip(origin.host().as_bytes())
                .map_err(connect::Error::Resolve)
                .map_err(Error::Connect)?;
            let entry = vacant.insert(Registered {
                hash,
                next,
                address: net::SocketAddr::new(ip, origin.port()),
                origin,
            });
            bucket.set(Some(entry.index));
            (Key { entry }, encoded)
        };
        if is_base {
            self.base.set(Some(key.index()));
        }
        Ok((key, encoded))
    }

    fn find(
        &self,
        mut next: Option<depot::raw::Published<'d, P>>,
        hash: u32,
        lookup: &Lookup<'_>,
    ) -> Option<Key<'_, 'd, P>> {
        while let Some(index) = next {
            let entry = self.entries.get(index);
            if entry.value.hash == hash && lookup.matches(&entry.value.origin) {
                return Some(Key { entry });
            }
            next = entry.value.next;
        }
        None
    }
}
