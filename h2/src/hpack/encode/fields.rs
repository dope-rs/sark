use dynamic::table::delta;
use o3::buffer::write::{self, consume};
use sark_http::{
    self, field,
    field::{
        Entry, Lower,
        Origin,
        metadata::{block::Connect, integer, map::record},
    },
    payload::{compress::dynamic, response},
};
use std::marker::PhantomData;

use crate::hpack::encode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error<E = consume::Error> {
    Write(E),
    Dynamic(delta::Fault),
    ConnectDisabled,
    List {
        used: usize,
        name: usize,
        value: usize,
        limit: usize,
    },
    ListOverflow {
        used: usize,
        name: usize,
        value: usize,
    },
}

/// Bounded transaction over an encoder and its reusable output block.
pub(super) struct Sink<'a, W: write::Sink> {
    draft: delta::Draft<delta::Borrow<'a>>,
    out: &'a mut W,
    used: usize,
    limit: usize,
    mode: encode::Mode,
    connect: Connect,
    method: Option<&'a mut response::Method>,
}

impl<W: write::Sink> Sink<'_, W> {
    pub(crate) fn new<'a>(
        draft: delta::Draft<delta::Borrow<'a>>,
        mode: encode::Mode,
        out: &'a mut W,
        limit: usize,
        connect: Connect,
        method: Option<&'a mut response::Method>,
    ) -> Sink<'a, W> {
        Sink {
            draft,
            out,
            used: 0,
            limit,
            mode,
            connect,
            method,
        }
    }

    fn admit(&mut self, name: usize, value: usize) -> Result<(), Error<W::Error>> {
        let Some(next) = self
            .used
            .checked_add(name)
            .and_then(|used| used.checked_add(value))
            .and_then(|used| used.checked_add(dynamic::ENTRY_OVERHEAD))
        else {
            return Err(Error::ListOverflow {
                used: self.used,
                name,
                value,
            });
        };
        if next > self.limit {
            return Err(Error::List {
                used: self.used,
                name,
                value,
                limit: self.limit,
            });
        }
        self.used = next;
        Ok(())
    }

    pub(super) fn finish(self) {
        drop(self.draft.finish());
    }

    fn field<F: Origin>(&mut self, source: F) -> Result<(), Error<W::Error>> {
        let header = source.record();
        self.admit(header.name.len(), header.value.len())?;
        if header.name == b":protocol" && self.connect == Connect::Disabled {
            return Err(Error::ConnectDisabled);
        }
        match encode::Encoder::encode_field(&mut self.draft, source, self.out, self.mode) {
            Ok(()) => {}
            Err(encode::Error::Dynamic(cause)) => return Err(Error::Dynamic(cause)),
            Err(encode::Error::Write(cause)) => return Err(Error::Write(cause)),
        }
        if let Some(method) = self.method.as_deref_mut()
            && header.name == b":method"
        {
            *method = response::Method::from_bytes(header.value);
        }
        Ok(())
    }
}

impl<'field, W: write::Sink> field::Sink<'field> for &mut Sink<'_, W> {
    type Error = Error<W::Error>;

    fn entry(self, header: Entry<'field>) -> Result<Self, Self::Error> {
        self.field(header.as_record())?;
        Ok(self)
    }

    fn constant<C: field::Constant>(self) -> Result<Self, Self::Error> {
        self.field(PhantomData::<C>)?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: Lower<&'field [u8]>,
        encoded: E,
        indexing: field::Indexing,
    ) -> Result<Self, Self::Error> {
        let name = name.as_ref();
        let vlen = encoded.encoded_len();
        self.admit(name.len(), vlen)?;
        encode::Encoder::encode_name::<_, _, record::Entry<'_>>(
            &self.draft,
            name,
            indexing,
            self.out,
            self.mode,
        )
        .map_err(Error::Write)?;
        integer::PrefixedInt::<7>::new(vlen as u64)
            .try_encode(0, self.out)
            .map_err(Error::Write)?;
        encoded.try_write(self.out).map_err(Error::Write)?;
        Ok(self)
    }
}
