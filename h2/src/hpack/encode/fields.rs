use dynamic::table::delta;
use o3::buffer::write::{self, consume};
use sark_http::{
    self, field,
    field::{
        Entry, Lower,
        metadata::{block::Connect, integer},
    },
    payload::{compress::dynamic, response},
};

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
    draft: delta::Draft<encode::Encoder>,
    out: &'a mut W,
    used: usize,
    limit: usize,
    error: Option<Error<W::Error>>,
    mode: encode::Mode,
    connect: Connect,
    method: Option<&'a mut response::Method>,
}

impl<W: write::Sink> Sink<'_, W> {
    pub(crate) fn new<'a>(
        encoder: encode::Encoder,
        out: &'a mut W,
        limit: usize,
        connect: Connect,
        method: Option<&'a mut response::Method>,
    ) -> Sink<'a, W> {
        let mode = encoder.mode;
        let error = encoder.prefix(out).err().map(Error::Write);
        let draft = delta::Draft::new(encoder);
        Sink {
            draft,
            out,
            used: 0,
            limit,
            error,
            mode,
            connect,
            method,
        }
    }

    fn admit(&mut self, name: usize, value: usize) -> bool {
        let Some(next) = self
            .used
            .checked_add(name)
            .and_then(|used| used.checked_add(value))
            .and_then(|used| used.checked_add(dynamic::ENTRY_OVERHEAD))
        else {
            self.error = Some(Error::ListOverflow {
                used: self.used,
                name,
                value,
            });
            return false;
        };
        if next > self.limit {
            self.error = Some(Error::List {
                used: self.used,
                name,
                value,
                limit: self.limit,
            });
            return false;
        }
        self.used = next;
        true
    }

    pub(super) fn finish(self) -> (Result<(), Error<W::Error>>, encode::Commit) {
        let result = match self.error {
            Some(error) => Err(error),
            None => Ok(()),
        };
        (result, encode::Commit::new(self.draft.finish()))
    }
}

impl<'field, W: write::Sink> field::Sink<'field> for Sink<'_, W> {
    fn entry(&mut self, header: Entry<'field>) {
        if self.error.is_some() {
            return;
        }
        if !self.admit(header.name().len(), header.value().as_bytes().len()) {
            return;
        }
        if header.name() == b":protocol" && self.connect == Connect::Disabled {
            self.error = Some(Error::ConnectDisabled);
            return;
        }
        if let Err(cause) =
            encode::Encoder::encode_field(&mut self.draft, header.as_record(), self.out, self.mode)
        {
            self.error = Some(match cause {
                encode::Error::Dynamic(cause) => Error::Dynamic(cause),
                encode::Error::Write(cause) => Error::Write(cause),
            });
            return;
        }
        // Pseudo-names enter through Entry; generated names prove lowercase tokens.
        if let Some(method) = self.method.as_deref_mut()
            && header.name() == b":method"
        {
            *method = response::Method::from_bytes(header.value().as_bytes());
        }
    }

    fn encoded_with<E: field::Encode>(
        &mut self,
        name: Lower<&'field [u8]>,
        encoded: E,
        indexing: field::Indexing,
    ) {
        if self.error.is_some() {
            return;
        }
        let name = name.as_ref();
        let vlen = encoded.encoded_len();
        if !self.admit(name.len(), vlen) {
            return;
        }
        let result = 'write: {
            if let Err(cause) =
                encode::Encoder::encode_name(&self.draft, name, indexing, self.out, self.mode)
            {
                break 'write Err(cause);
            }
            if let Err(cause) = integer::PrefixedInt::<7>::new(vlen as u64).try_encode(0, self.out)
            {
                break 'write Err(cause);
            }
            encoded.try_write(self.out)
        };
        if let Err(cause) = result {
            self.error = Some(Error::Write(cause));
        }
    }
}
