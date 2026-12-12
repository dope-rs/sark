use dynamic::table::delta;
use o3::buffer::write::consume;
use sark_http::{
    self, field,
    field::{
        Entry, Lower, Origin,
        metadata::{block::Connect, integer, map::record},
    },
    payload::{compress::dynamic, response},
};
use std::marker::PhantomData;

use crate::{conn::outputs::wire::Wire, hpack::encode};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error<E = consume::Error> {
    Write(E),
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
pub(super) struct Sink<'a, 'wire, B> {
    draft: delta::Draft<'a>,
    out: &'a mut Wire<'wire>,
    budget: B,
    connect: Connect,
    method: Option<&'a mut response::Method>,
}

pub(super) trait Budget {
    fn admit(&mut self, name: usize, value: usize) -> Result<(), Error>;
}

impl Budget for () {
    fn admit(&mut self, _: usize, _: usize) -> Result<(), Error> {
        Ok(())
    }
}

pub(super) struct List {
    used: usize,
    limit: usize,
}

impl List {
    pub(super) fn new(limit: usize) -> Self {
        Self { used: 0, limit }
    }
}

impl Budget for List {
    fn admit(&mut self, name: usize, value: usize) -> Result<(), Error> {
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
}

impl<'wire, B: Budget> Sink<'_, 'wire, B> {
    pub(crate) fn new<'a>(
        draft: delta::Draft<'a>,
        out: &'a mut Wire<'wire>,
        budget: B,
        connect: Connect,
        method: Option<&'a mut response::Method>,
    ) -> Sink<'a, 'wire, B> {
        Sink {
            draft,
            out,
            budget,
            connect,
            method,
        }
    }

    pub(super) fn emit(mut self, source: impl field::Source) -> Result<(), Error> {
        let result = source.emit(&mut self).map(drop);
        self.draft.finish();
        result
    }

    fn field<F: Origin>(&mut self, source: F) -> Result<(), Error> {
        let header = source.record();
        self.budget.admit(header.name.len(), header.value.len())?;
        if header.name == b":protocol" && self.connect == Connect::Disabled {
            return Err(Error::ConnectDisabled);
        }
        let literal = match encode::Encoder::encode_field(
            &mut self.draft,
            source,
            self.out,
            encode::Mode::Shortest,
        ) {
            Ok(literal) => literal,
            Err(encode::Error::Write(cause)) => return Err(Error::Write(cause)),
        };
        if literal {
            let coded = const {
                match (F::FIELD, F::HUFFMAN) {
                    (Some(field), Some(value)) => value.for_bytes(field.value().get()),
                    _ => None,
                }
            };
            match coded {
                None => encode::Mode::Shortest.write(header.value, self.out),
                Some([]) => encode::Mode::Plain.write(header.value, self.out),
                Some(coded) if coded.len() < 127 => {
                    self.out.write_octets(&[0x80 | coded.len() as u8], coded)
                }
                Some(coded) => integer::PrefixedInt::<7>::new(coded.len() as u64)
                    .try_encode(0x80, self.out)
                    .and_then(|()| self.out.write_octets(&[], coded)),
            }
            .map_err(Error::Write)?;
        }
        if let Some(method) = self.method.as_deref_mut()
            && header.name == b":method"
        {
            *method = response::Method::from_bytes(header.value);
        }
        Ok(())
    }
}

impl<'field, B: Budget> field::Sink<'field> for &mut Sink<'_, '_, B> {
    type Error = Error;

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
        self.budget.admit(name.len(), vlen)?;
        encode::Encoder::encode_name::<_, record::Entry<'_>>(
            &self.draft,
            name,
            indexing,
            self.out,
            encode::Mode::Shortest,
        )
        .map_err(Error::Write)?;
        integer::PrefixedInt::<7>::new(vlen as u64)
            .try_encode(0, self.out)
            .map_err(Error::Write)?;
        encoded.try_write(self.out).map_err(Error::Write)?;
        Ok(self)
    }
}
