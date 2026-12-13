use dynamic::table::delta;
use o3::buffer::write::consume;
use sark_http::{
    self, field,
    field::{
        Lower, Origin,
        metadata::{
            block::{Connect, encode::Lines},
            integer,
            map::record,
        },
    },
    payload::{compress::dynamic, response},
};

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
struct Sink<'a, 'wire> {
    draft: delta::Draft<'a>,
    out: &'a mut Wire<'wire>,
    budget: List,
    connect: Connect,
    method: Option<&'a mut response::Method>,
}

struct List {
    used: usize,
    limit: usize,
}

impl List {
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

pub(super) fn emit<'a>(
    draft: delta::Draft<'a>,
    out: &'a mut Wire<'_>,
    limit: usize,
    connect: Connect,
    method: Option<&'a mut response::Method>,
    source: impl field::Source,
) -> Result<(), Error> {
    let mut sink = Sink {
        draft,
        out,
        budget: List { used: 0, limit },
        connect,
        method,
    };
    let result = sink.emit(source);
    sink.draft.finish();
    result
}

impl Lines for Sink<'_, '_> {
    type Error = Error;

    fn fits(&self, bytes: usize) -> bool {
        bytes <= self.budget.limit
    }

    fn admit<const FIT: bool, const RAW: bool>(
        &mut self,
        name: &[u8],
        bytes: usize,
    ) -> Result<(), Error> {
        if !FIT {
            self.budget.admit(name.len(), bytes)?;
        }
        if RAW && self.connect == Connect::Disabled && name == b":protocol" {
            return Err(Error::ConnectDisabled);
        }
        Ok(())
    }

    fn field<F: Origin>(&mut self, header: record::Entry<'_>) -> Result<(), Error> {
        if encode::Encoder::encode_field::<_, F>(
            &mut self.draft,
            header,
            self.out,
            encode::Mode::Shortest,
        )
        .map_err(Error::Write)?
        {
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

    fn encoded<E: field::Encode>(
        &mut self,
        name: Lower<&[u8]>,
        encoded: E,
        vlen: usize,
        indexing: field::Indexing,
    ) -> Result<(), Error> {
        let name = name.get();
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
        encoded.try_write(self.out).map_err(Error::Write)
    }
}
