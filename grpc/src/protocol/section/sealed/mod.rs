use core::slice;

use o3::buffer::{pool, pool::owners};
use sark_core::manifold::stream::Section;
use sark_http::{
    field::{
        Indexing, base64,
        metadata::{block, map::record::Entry, packed},
        text::percent::decoder,
    },
    payload::response::status,
};

use crate::{
    Reason, Retained,
    details::{Binary, Fault},
    protocol::{
        request::timeout,
        response,
        section::{
            JOINED, PREFIX, Seal,
            part::End,
            seal::{self, Header, Span},
        },
    },
};

mod current;

/// Response spans retain decoder-established UTF-8 through folding and freezing.
#[repr(transparent)]
#[derive(Debug)]
pub(crate) struct Valid {
    storage: pool::Span<owners::Plain<pool::Layout>, pool::Owned, pool::Frozen>,
}

struct Capacity;

#[derive(Debug)]
pub(crate) enum Failure {
    Capacity,
    Message(decoder::Error),
    Timeout(timeout::Error),
    Binary { field: Binary, error: base64::Error },
}

impl Failure {
    pub(crate) const fn code(&self) -> crate::Code {
        match self {
            Self::Binary { field, error } => field.code(error),
            Self::Timeout(_) => crate::Code::InvalidArgument,
            Self::Capacity | Self::Message(_) => crate::Code::Internal,
        }
    }
}

impl From<Capacity> for Failure {
    fn from(_: Capacity) -> Self {
        Self::Capacity
    }
}

struct Fold<'a> {
    bytes: &'a mut [u8],
    read: usize,
    written: usize,
}

impl Valid {
    pub(in crate::protocol) fn admit<C: block::Initial>(
        owner: Retained,
        kind: block::Kind,
    ) -> Result<Self, seal::Error> {
        let mut storage = owner.into_lease();
        // SAFETY: Owner requires exactly this zeroed prefix followed by complete records.
        // Header is aligned to one; zero denotes valid values in all of its fields.
        let (header, bytes) = unsafe {
            let (prefix, bytes) = storage.as_mut_slice().split_at_mut_unchecked(PREFIX);
            (&mut *prefix.as_mut_ptr().cast::<Header>(), bytes)
        };
        let mut seal = Seal::new(header, kind);
        let end = bytes.len();
        let mut fold = Fold {
            bytes,
            read: 0,
            written: 0,
        };
        while fold.read < end {
            current::field::<C>(&mut fold, &mut seal, end).map_err(seal::Error::Fold)?;
        }
        seal.require::<C>();
        let fault = seal.into_fault();
        if fault != Fault::None {
            return Err(seal::Error::Stored(fault));
        }
        let len = PREFIX + fold.written;
        storage.truncate(len);
        Ok(Self {
            storage: storage.freeze(),
        })
    }

    pub(in crate::protocol) fn header(&self) -> &Header {
        // SAFETY: Valid freezes the Header written into the same lease. Its alignment is one.
        unsafe { &*self.storage.as_ref().as_ptr().cast::<Header>() }
    }

    pub(in crate::protocol) fn present<const FIRST: bool>(&self) -> Option<&[u8]> {
        let header = self.header();
        let span = if FIRST { header.first } else { header.second };
        if span.start == 0 {
            return None;
        }
        // SAFETY: this present span was read from the same immutable owner.
        Some(unsafe { self.range(span) })
    }

    unsafe fn range(&self, span: Span) -> &[u8] {
        let start = span.start as usize;
        // SAFETY: the caller supplies a span on this owner, either captured or the zeroed empty range.
        unsafe {
            self.storage
                .as_ref()
                .get_unchecked(start..start + span.len as usize)
        }
    }

    pub(in crate::protocol) fn first(&self) -> &[u8] {
        // SAFETY: both an absent 0..0 and a captured first span belong to this owner.
        unsafe { self.range(self.header().first) }
    }

    pub(crate) fn http(response: &response::Head) -> status::Code {
        // SAFETY: initial response admission requires a valid HTTP status.
        unsafe {
            (&raw const response.owner().header().http)
                .cast::<status::Code>()
                .read_unaligned()
        }
    }

    pub(crate) fn entries(owner: Option<&Self>) -> impl Iterator<Item = Entry<'_>> {
        let fields = match owner {
            // SAFETY: Valid freezes the complete seal and admitted field sequence.
            Some(owner) => unsafe { owner.storage.as_ref().get_unchecked(PREFIX..) },
            None => &[],
        };
        Iter {
            fields,
            parts: None,
        }
    }
}

impl PartialEq for Valid {
    fn eq(&self, other: &Self) -> bool {
        Self::entries(Some(self)).eq(Self::entries(Some(other)))
    }
}

impl Eq for Valid {}

const _: () = {
    assert!(
        core::mem::size_of::<Retained>()
            == core::mem::size_of::<
                pool::Span<owners::Plain<pool::Layout>, pool::Owned, pool::Frozen>,
            >()
    );
    assert!(core::mem::size_of::<Option<Retained>>() == core::mem::size_of::<Retained>());
    assert!(core::mem::size_of::<Valid>() == core::mem::size_of::<Retained>());
    assert!(core::mem::size_of::<Option<Valid>>() == core::mem::size_of::<Valid>());
};

struct Iter<'a> {
    fields: &'a [u8],
    parts: Option<Parts<'a>>,
}

struct Parts<'a> {
    name: &'a [u8],
    rest: &'a [u8],
    indexing: Indexing,
    end: End,
}

impl<'a> Iterator for Iter<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let parts = match self.parts {
            Some(ref mut parts) => {
                if matches!(parts.end, End::Last) {
                    let field = Entry::new(parts.name, parts.rest).with_index(parts.indexing);
                    self.parts = None;
                    return Some(field);
                }
                parts
            }
            None => {
                if self.fields.is_empty() {
                    return None;
                }
                // SAFETY: Valid retains whole records and reserves JOINED in the name length.
                let (field, joined) =
                    unsafe { packed::raw::Iter::tagged::<JOINED>(&mut self.fields) };
                if !joined {
                    return Some(field);
                }
                self.parts.insert(Parts {
                    name: field.name,
                    rest: field.value,
                    indexing: field.indexing,
                    end: End::More,
                })
            }
        };
        Some(parts.next())
    }
}

impl<'a> Parts<'a> {
    fn next(&mut self) -> Entry<'a> {
        let mut value = 0usize;
        let mut shift = 0;
        let end = self.rest.as_ptr_range().end;
        let mut cursor = self.rest.as_ptr();
        // SAFETY: Fold writes each non-final part as a complete usize-bounded
        // varint followed by its decoded bytes. The last payload has no prefix.
        unsafe {
            loop {
                let byte = cursor.read();
                cursor = cursor.add(1);
                value |= usize::from(byte & 0x7f).wrapping_shl(shift);
                if byte & 0x80 == 0 {
                    break;
                }
                shift = shift.wrapping_add(7);
            }
            let len = value >> 1;
            let tail = cursor.add(len);
            self.rest = slice::from_raw_parts(tail, end.offset_from_unsigned(tail));
            self.end = if value & 1 == 0 { End::More } else { End::Last };
            Entry::new(self.name, slice::from_raw_parts(cursor, len)).with_index(self.indexing)
        }
    }
}

const _: () = assert!(size_of::<Iter<'static>>() == 7 * size_of::<usize>());

#[repr(transparent)]
#[derive(Debug)]
pub(crate) struct Trailers(Valid);

pub(crate) enum Terminal {
    Trailers(Trailers),
    Http(status::Code),
}

impl Terminal {
    pub(crate) fn new(
        owner: Retained,
        section: Section,
        initial: Option<status::Code>,
    ) -> Result<Self, crate::Status> {
        let kind = match section {
            Section::Initial => block::Kind::Initial,
            Section::Trailing => block::Kind::Trailers,
        };
        let owner = Valid::admit::<block::Response>(owner, kind)?;
        let header = owner.header();
        let Some(code) = header.code() else {
            if let Some(status) = header.http.or(initial) {
                return Ok(Self::Http(status));
            }
            return Err(crate::Status::new(
                crate::Code::Internal,
                Reason::StatusMissing,
            ));
        };
        if let Some(bytes) = owner.present::<false>() {
            crate::details::RichStatus::check(code, bytes)?;
        }
        Ok(Self::Trailers(Trailers(owner)))
    }
}

impl Trailers {
    pub(crate) fn code(&self) -> crate::Code {
        // SAFETY: Terminal creates Trailers only after reading a present gRPC code.
        unsafe {
            (&raw const self.0.header().code)
                .cast::<crate::Code>()
                .read()
        }
    }

    pub(crate) fn message(&self) -> Option<&str> {
        let message = self.0.present::<true>()?;
        // SAFETY: response admission records only repaired UTF-8 in the first span.
        Some(unsafe { str::from_utf8_unchecked(message) })
    }

    pub(crate) fn details(&self) -> Option<&[u8]> {
        self.0.present::<false>()
    }

    pub(crate) const fn owner(&self) -> &Valid {
        &self.0
    }
}

const _: () = assert!(core::mem::size_of::<Trailers>() == core::mem::size_of::<Valid>());
