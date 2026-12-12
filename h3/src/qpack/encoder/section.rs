use std::{marker::PhantomData, mem};

use o3::alloc;
use sark_http::{
    self, field,
    field::Origin,
    field::metadata::{block::Connect, map::record::Span, strings},
    payload::{
        compress::dynamic::{ENTRY_OVERHEAD, mode, table::delta::buffer::Storage},
        response::Method,
    },
};

use crate::{
    frame,
    qpack::{self, dynamics, encoder, identity::Identity, ledger, statics},
};

pub(crate) struct Section<'a, C = ()> {
    idle: Option<Idle<'a>>,
    dynamic: Option<Dynamic<'a>>,
    section: &'a mut Vec<u8>,
    output: encoder::Output,
    encoding: strings::Encoding,
    identity: C,
}

/// Unit capture removes identity state and work from ordinary field sections.
pub(crate) trait Capture {
    fn has_room(&self, _: usize) -> bool {
        false
    }

    fn check<const TOTAL: bool>(&mut self, name: &[u8], value: usize)
    -> Result<(), encoder::Error>;

    fn try_field(&mut self, name: &[u8], value: &[u8]) -> Result<(), alloc::Error>;
}

impl Capture for () {
    fn check<const TOTAL: bool>(&mut self, _: &[u8], _: usize) -> Result<(), encoder::Error> {
        Ok(())
    }

    fn try_field(&mut self, _: &[u8], _: &[u8]) -> Result<(), alloc::Error> {
        Ok(())
    }
}

impl Capture for (Identity, usize) {
    fn check<const TOTAL: bool>(
        &mut self,
        name: &[u8],
        value: usize,
    ) -> Result<(), encoder::Error> {
        let required = self
            .0
            .len()
            .checked_add(16)
            .and_then(|size| size.checked_add(name.len()))
            .and_then(|size| size.checked_add(value))
            .ok_or(alloc::Error::Overflow)?;
        if required > self.1 {
            return Err(encoder::Error::FieldCapacity {
                required,
                limit: self.1,
            });
        }
        Ok(())
    }

    fn try_field(&mut self, name: &[u8], value: &[u8]) -> Result<(), alloc::Error> {
        self.0
            .try_field(Span::from_slice(name), Span::from_slice(value))
    }
}

/// Peer admission and response facts from the same field emission as QPACK.
pub(crate) struct Peer<C> {
    capture: C,
    remaining: u64,
    connect: Connect,
    method: Option<Method>,
}

impl<C> Peer<C> {
    pub(crate) fn new(peer: Option<&frame::Settings>, capture: C) -> Self {
        Self {
            capture,
            remaining: peer
                .and_then(frame::Settings::field_limit)
                .map_or(u64::MAX, |limit| limit.get()),
            connect: peer.map_or(Connect::Disabled, frame::Settings::connect),
            method: None,
        }
    }

    pub(crate) fn into_parts(self) -> (C, Option<Method>) {
        (self.capture, self.method)
    }
}

impl<C: Capture> Capture for Peer<C> {
    fn has_room(&self, size: usize) -> bool {
        size as u64 <= self.remaining
    }

    fn check<const TOTAL: bool>(
        &mut self,
        name: &[u8],
        value: usize,
    ) -> Result<(), encoder::Error> {
        if name == b":protocol" && self.connect == Connect::Disabled {
            return Err(encoder::Error::ConnectDisabled);
        }
        if !TOTAL {
            self.remaining = self
                .remaining
                .checked_sub(ENTRY_OVERHEAD as u64)
                .and_then(|left| left.checked_sub(name.len() as u64))
                .and_then(|left| left.checked_sub(value as u64))
                .ok_or(encoder::Error::FieldSection {
                    remaining: self.remaining,
                    name: name.len(),
                    value,
                })?;
        }
        self.capture.check::<false>(name, value)
    }

    fn try_field(&mut self, name: &[u8], value: &[u8]) -> Result<(), alloc::Error> {
        if name == b":method" {
            self.method = Some(Method::from_bytes(value));
        }
        self.capture.try_field(name, value)
    }
}

struct Dynamic<'a> {
    delta: encoder::Delta<'a>,
    permit: ledger::Admission<'a>,
}

struct Idle<'a> {
    table: &'a mut dynamics::Table<mode::Direct>,
    ledger: &'a mut ledger::Ledger,
    staged: &'a mut Option<Storage>,
    stream: u64,
    limit: u64,
    received: u64,
}

impl<'a> Idle<'a> {
    fn open<'s>(
        idle: &mut Option<Self>,
        dynamic: &'s mut Option<Dynamic<'a>>,
    ) -> Result<Option<&'s mut Dynamic<'a>>, encoder::Error> {
        if let Some(idle) = idle.take() {
            let floor = idle.ledger.floor(idle.received);
            if let Some(permit) = idle.ledger.admit(idle.stream, idle.limit, idle.received) {
                *dynamic = Some(Dynamic {
                    delta: encoder::Delta::try_new(idle.table, floor, idle.staged)?,
                    permit,
                });
            }
        }
        Ok(dynamic.as_mut())
    }
}

const _: () =
    assert!(core::mem::size_of::<Option<Dynamic<'_>>>() == core::mem::size_of::<Dynamic<'_>>());

impl<'a, C: Capture> Section<'a, C> {
    pub(super) fn new(target: &'a mut encoder::State, stream: u64, identity: C) -> Self {
        let section = &mut target.section;
        let staged = &mut target.staged;
        let idle = match &mut target.outstanding {
            encoder::Tracking::Active { table, ledger } if table.view().capacity() != 0 => {
                Some(Idle {
                    table,
                    ledger,
                    staged,
                    stream,
                    limit: target.max_blocked_streams,
                    received: target.known_received_count,
                })
            }
            encoder::Tracking::Disabled | encoder::Tracking::Active { .. } => {
                *staged = None;
                None
            }
        };
        let output = encoder::Output::new(mem::take(section));
        Self {
            idle,
            dynamic: None,
            section,
            output,
            encoding: target.encoding,
            identity,
        }
    }

    pub(super) fn discard(self) {
        if let Some(dynamic) = self.dynamic {
            dynamic.delta.rollback();
        }
        encoder::recycle(self.section, self.output.into_vec());
    }

    pub(super) fn finish(self) -> encoder::Prepared<'a, C> {
        let Self {
            dynamic,
            section,
            output,
            identity,
            ..
        } = self;
        let (encoded, required, base, tracking, delta) = match dynamic {
            Some(Dynamic { delta, permit }) => {
                let required = permit.required();
                let encoded = delta.encode_count(required);
                let base = delta.base();
                (
                    encoded,
                    required,
                    base,
                    permit.track(),
                    Some(delta.finish()),
                )
            }
            None => (0, 0, 0, None, None),
        };
        encoder::Prepared {
            section: qpack::Section::new(encoded, required, base, output.into_vec()),
            identity,
            commit: encoder::Commit {
                tracking,
                section,
                delta,
            },
        }
    }

    fn try_encode<const TOTAL: bool, F: Origin>(
        &mut self,
        source: F,
    ) -> Result<(), encoder::Error> {
        let field = source.record();
        self.identity
            .check::<TOTAL>(field.name, field.value.len())?;
        self.identity.try_field(field.name, field.value)?;
        if matches!(field.indexing, field::Indexing::Never) {
            return self.output.literal(field, self.encoding);
        }
        if let Some(found) = statics::field::<F>(field) {
            return match found.exact {
                Some(index) => self.output.use_static(index),
                None => self
                    .output
                    .copy_static(found.name, field.value, self.encoding),
            };
        }
        let Some(Dynamic { delta, permit }) = Idle::open(&mut self.idle, &mut self.dynamic)? else {
            return self.output.literal(field, self.encoding);
        };
        let base = delta.base();
        let search = permit.search(delta.next);
        let mut query = delta.query(field);
        if let Some(mut search) = search {
            if let Some(index) = query.exact(&mut search) {
                query.protect(index);
                return self.output.use_dynamic(index, base);
            }
            if let Some(index) = query.name(&mut search) {
                query.protect(index);
                return self
                    .output
                    .copy_dynamic(index, base, field.value, self.encoding);
            }
        }
        self.output.literal(field, self.encoding)?;
        query.try_insert()
    }
}

struct Fields<'s, 'a, C, const TOTAL: bool>(&'s mut Section<'a, C>);

impl<C: Capture> Section<'_, C> {
    pub(super) fn emit<S: field::Source>(&mut self, source: S) -> Result<(), encoder::Error> {
        if let Some(size) = const { S::EXACT_SECTION }
            && self.identity.has_room(size.size())
        {
            source.emit(Fields::<_, true>(self))?;
        } else {
            source.emit(Fields::<_, false>(self))?;
        }
        Ok(())
    }
}

impl<'field, C: Capture, const TOTAL: bool> field::Sink<'field> for Fields<'_, '_, C, TOTAL> {
    type Error = encoder::Error;

    fn entry(self, field: field::Entry<'field>) -> Result<Self, Self::Error> {
        self.0.try_encode::<TOTAL, _>(field.as_record())?;
        Ok(self)
    }

    fn constant<F: field::Constant>(self) -> Result<Self, Self::Error> {
        self.0.try_encode::<TOTAL, _>(PhantomData::<F>)?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: field::Lower<&'field [u8]>,
        encoded: E,
        indexing: field::Indexing,
    ) -> Result<Self, Self::Error> {
        self.0
            .generated::<TOTAL, _>(name.get(), encoded, indexing)?;
        Ok(self)
    }
}

impl<C: Capture> Section<'_, C> {
    fn generated<const TOTAL: bool, E: field::Encode>(
        &mut self,
        name: &[u8],
        encoded: E,
        indexing: field::Indexing,
    ) -> Result<(), encoder::Error> {
        let len = encoded.encoded_len();
        self.identity.check::<TOTAL>(name, len)?;
        if matches!(indexing, field::Indexing::Never) {
            self.output.name(name, self.encoding, indexing)?;
        } else if let Some(index) = statics::name(name) {
            self.output.static_name(index)?;
        } else {
            let indexed = match Idle::open(&mut self.idle, &mut self.dynamic)? {
                Some(Dynamic { delta, permit }) => {
                    let index = delta.needle(name, permit);
                    if let Some(index) = index {
                        delta.protect(index);
                    }
                    index.map(|index| (index, delta.base()))
                }
                None => None,
            };
            if let Some((index, base)) = indexed {
                self.output.dynamic_name(index, base)?;
            } else {
                self.output.name(name, self.encoding, indexing)?;
            }
        }
        let value = self.output.encoded(encoded, len)?;
        self.identity.try_field(name, value)?;
        Ok(())
    }
}
