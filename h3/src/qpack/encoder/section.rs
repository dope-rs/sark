use std::mem;

use o3::{alloc, depot::heap::packed};
use sark_core::http::{
    field::{
        self, Origin,
        date::Stamp,
        metadata::{
            block::{Connect, encode::Lines},
            map::record::{Entry, Span},
            strings,
        },
    },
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
    const IDENTITY: bool = false;

    fn has_room(&self, _: usize) -> bool {
        true
    }

    fn check<const FIT: bool, const RAW: bool>(
        &mut self,
        name: &[u8],
        value: usize,
    ) -> Result<(), encoder::Error>;

    fn try_field<const RAW: bool>(&mut self, name: &[u8], value: &[u8])
    -> Result<(), alloc::Error>;
}

impl Capture for () {
    fn check<const FIT: bool, const RAW: bool>(
        &mut self,
        _: &[u8],
        _: usize,
    ) -> Result<(), encoder::Error> {
        Ok(())
    }

    fn try_field<const RAW: bool>(&mut self, _: &[u8], _: &[u8]) -> Result<(), alloc::Error> {
        Ok(())
    }
}

impl Capture for (Identity, usize) {
    const IDENTITY: bool = true;

    fn check<const FIT: bool, const RAW: bool>(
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

    fn try_field<const RAW: bool>(
        &mut self,
        name: &[u8],
        value: &[u8],
    ) -> Result<(), alloc::Error> {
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

impl Peer<()> {
    pub(crate) fn indexed<S: field::Source>(
        mut self,
        plan: &statics::Indexed,
        date: bool,
    ) -> Result<(), encoder::Error> {
        let bytes = plan.size + usize::from(date) * (ENTRY_OVERHEAD + b"date".len() + Stamp::LEN);
        if self.has_room(bytes) {
            return Ok(());
        }
        let Some((status, fields)) = S::RESPONSE else {
            unreachable!("response")
        };
        let status = status.as_record();
        self.check::<false, false>(status.name, status.value.len())?;
        for entry in fields.entries() {
            let field = entry.as_record();
            self.check::<false, false>(field.name, field.value.len())?;
        }
        if date {
            self.check::<false, false>(b"date", Stamp::LEN)?;
        }
        Ok(())
    }
}

impl<C: Capture> Capture for Peer<C> {
    const IDENTITY: bool = C::IDENTITY;

    fn has_room(&self, size: usize) -> bool {
        size as u64 <= self.remaining
    }

    fn check<const FIT: bool, const RAW: bool>(
        &mut self,
        name: &[u8],
        value: usize,
    ) -> Result<(), encoder::Error> {
        if RAW && name == b":protocol" && self.connect == Connect::Disabled {
            return Err(encoder::Error::ConnectDisabled);
        }
        if !FIT {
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
        self.capture.check::<false, RAW>(name, value)
    }

    fn try_field<const RAW: bool>(
        &mut self,
        name: &[u8],
        value: &[u8],
    ) -> Result<(), alloc::Error> {
        if RAW && name == b":method" {
            self.method = Some(Method::from_bytes(value));
        }
        self.capture.try_field::<RAW>(name, value)
    }
}

struct Dynamic<'a> {
    delta: encoder::Delta<'a>,
    permit: ledger::Ledger<'a>,
}

struct Idle<'a> {
    table: &'a mut dynamics::Table<mode::Direct>,
    ledger: &'a mut packed::Store<ledger::Id>,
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
            let floor = ledger::floor(idle.ledger, idle.received);
            if let Some(permit) =
                ledger::Ledger::new(idle.ledger, idle.stream, idle.limit, idle.received)
            {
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
}

impl<C: Capture> Lines for Section<'_, C> {
    type Error = encoder::Error;

    fn fits(&self, bytes: usize) -> bool {
        self.identity.has_room(bytes)
    }

    fn reserve<S: field::Source>(&mut self, source: &S) -> Result<(), encoder::Error> {
        if !C::IDENTITY {
            self.output.reserve(source, self.encoding)?;
        }
        Ok(())
    }

    fn admit<const FIT: bool, const RAW: bool>(
        &mut self,
        name: &[u8],
        bytes: usize,
    ) -> Result<(), encoder::Error> {
        self.identity.check::<FIT, RAW>(name, bytes)
    }

    fn field<F: Origin>(&mut self, field: Entry<'_>) -> Result<(), encoder::Error> {
        self.identity.try_field::<true>(field.name, field.value)?;
        if matches!(field.indexing, field::Indexing::Never) {
            return self.output.literal(field, self.encoding);
        }
        if let Some(found) = statics::Index::find::<F, true>(field.name, field.value) {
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
        delta.encode(field, permit, &mut self.output, self.encoding)
    }

    fn encoded<E: field::Encode>(
        &mut self,
        name: field::Lower<&[u8]>,
        encoded: E,
        len: usize,
        indexing: field::Indexing,
    ) -> Result<(), encoder::Error> {
        let name = name.get();
        if matches!(indexing, field::Indexing::Never) {
            self.output.name(name, self.encoding, indexing)?;
        } else if let Some(found) = statics::Index::find::<Entry<'_>, false>(name, &[]) {
            self.output.static_name(found.name)?;
        } else if let Some(Dynamic { delta, permit }) =
            Idle::open(&mut self.idle, &mut self.dynamic)?
            && let Some(result) = delta.name(name, permit, &mut self.output)
        {
            result?;
        } else {
            self.output.name(name, self.encoding, indexing)?;
        }
        let value = self.output.encoded(encoded, len)?;
        self.identity.try_field::<false>(name, value)?;
        Ok(())
    }
}
