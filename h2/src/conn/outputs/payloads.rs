use crate::block::Initial;
use core::mem::{align_of, size_of};
use sark_core::life;
use sark_http::owner::cause;

use crate::{
    conn::{
        self, event,
        machine::ops::state,
        outputs::{self, Payload},
    },
    flow, frame, stream,
};
use dope::core::io::transfer;
use o3::{
    alloc,
    buffer::{Residency, hold},
    depot::{
        array::Index,
        queue::{
            group,
            group::{capacity, drain},
        },
    },
};

/// gRPC's fixed message prefix is the only copied prefix on the retained DATA
/// path. Keeping this exact avoids inflating every staged record.
pub(crate) const INLINE_PREFIX: usize = 5;
pub(crate) const MAX_PREFIX: usize = transfer::MAX_BYTES;

#[repr(transparent)]
#[derive(Clone, Copy)]
pub(in crate::conn) struct Mark(usize);

pub(crate) enum Inline {
    Empty([u8; 0]),
    One([u8; 1]),
    Two([u8; 2]),
    Three([u8; 3]),
    Four([u8; 4]),
    Five([u8; INLINE_PREFIX]),
}

#[repr(u8)]
pub(in crate::conn) enum Shared<'d> {
    Prefix(Data) = 0,
    Data {
        data: Data,
        body: Payload<'d>,
    } = 1,
    Wire {
        stream: stream::Key,
        mark: Mark,
        body: Payload<'d>,
    } = 2,
}

#[repr(C)]
pub(super) struct DataSlot<'d> {
    pub(super) tag: u8,
    pub(super) data: Data,
    pub(super) body: Payload<'d>,
}

#[repr(C)]
pub(super) struct WireSlot<'d> {
    pub(super) tag: u8,
    pub(super) stream: stream::Key,
    pub(super) mark: Mark,
    pub(super) body: Payload<'d>,
}

pub(super) enum Kind {
    Data(Data),
    Wire { stream: stream::Key, mark: Mark },
}

pub(in crate::conn) struct Data {
    pub(in crate::conn) credit: flow::Reserved,
    pub(super) mark: Mark,
    pub(super) header: [u8; frame::HEADER_LEN],
    pub(super) inline: Inline,
}

pub(crate) struct Ledger<'d> {
    records: group::Ledger<Shared<'d>, 1>,
    bytes: usize,
    resident: usize,
}

/// The selected native head and its ledger remain borrowed together.
pub(super) struct Front<'a, 'd> {
    pub(super) slot: Option<group::Front<'a, Shared<'d>, 1>>,
    pub(super) bytes: &'a mut usize,
    pub(super) resident: &'a mut usize,
}

/// The exact charge extracted from a native head, awaiting commit or restore.
pub(super) struct Taken<'a> {
    pub(super) bytes: &'a mut usize,
    pub(super) resident: &'a mut usize,
    pub(super) charge: usize,
    pub(super) retained: usize,
}

impl Inline {
    pub(crate) const EMPTY: Self = Self::Empty([]);

    pub(crate) fn prefix(slice: &[u8], max: usize) -> Self {
        match (slice, max) {
            ([], _) | (_, 0) => Self::Empty([]),
            ([a], _) | ([a, ..], 1) => Self::One([*a]),
            ([a, b], _) | ([a, b, ..], 2) => Self::Two([*a, *b]),
            ([a, b, c], _) | ([a, b, c, ..], 3) => Self::Three([*a, *b, *c]),
            ([a, b, c, d], _) | ([a, b, c, d, ..], 4) => Self::Four([*a, *b, *c, *d]),
            ([a, b, c, d, e, ..], _) => Self::Five([*a, *b, *c, *d, *e]),
        }
    }

    pub(super) const fn wire_len(&self) -> transfer::Len {
        match self {
            Self::Empty(_) => transfer::Len::fixed::<{ frame::HEADER_LEN }>(),
            Self::One(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + 1 }>(),
            Self::Two(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + 2 }>(),
            Self::Three(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + 3 }>(),
            Self::Four(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + 4 }>(),
            Self::Five(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + INLINE_PREFIX }>(),
        }
    }

    pub(super) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Empty(bytes) => bytes,
            Self::One(bytes) => bytes,
            Self::Two(bytes) => bytes,
            Self::Three(bytes) => bytes,
            Self::Four(bytes) => bytes,
            Self::Five(bytes) => bytes,
        }
    }
}

impl Mark {
    pub(super) const ZERO: Self = Self(0);

    pub(in crate::conn) const fn after(self, len: usize) -> Self {
        Self(self.0.wrapping_add(len))
    }

    pub(super) const fn distance(self, head: Self) -> usize {
        self.0.wrapping_sub(head.0)
    }
}

impl<'d> Shared<'d> {
    pub(super) fn head_len(&self) -> transfer::Len {
        match self {
            Self::Prefix(data) | Self::Data { data, .. } => data.inline.wire_len(),
            Self::Wire { .. } => transfer::Len::ZERO,
        }
    }

    fn charges(&self) -> (usize, usize) {
        match self {
            Self::Prefix(data) => (data.inline.wire_len().into_raw(), 0),
            Self::Data { data, body } => (
                data.inline.wire_len().into_raw() + body.len().get(),
                body.resident(),
            ),
            Self::Wire { body, .. } => (body.len().get(), 0),
        }
    }

    pub(super) const fn prefix_len(&self, head: Mark) -> usize {
        match self {
            Self::Prefix(data) | Self::Data { data, .. } => data.mark.distance(head),
            Self::Wire { mark, .. } => mark.distance(head),
        }
    }
}

impl<'d> Ledger<'d> {
    pub(crate) const MAX_MATERIALIZED_TAIL: usize = group::Ledger::<Shared<'d>, 1>::record_bytes();

    pub(super) fn try_new(capacity: capacity::Count<1>) -> Result<Self, alloc::Error> {
        Ok(Self {
            records: group::Ledger::try_new(capacity)?,
            bytes: 0,
            resident: 0,
        })
    }

    pub(super) const fn bytes(&self) -> usize {
        self.bytes
    }

    pub(in crate::conn) fn reserve_data(
        &mut self,
        key: stream::Key,
        resident: usize,
    ) -> Result<outputs::raw::Entry<'_, 'd>, conn::Error> {
        hold::Charge::from_commit(0, self.resident, 0)
            .try_add(hold::Charge::from_commit(0, resident, 0))
            .map_err(conn::Error::RetainedCharge)?;
        self.try_reserve(u64::from(key.id().into_u32()))
            .map_err(conn::Error::Egress)
    }

    /// The caller retains its admitted source and exclusive outbound borrow
    /// until insertion, so the prepared payload cannot outgrow its byte room
    /// or checked retained DATA resident charge. Wire records carry no such charge.
    pub(super) fn try_reserve(
        &mut self,
        owner: u64,
    ) -> Result<outputs::raw::Entry<'_, 'd>, group::Error<1>> {
        let slot = group::Batch::new(&mut self.records)?.bind([(Index::at::<0>(), owner)])?;
        Ok(outputs::raw::Entry {
            slot,
            bytes: &mut self.bytes,
            resident: &mut self.resident,
        })
    }

    pub(in crate::conn) fn clear<R, I, M>(
        &mut self,
        state: &mut state::State<R>,
        conn: I,
        mode: &mut M,
    ) where
        R: Initial,
        I: Copy,
        M: life::Mode<I, stream::Key>,
    {
        self.records.clear(|payload| {
            let mut retired = None;
            outputs::raw::release::<false, _>(payload, state, M::ENABLED.then_some(&mut retired));
            if let Some(retired) = retired {
                retired.release(mode, conn, cause::Staging::Closed);
            }
        });
        self.bytes = 0;
        self.resident = 0;
    }

    pub(in crate::conn) fn retire<R: Initial, E: event::Evidence>(
        &mut self,
        id: stream::Id,
        state: &mut state::State<R>,
    ) -> Option<E::Retired> {
        let mut drain = drain::Drain::new(
            &mut self.records,
            u64::from(id.into_u32()),
            Index::at::<0>(),
        )?;
        let mut retired = None;
        while let Some(item) = drain.next_entry() {
            let payload = item.remove();
            Taken::new(&mut self.bytes, &mut self.resident, payload.charges()).commit();
            outputs::raw::release::<true, _>(payload, state, E::OBSERVED.then_some(&mut retired));
        }
        retired.and_then(E::project)
    }

    pub(super) fn is_full(&self) -> bool {
        self.records.is_full()
    }

    pub(super) fn bounds(&self) -> (usize, usize) {
        let view = &self.records;
        let used = view.lane_len(Index::at::<0>());
        (used, used + view.available())
    }

    pub(super) fn front(&self) -> Option<&Shared<'d>> {
        self.records.front(Index::at::<0>())
    }

    pub(super) fn bind_front(&mut self) -> Front<'_, 'd> {
        Front {
            slot: self.records.bind_front(Index::at::<0>()),
            bytes: &mut self.bytes,
            resident: &mut self.resident,
        }
    }

    pub(in crate::conn) fn front_prefix(&self, head: Mark) -> Option<usize> {
        self.front().map(|payload| payload.prefix_len(head))
    }
}

impl<'a, 'd> Front<'a, 'd> {
    pub(super) fn get(&self) -> Option<&Shared<'d>> {
        self.slot.as_ref().map(group::Front::get)
    }

    pub(super) fn defer(&mut self) {
        self.slot = None;
    }

    pub(super) fn remove(self) -> Option<Shared<'d>> {
        let payload = self.slot?.remove();
        Taken::new(self.bytes, self.resident, payload.charges()).commit();
        Some(payload)
    }

    pub(super) fn take(
        self,
    ) -> (
        Option<(Shared<'d>, group::Vacancy<'a, Shared<'d>, 1>)>,
        Taken<'a>,
    ) {
        let payload = self.slot.map(group::Front::take);
        let charge = match &payload {
            Some((record, _)) => record.charges(),
            None => (0, 0),
        };
        (payload, Taken::new(self.bytes, self.resident, charge))
    }
}

impl<'a> Taken<'a> {
    fn new(
        bytes: &'a mut usize,
        resident: &'a mut usize,
        (charge, retained): (usize, usize),
    ) -> Self {
        Self {
            bytes,
            resident,
            charge,
            retained,
        }
    }

    /// Releases the immutable charge selected with this ledger's native entry.
    /// The exclusive account borrow survives extraction until commit; restoring
    /// the native vacancy instead leaves the admitted sum unchanged.
    pub(super) fn commit(self) -> &'a usize {
        *self.bytes = self.bytes.wrapping_sub(self.charge);
        *self.resident = self.resident.wrapping_sub(self.retained);
        self.bytes
    }
}

/// Fixed metadata; payload and its lifetime owner stay external.
const _: () = {
    assert!(size_of::<Inline>() == INLINE_PREFIX + 1);
    assert!(align_of::<Inline>() == 1);
};
const _: () = {
    assert!(size_of::<Shared<'_>>() >= size_of::<DataSlot<'_>>());
    assert!(size_of::<Shared<'_>>() >= size_of::<WireSlot<'_>>());
    assert!(align_of::<Shared<'_>>() >= align_of::<DataSlot<'_>>());
    assert!(align_of::<Shared<'_>>() >= align_of::<WireSlot<'_>>());
    assert!(size_of::<Ledger<'_>>() == size_of::<(group::Ledger<Shared<'_>, 1>, usize, usize)>());
    assert!(
        size_of::<Front<'_, '_>>()
            == size_of::<(
                Option<group::Front<'_, Shared<'_>, 1>>,
                &mut usize,
                &mut usize,
            )>()
    );
    assert!(size_of::<Taken<'_>>() == 4 * size_of::<usize>());
    assert!(size_of::<Option<Shared<'_>>>() == size_of::<Shared<'_>>());
};
