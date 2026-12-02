use crate::{conn::event, flow, frame, stream};
use dope::core::io::transfer;
use o3::{
    alloc,
    buffer::{Residency, hold, segments},
    depot::{
        array::Index,
        queue::{
            group,
            group::capacity,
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
        body: segments::raw::Data<'d, (), core::convert::Infallible>,
    } = 1,
    Wire {
        stream: stream::Key,
        mark: Mark,
        body: segments::raw::Data<'d, (), core::convert::Infallible>,
    } = 2,
}

#[repr(C)]
pub(super) struct DataSlot<'d> {
    pub(super) tag: u8,
    pub(super) data: Data,
    pub(super) body: segments::raw::Data<'d, (), core::convert::Infallible>,
}

#[repr(C)]
pub(super) struct WireSlot<'d> {
    pub(super) tag: u8,
    pub(super) stream: stream::Key,
    pub(super) mark: Mark,
    pub(super) body: segments::raw::Data<'d, (), core::convert::Infallible>,
}

pub(super) enum Kind {
    Data(Data),
    Wire { stream: stream::Key, mark: Mark },
}

pub(in crate::conn) struct Data {
    pub(in crate::conn) credit: flow::Reserved,
    mark: Mark,
    pub(super) header: [u8; frame::HEADER_LEN],
    pub(super) inline: Inline,
}

pub(super) type Vacancy<'a, 'd> = group::Vacancy<'a, Shared<'d>, 1>;
pub(super) type Restorable<'a, 'd, T = Shared<'d>> = (T, Vacancy<'a, 'd>);

pub(crate) struct Ledger<'d> {
    records: group::Ledger<Shared<'d>, 1>,
    bytes: usize,
    resident: usize,
}

/// One admitted destination and the byte account of that exact ledger.
pub(in crate::conn) struct Entry<'a, 'd> {
    slot: group::raw::Entry<'a, Shared<'d>, 1>,
    bytes: &'a mut usize,
    resident: &'a mut usize,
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

pub(crate) enum Write<'d> {
    Buffered {
        written: usize,
        accepted: Option<flow::Reserved>,
    },
    Split {
        prefix_len: usize,
        credit: flow::Reserved,
        body: segments::raw::Data<'d, (), core::convert::Infallible>,
    },
    Owned {
        stream: stream::Key,
        prefix_len: usize,
        body: segments::raw::Data<'d, (), core::convert::Infallible>,
    },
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
            Self::Prefix(data) | Self::Data { data, .. } => match &data.inline {
                Inline::Empty(_) => transfer::Len::fixed::<{ frame::HEADER_LEN }>(),
                Inline::One(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + 1 }>(),
                Inline::Two(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + 2 }>(),
                Inline::Three(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + 3 }>(),
                Inline::Four(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + 4 }>(),
                Inline::Five(_) => transfer::Len::fixed::<{ frame::HEADER_LEN + INLINE_PREFIX }>(),
            },
            Self::Wire { .. } => transfer::Len::ZERO,
        }
    }

    pub(super) fn body_len(&self) -> usize {
        self.body().map_or(0, |body| body.len().get())
    }

    pub(in crate::conn) fn data_len(&self) -> usize {
        self.head_len().into_raw() + self.body_len()
    }

    fn resident(&self) -> usize {
        match self {
            Self::Data { body, .. } => body.resident(),
            Self::Prefix(_) | Self::Wire { .. } => 0,
        }
    }

    pub(super) const fn prefix_len(&self, head: Mark) -> usize {
        match self {
            Self::Prefix(data) | Self::Data { data, .. } => data.mark.distance(head),
            Self::Wire { mark, .. } => mark.distance(head),
        }
    }

    pub(super) fn body(&self) -> Option<&segments::raw::Data<'d, (), core::convert::Infallible>> {
        match self {
            Self::Prefix(_) => None,
            Self::Data { body, .. } | Self::Wire { body, .. } => Some(body),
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

    pub(in crate::conn) fn check_charge(&self, added: usize) -> Result<(), hold::Overflow> {
        hold::Charge::from_commit(0, self.resident, 0)
            .try_add(hold::Charge::from_commit(0, added, 0))
            .map(|_| ())
    }

    /// The caller retains its admitted source and exclusive outbound borrow
    /// until insertion, so the prepared payload cannot outgrow its byte room
    /// or checked retained DATA resident charge. Wire records carry no such charge.
    pub(in crate::conn) fn try_reserve(
        &mut self,
        owner: u64,
    ) -> Result<Entry<'_, 'd>, group::Error<1>> {
        let slot = group::Batch::new(&mut self.records)?.bind([(Index::at::<0>(), owner)])?;
        Ok(Entry {
            slot,
            bytes: &mut self.bytes,
            resident: &mut self.resident,
        })
    }

    pub(in crate::conn) fn clear<R, I, M>(
        &mut self,
        state: &mut crate::conn::machine::ops::state::State<R>,
        connection: I,
        mode: &mut M,
    ) where
        R: crate::Role,
        I: Copy,
        M: sark_core::life::Mode<I, stream::Key>,
    {
        self.records.clear(|payload| {
            let mut payload = payload.into_uninit();
            let pointer = payload.get_mut().as_mut_ptr();
            let (stream, charge) = unsafe {
                match &mut *pointer {
                    Shared::Wire { body, .. } => {
                        std::ptr::drop_in_place(body);
                        return;
                    }
                    Shared::Prefix(data) => {
                        let credit = std::ptr::addr_of!(data.credit).read();
                        let stream = credit.stream();
                        state.cancel_flow(credit);
                        (stream, hold::Charge::default())
                    }
                    Shared::Data { data, body } => {
                        let charge = if M::ENABLED {
                            body.charge()
                        } else {
                            hold::Charge::default()
                        };
                        std::ptr::drop_in_place(body);
                        let credit = std::ptr::addr_of!(data.credit).read();
                        let stream = credit.stream();
                        state.cancel_flow(credit);
                        (stream, charge)
                    }
                }
            };
            sark_core::life::owners::Projection::new(mode).apply(sark_http::owner::Effect::new(
                sark_core::life::exchange::Id::new(connection, stream),
                charge,
                sark_http::owner::Change::StagingReleased(sark_http::owner::cause::Staging::Closed),
            ));
        });
        self.bytes = 0;
        self.resident = 0;
    }

    pub(in crate::conn) fn retire<R: crate::Role, E: event::Evidence>(
        &mut self,
        id: stream::Id,
        state: &mut crate::conn::machine::ops::state::State<R>,
    ) -> Option<E::Retired> {
        let bytes = &mut self.bytes;
        let resident = &mut self.resident;
        let mut retired: Option<event::Retirement> = None;
        if let Some(mut drain) = group::drain::Drain::new(
            &mut self.records,
            u64::from(id.into_u32()),
            Index::at::<0>(),
        ) {
            while let Some(item) = drain.next_entry() {
                let payload = item.remove();
                let charge = payload.data_len();
                let retained = payload.resident();
                Taken {
                    bytes: &mut *bytes,
                    resident: &mut *resident,
                    charge,
                    retained,
                }
                .commit();
                let mut payload = payload.into_uninit();
                let pointer = payload.get_mut().as_mut_ptr();
                unsafe {
                    match &mut *pointer {
                        Shared::Wire { body, .. } => {
                            std::ptr::drop_in_place(body);
                        }
                        Shared::Prefix(data) => {
                            let credit = std::ptr::addr_of!(data.credit).read();
                            if E::OBSERVED {
                                let charge = match &retired {
                                    Some(event::Retirement { charge, .. }) => *charge,
                                    None => hold::Charge::default(),
                                };
                                retired = Some(event::Retirement {
                                    stream_id: credit.stream(),
                                    charge,
                                });
                            }
                            state.cancel_flow(credit);
                        }
                        Shared::Data { data, body } => {
                            let credit = std::ptr::addr_of!(data.credit).read();
                            if E::OBSERVED {
                                let released = body.charge();
                                let charge = match &retired {
                                    Some(event::Retirement { charge: total, .. }) => {
                                        hold::Charge::from_commit(
                                            total
                                                .logical_bytes
                                                .wrapping_add(released.logical_bytes),
                                            total
                                                .resident_bytes
                                                .wrapping_add(released.resident_bytes),
                                            total.owners.wrapping_add(released.owners),
                                        )
                                    }
                                    None => released,
                                };
                                retired = Some(event::Retirement {
                                    stream_id: credit.stream(),
                                    charge,
                                });
                            }
                            state.cancel_flow(credit);
                            std::ptr::drop_in_place(body);
                        }
                    }
                }
            }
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

impl<'d> Entry<'_, 'd> {
    /// # Safety
    /// Publish this vacant DATA field only after it has been initialized.
    pub(in crate::conn) unsafe fn body(
        &mut self,
    ) -> &mut core::mem::MaybeUninit<segments::raw::Data<'d, (), core::convert::Infallible>> {
        let value = unsafe { self.slot.value_ptr(0) }.cast::<DataSlot<'d>>();
        unsafe {
            &mut *core::ptr::addr_of_mut!((*value.as_ptr()).body)
                .cast::<core::mem::MaybeUninit<segments::raw::Data<'d, (), core::convert::Infallible>>>()
        }
    }

    /// # Safety
    /// Publish this vacant wire field only after it has been initialized.
    pub(super) unsafe fn wire_body(
        &mut self,
    ) -> &mut core::mem::MaybeUninit<segments::raw::Data<'d, (), core::convert::Infallible>> {
        let value = unsafe { self.slot.value_ptr(0) }.cast::<WireSlot<'d>>();
        unsafe {
            &mut *core::ptr::addr_of_mut!((*value.as_ptr()).body)
                .cast::<core::mem::MaybeUninit<segments::raw::Data<'d, (), core::convert::Infallible>>>()
        }
    }

    /// # Safety
    /// The positive body and its exact charges are admitted in this reservation.
    pub(in crate::conn) unsafe fn publish_data(
        mut self,
        mark: Mark,
        header: [u8; frame::HEADER_LEN],
        inline: Inline,
        credit: flow::Reserved,
        body_len: core::num::NonZero<usize>,
        resident: usize,
    ) {
        *self.bytes += frame::HEADER_LEN + inline.as_slice().len() + body_len.get();
        *self.resident += resident;
        let value = unsafe { self.slot.value_ptr(0) }.cast::<DataSlot<'d>>();
        unsafe {
            core::ptr::addr_of_mut!((*value.as_ptr()).data).write(Data {
                credit,
                mark,
                header,
                inline,
            });
            core::ptr::addr_of_mut!((*value.as_ptr()).tag).write(1);
            self.slot.assume_init();
        }
    }

    /// # Safety
    /// The original byte admission covers this frame and its inline prefix.
    pub(in crate::conn) unsafe fn publish_prefix(
        mut self,
        mark: Mark,
        header: [u8; frame::HEADER_LEN],
        inline: Inline,
        credit: flow::Reserved,
    ) {
        *self.bytes += frame::HEADER_LEN + inline.as_slice().len();
        let value = unsafe { self.slot.value_ptr(0) }.cast::<DataSlot<'d>>();
        unsafe {
            core::ptr::addr_of_mut!((*value.as_ptr()).data).write(Data {
                credit,
                mark,
                header,
                inline,
            });
            core::ptr::addr_of_mut!((*value.as_ptr()).tag).write(0);
            self.slot.assume_init();
        }
    }

    /// # Safety
    /// The positive wire field and its exact extent are admitted.
    pub(super) unsafe fn publish_wire(
        mut self,
        stream: stream::Key,
        mark: Mark,
        body_len: core::num::NonZero<usize>,
    ) {
        *self.bytes += body_len.get();
        let value = unsafe { self.slot.value_ptr(0) }.cast::<WireSlot<'d>>();
        unsafe {
            core::ptr::addr_of_mut!((*value.as_ptr()).stream).write(stream);
            core::ptr::addr_of_mut!((*value.as_ptr()).mark).write(mark);
            core::ptr::addr_of_mut!((*value.as_ptr()).tag).write(2);
            self.slot.assume_init();
        }
    }
}

impl<'a, 'd> Front<'a, 'd> {
    pub(super) fn get(&self) -> Option<&Shared<'d>> {
        self.slot.as_ref().map(group::Front::get)
    }

    pub(super) fn defer(&mut self) {
        self.slot = None;
    }

    pub(super) fn remove(self) -> (Option<Shared<'d>>, &'a usize) {
        let payload = match self.slot {
            Some(slot) => Some(slot.remove()),
            None => None,
        };
        if let Some(payload) = &payload {
            Taken {
                bytes: &mut *self.bytes,
                resident: &mut *self.resident,
                charge: payload.data_len(),
                retained: payload.resident(),
            }
            .commit();
        }
        (payload, self.bytes)
    }

    pub(super) fn take(self) -> (Option<Restorable<'a, 'd>>, Taken<'a>) {
        let payload = self.slot.map(group::Front::take);
        let charge = payload
            .as_ref()
            .map_or(0, |(payload, _)| payload.data_len());
        let retained = payload
            .as_ref()
            .map_or(0, |(payload, _)| payload.resident());
        (
            payload,
            Taken {
                bytes: self.bytes,
                resident: self.resident,
                charge,
                retained,
            },
        )
    }
}

impl<'a> Taken<'a> {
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
    assert!(core::mem::size_of::<Inline>() == INLINE_PREFIX + 1);
    assert!(core::mem::align_of::<Inline>() == 1);
};
const _: () = {
    use core::mem::size_of;
    type Payload = Shared<'static>;

    assert!(size_of::<Payload>() >= size_of::<DataSlot<'static>>());
    assert!(size_of::<Payload>() >= size_of::<WireSlot<'static>>());
    assert!(core::mem::align_of::<Payload>() >= core::mem::align_of::<DataSlot<'static>>());
    assert!(core::mem::align_of::<Payload>() >= core::mem::align_of::<WireSlot<'static>>());

    assert!(size_of::<Ledger<'static>>() == size_of::<(group::Ledger<Payload, 1>, usize, usize)>());
    assert!(
        size_of::<Entry<'static, 'static>>()
            == size_of::<(group::raw::Entry<'static, Payload, 1>, &mut usize, &mut usize)>()
    );
    assert!(
        size_of::<Front<'static, 'static>>()
            == size_of::<(
                Option<group::Front<'static, Payload, 1>>,
                &mut usize,
                &mut usize,
            )>()
    );
    assert!(size_of::<Taken<'static>>() == 4 * size_of::<usize>());
    assert!(size_of::<Option<Payload>>() == size_of::<Payload>());
};
