use crate::block::Initial;
use core::{
    mem::{MaybeUninit, align_of, size_of},
    num::NonZero,
};
use sark_core::{life, route::fault::Overflow};
use sark_http::owner::cause;

use crate::{
    conn::{self, event, machine::ops::state, outputs::Payload},
    flow, frame, stream,
};
use o3::{
    alloc,
    buffer::{bytes::bounded::Value, hold, storage::inline},
    depot::{
        array::Index,
        queue::{
            group,
            group::{capacity, drain},
        },
    },
    mem::slot::Occupied,
};

/// gRPC's fixed message prefix is the only copied prefix on the retained DATA
/// path. Keeping this exact avoids inflating every staged record.
pub(crate) const INLINE_PREFIX: usize = 5;

const LANE: Index<1> = Index::at::<0>();

#[repr(transparent)]
#[derive(Clone, Copy)]
pub(in crate::conn) struct Mark(usize);

#[repr(u8)]
pub(in crate::conn) enum Shared<'d> {
    Prefix(Data) = 0,
    Data {
        data: Data,
        body: Payload<'d>,
    } = 1,
    Wire {
        stream: crate::Key,
        mark: Mark,
        body: Payload<'d>,
    } = 2,
}

pub(super) enum Kind {
    Data(Data),
    Wire { stream: crate::Key, mark: Mark },
}

pub(in crate::conn) struct Data {
    pub(in crate::conn) credit: flow::Reserved,
    pub(super) mark: Mark,
    pub(super) header: Frame,
    pub(super) resident: usize,
}

pub(crate) struct Ledger<'d> {
    records: group::Ledger<Shared<'d>, 1>,
    pub(super) bytes: usize,
    resident: usize,
    logical: usize,
    owners: usize,
}

/// The selected native head and its ledger remain borrowed together.
pub(super) struct Front<'a, 'd> {
    pub(super) slot: Option<group::Front<'a, Shared<'d>, 1>>,
    pub(super) bytes: &'a mut usize,
    pub(super) resident: &'a mut usize,
    logical: &'a mut usize,
    owners: &'a mut usize,
}

/// The exact charge extracted from a native head, awaiting commit or restore.
pub(super) struct Taken<'a> {
    pub(super) bytes: &'a mut usize,
    pub(super) resident: &'a mut usize,
    logical: &'a mut usize,
    owners: &'a mut usize,
    pub(super) charge: usize,
    pub(super) retained: usize,
    stage: (usize, usize),
}

fn unstage(logical: &mut usize, owners: &mut usize, stage: (usize, usize)) {
    *logical = logical.wrapping_sub(stage.0);
    *owners = owners.wrapping_sub(stage.1);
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

impl Shared<'_> {
    fn charges(&self) -> (usize, usize) {
        match self {
            Self::Prefix(data) | Self::Data { data, .. } => {
                (frame::HEADER_LEN + data.credit.amount(), data.resident)
            }
            Self::Wire { body, .. } => (body.len().get(), 0),
        }
    }

    fn stage(&self) -> hold::Charge {
        match self {
            Self::Data { body, .. } => *body.write_charge(&mut MaybeUninit::uninit()),
            Self::Wire { .. } | Self::Prefix(_) => hold::Charge::default(),
        }
    }

    fn release(
        payload: Occupied<'_, Self>,
        observed: Option<(&mut Option<event::Retirement>, hold::Charge)>,
    ) -> Option<flow::Reserved> {
        let credit = match payload.into_inner() {
            Self::Prefix(Data { credit, .. })
            | Self::Data {
                data: Data { credit, .. },
                ..
            } => credit,
            Self::Wire { .. } => return None,
        };
        if let Some((retired, charge)) = observed {
            match retired {
                Some(previous) => {
                    previous.stream_id = credit.stream();
                    let total = &mut previous.charge;
                    total.logical = total.logical.wrapping_add(charge.logical);
                    total.resident = total.resident.wrapping_add(charge.resident);
                    total.owners = total.owners.wrapping_add(charge.owners);
                }
                None => {
                    *retired = Some(event::Retirement {
                        stream_id: credit.stream(),
                        charge,
                    })
                }
            }
        }
        Some(credit)
    }

    pub(super) const fn prefix(&self, head: Mark) -> (usize, Option<&Data>) {
        match self {
            Self::Prefix(data) | Self::Data { data, .. } => (data.mark.distance(head), Some(data)),
            Self::Wire { mark, .. } => (mark.distance(head), None),
        }
    }
}

impl<'d> Ledger<'d> {
    pub(crate) const MAX_MATERIALIZED_TAIL: usize =
        group::Ledger::<Shared<'d>, 1>::record_bytes() - size_of::<usize>();

    pub(super) fn try_new(capacity: capacity::Count<1>) -> Result<Self, alloc::Error> {
        Ok(Self {
            records: group::Ledger::try_new(capacity)?,
            bytes: 0,
            resident: 0,
            logical: 0,
            owners: 0,
        })
    }

    pub(super) const fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn unstage(&mut self, charge: hold::Charge) {
        unstage(
            &mut self.logical,
            &mut self.owners,
            (charge.logical, charge.owners),
        );
    }

    pub(in crate::conn) fn staged(&self) -> hold::Charge {
        hold::Charge::from_commit(self.logical, self.resident, self.owners)
    }

    pub(in crate::conn) fn reserve_data(
        &mut self,
        key: crate::Key,
        resident: usize,
    ) -> Result<Entry<'_, 'd>, conn::Error> {
        Overflow::try_add(
            hold::Charge::from_commit(0, self.resident, 0),
            hold::Charge::from_commit(0, resident, 0),
        )
        .map_err(conn::Error::RetainedCharge)?;
        self.try_reserve(u64::from(key.id().into_u32()))
            .map_err(conn::Error::Egress)
    }

    /// The caller retains its admitted source and exclusive outbound borrow
    /// until insertion, so the prepared payload cannot outgrow its byte room
    /// or checked retained DATA resident charge. Wire records carry no such charge.
    pub(super) fn try_reserve(&mut self, owner: u64) -> Result<Entry<'_, 'd>, group::Error<1>> {
        let slot = group::Batch::new(&mut self.records)?.bind([(LANE, owner)])?;
        Ok(Entry {
            slot,
            bytes: &mut self.bytes,
            resident: &mut self.resident,
            logical: &mut self.logical,
            owners: &mut self.owners,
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
        M: life::Mode<I, crate::Key>,
    {
        let mut records = drain::Clear::new(&mut self.records);
        while let Some(payload) = records.next_entry() {
            let mut retired = None;
            let observed = if M::ENABLED {
                Some((&mut retired, payload.stage()))
            } else {
                None
            };
            if let Some(credit) = Shared::release(payload, observed) {
                state.cancel_flow(credit);
            }
            if let Some(retired) = retired {
                retired.release(mode, conn, cause::Staging::Closed);
            }
        }
        self.bytes = 0;
        self.resident = 0;
        self.logical = 0;
        self.owners = 0;
    }

    pub(super) fn retire<E: event::Evidence>(
        &mut self,
        id: stream::Id,
        flow: &mut state::Flow,
        output: &mut Option<E::Retired>,
    ) {
        let Some(mut drain) = drain::Drain::new(&mut self.records, u64::from(id.into_u32()), LANE)
        else {
            return;
        };
        let mut retired = None;
        while let Some(item) = drain.next_entry() {
            let payload = item.remove();
            let stage = payload.stage();
            Taken::new(
                &mut self.bytes,
                &mut self.resident,
                &mut self.logical,
                &mut self.owners,
                payload.charges(),
                stage,
            )
            .commit();
            let observed = E::OBSERVED.then_some((&mut retired, stage));
            if let Some(credit) = Shared::release(payload, observed) {
                flow.cancel(credit, None);
            }
        }
        if let Some(write) = retired {
            *output = E::project(write);
        }
    }

    pub(super) fn at_limit(&self) -> Option<usize> {
        self.records.is_full().then(|| self.records.lane_len(LANE))
    }

    pub(super) fn front(&self) -> Option<&Shared<'d>> {
        self.records.front(LANE)
    }

    pub(super) fn bind_front(&mut self) -> Front<'_, 'd> {
        Front {
            slot: self.records.bind_front(LANE),
            bytes: &mut self.bytes,
            resident: &mut self.resident,
            logical: &mut self.logical,
            owners: &mut self.owners,
        }
    }

    pub(in crate::conn) fn front_prefix(&self, head: Mark) -> Option<usize> {
        self.front().map(|payload| payload.prefix(head).0)
    }
}

impl<'a, 'd> Front<'a, 'd> {
    pub(super) fn get(&self) -> Option<&Shared<'d>> {
        self.slot.as_ref().map(group::Front::get)
    }

    pub(super) fn defer(&mut self) {
        self.slot = None;
    }

    pub(super) fn take<const EARLY: bool>(
        self,
    ) -> (
        Option<(Shared<'d>, group::Vacancy<'a, Shared<'d>, 1>)>,
        Taken<'a>,
    ) {
        let payload = self.slot.map(group::Front::take);
        let (charge, stage) = match &payload {
            Some((record, _)) => {
                let stage = if EARLY {
                    record.stage()
                } else {
                    hold::Charge::default()
                };
                (record.charges(), stage)
            }
            None => ((0, 0), hold::Charge::default()),
        };
        (
            payload,
            Taken::new(
                self.bytes,
                self.resident,
                self.logical,
                self.owners,
                charge,
                stage,
            ),
        )
    }
}

impl<'a> Taken<'a> {
    pub(super) fn new(
        bytes: &'a mut usize,
        resident: &'a mut usize,
        logical: &'a mut usize,
        owners: &'a mut usize,
        (charge, retained): (usize, usize),
        stage: hold::Charge,
    ) -> Self {
        Self {
            bytes,
            resident,
            logical,
            owners,
            charge,
            retained,
            stage: (stage.logical, stage.owners),
        }
    }

    /// Releases the immutable charge selected with this ledger's native entry.
    /// The exclusive account borrow survives extraction until commit; restoring
    /// the native vacancy instead leaves the admitted sum unchanged.
    pub(super) fn commit(self) -> &'a usize {
        *self.bytes = self.bytes.wrapping_sub(self.charge);
        *self.resident = self.resident.wrapping_sub(self.retained);
        unstage(self.logical, self.owners, self.stage);
        self.bytes
    }
}

const _: () = {
    assert!(frame::HEADER_LEN + INLINE_PREFIX <= u8::MAX as usize);
    assert!(size_of::<Frame>() == frame::HEADER_LEN + INLINE_PREFIX + 1);
    assert!(align_of::<Frame>() == 1);
};
const _: () = {
    assert!(
        size_of::<Ledger<'_>>()
            == size_of::<(group::Ledger<Shared<'_>, 1>, usize, usize, usize, usize)>()
    );
    assert!(
        size_of::<Front<'_, '_>>()
            == size_of::<(
                Option<group::Front<'_, Shared<'_>, 1>>,
                &mut usize,
                &mut usize,
                &mut usize,
                &mut usize,
            )>()
    );
    assert!(size_of::<Taken<'_>>() == size_of::<[usize; 8]>());
    assert!(size_of::<Option<Shared<'_>>>() == size_of::<Shared<'_>>());
};

type Frame = inline::Prefix<{ frame::HEADER_LEN + INLINE_PREFIX }>;

/// One admitted destination and the byte account of that exact ledger.
pub(in crate::conn) struct Entry<'a, 'd> {
    slot: group::Entry<'a, Shared<'d>, 1>,
    bytes: &'a mut usize,
    resident: &'a mut usize,
    logical: &'a mut usize,
    owners: &'a mut usize,
}

impl<'d> Entry<'_, 'd> {
    pub(in crate::conn) fn prefix(
        self,
        mark: Mark,
        header: [u8; frame::HEADER_LEN],
        inline: Value<&[u8], { INLINE_PREFIX }>,
        credit: flow::Reserved,
    ) {
        *self.bytes += frame::HEADER_LEN + credit.amount();
        self.slot.insert(
            [Shared::Prefix(Data {
                credit,
                mark,
                header: Frame::from_parts(header, inline),
                resident: 0,
            })],
            [[]],
        );
    }

    pub(in crate::conn) fn data(
        self,
        mark: Mark,
        header: [u8; frame::HEADER_LEN],
        inline: Value<&[u8], { INLINE_PREFIX }>,
        resident: usize,
        body: Payload<'d>,
        credit: flow::Reserved,
    ) {
        let charge = *body.write_charge(&mut MaybeUninit::uninit());
        *self.resident += resident;
        *self.bytes += frame::HEADER_LEN + credit.amount();
        *self.logical += charge.logical;
        *self.owners += charge.owners;
        self.slot.insert(
            [Shared::Data {
                data: Data {
                    credit,
                    mark,
                    header: Frame::from_parts(header, inline),
                    resident,
                },
                body,
            }],
            [[]],
        );
    }

    pub(super) fn wire(
        self,
        stream: crate::Key,
        mark: Mark,
        len: NonZero<usize>,
        body: Payload<'d>,
    ) {
        *self.bytes += len.get();
        self.slot
            .insert([Shared::Wire { stream, mark, body }], [[]]);
    }
}

const _: () = {
    assert!(
        size_of::<Entry<'_, '_>>()
            == size_of::<(
                group::Entry<'_, Shared<'_>, 1>,
                &mut usize,
                &mut usize,
                &mut usize,
                &mut usize,
            )>()
    );
};
