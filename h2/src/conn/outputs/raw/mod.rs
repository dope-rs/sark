use core::{
    mem::{MaybeUninit, size_of},
    num::NonZero,
    ops::ControlFlow,
    ptr, slice,
};
use dope::{
    core::{
        driver::{self, route::Identity},
        io::transfer,
    },
    manifold::network::{
        conn::egress,
        listener::conn::{self, write::End},
        wire,
    },
    net::link::egress::{Geometry, Resident, data, load},
};
use o3::{
    buffer::{
        bytes,
        hold,
        resident::bound::Bound,
    },
    depot::queue::group,
    mem::{
        self,
        slot::Occupied,
    },
};
use sark_core::{
    life::{exchange, owners},
    manifold::client::io,
};
use sark_http::owner::{self, cause};

use crate::{
    block::Plan,
    conn::{
        event,
        machine::Protocol,
        outputs::{
            self, Payload,
            payloads::{self, Data, Mark, Shared},
            transfer::{Carried, Gathered, gather},
        },
    },
    flow,
    frame,
    server::{
        runtime::output::{Failure, Progress},
        task::Transport,
    },
    stream,
};

mod prefix;
pub(super) use prefix::Prefix;

#[repr(C)]
pub(super) struct Frame {
    bytes: [MaybeUninit<u8>; frame::HEADER_LEN + payloads::INLINE_PREFIX],
    len: u8,
}

impl AsRef<[u8]> for Frame {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: publish_data initializes exactly this prefix before publishing the record.
        unsafe { slice::from_raw_parts(self.bytes.as_ptr().cast(), usize::from(self.len)) }
    }
}

/// One admitted destination and the byte account of that exact ledger.
pub(in crate::conn) struct Entry<'a, 'd> {
    pub(super) slot: group::Entry<'a, Shared<'d>, 1>,
    pub(super) bytes: &'a mut usize,
    pub(super) resident: &'a mut usize,
}

impl Frame {
    fn new(
        header: [u8; frame::HEADER_LEN],
        inline: bytes::Prefix<'_, { payloads::INLINE_PREFIX }>,
    ) -> Self {
        let inline = inline.as_slice();
        let mut bytes = [MaybeUninit::uninit(); frame::HEADER_LEN + payloads::INLINE_PREFIX];
        let (fixed, rest) = bytes.split_at_mut(frame::HEADER_LEN);
        fixed.write_copy_of_slice(&header);
        unsafe {
            ptr::copy_nonoverlapping(inline.as_ptr(), rest.as_mut_ptr().cast(), inline.len());
        }
        Self {
            bytes,
            len: (frame::HEADER_LEN + inline.len()) as u8,
        }
    }
}

impl<'d> Entry<'_, 'd> {
    pub(in crate::conn) fn prefix(
        self,
        mark: Mark,
        header: [u8; frame::HEADER_LEN],
        inline: bytes::Prefix<'_, { payloads::INLINE_PREFIX }>,
        credit: flow::Reserved,
    ) {
        *self.bytes += frame::HEADER_LEN + credit.amount();
        self.slot.insert(
            [Shared::Prefix(Data {
                credit,
                mark,
                header: Frame::new(header, inline),
                resident: 0,
            })],
            [[]],
        );
    }

    pub(in crate::conn) fn data(
        self,
        mark: Mark,
        header: [u8; frame::HEADER_LEN],
        inline: bytes::Prefix<'_, { payloads::INLINE_PREFIX }>,
        resident: usize,
        body: Payload<'d>,
        credit: flow::Reserved,
    ) {
        *self.resident += resident;
        *self.bytes += frame::HEADER_LEN + credit.amount();
        self.slot.insert(
            [Shared::Data {
                data: Data {
                    credit,
                    mark,
                    header: Frame::new(header, inline),
                    resident,
                },
                body,
            }],
            [[]],
        );
    }

    pub(super) fn wire(
        self,
        stream: stream::Key,
        mark: Mark,
        len: NonZero<usize>,
        body: Payload<'d>,
    ) {
        *self.bytes += len.get();
        self.slot
            .insert([Shared::Wire { stream, mark, body }], [[]]);
    }
}

pub(super) fn release(
    payload: Occupied<'_, Shared<'_>>,
    observed: Option<&mut Option<event::Retirement>>,
) -> Option<flow::Reserved> {
    let mut slot = payload.into_uninit();
    // SAFETY: removal transfers the live record to this sole destructor. Only
    // its active body and affine credit need to be consumed.
    let (data, body) = match unsafe { slot.get_mut().assume_init_mut() } {
        Shared::Wire { body, .. } => {
            unsafe { ptr::drop_in_place(body) };
            return None;
        }
        Shared::Prefix(data) => (data, None),
        Shared::Data { data, body } => (data, Some(body)),
    };
    let credit = unsafe { ptr::addr_of!(data.credit).read() };
    if let Some(retired) = observed {
        let charge = match body.as_deref() {
            Some(body) => *body.write_charge(&mut MaybeUninit::uninit()),
            None => hold::Charge::default(),
        };
        match retired {
            Some(previous) => {
                previous.stream_id = credit.stream();
                let total = &mut previous.charge;
                total.logical_bytes = total.logical_bytes.wrapping_add(charge.logical_bytes);
                total.resident_bytes = total.resident_bytes.wrapping_add(charge.resident_bytes);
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
    if let Some(body) = body {
        unsafe { ptr::drop_in_place(body) };
    }
    Some(credit)
}

pub(super) fn send<'d, ID: Identity, W, B, G, M>(
    protocol: &mut Protocol<'d, Plan>,
    conn: &mut outputs::Writer<'_, '_, 'd, ID, W, B, M::Tag, G>,
    driver: &mut driver::Local<'d>,
    owner: conn::Id<'d, ID>,
    close: bool,
    mode: &mut M,
    progress: &mut Progress,
) -> Result<ControlFlow<()>, Failure>
where
    W: wire::Spec + 'd,
    B: data::raw::Payload<'d>,
    outputs::Payload<'d>: mem::raw::Convert<B>,
    G: Bound,
    M: Transport<'d, ID>,
{
    use conn::write::{error::Admission, raw::Staged, raw::Turn};

    let mut backing = MaybeUninit::uninit();
    let mut native = match Turn::try_admit::<false>(conn, driver, &mut backing) {
        Ok(native) => native,
        Err(Admission::Deferred(_) | Admission::Closed) => return Ok(ControlFlow::Break(())),
        Err(Admission::Rejected(cause)) => return Err(Failure::Capacity(cause)),
    };
    let mut header = native.get_mut().header();
    let staged = loop {
        match gather(
            &mut protocol.egress.outbound,
            &mut protocol.state,
            &mut header,
        ) {
            Ok(Gathered::Joined(joined)) => {
                if M::ENABLED && joined.resident.is_some() {
                    let charge = *joined.body.write_charge(&mut MaybeUninit::uninit());
                    owners::Projection::new(&mut *mode).apply(owner::Effect::new(
                        exchange::Id::new(owner, joined.stream),
                        charge,
                        owner::Change::StagingReleased(cause::Staging::Buffered),
                    ));
                }
            }
            Ok(Gathered::Drained) => break Ok(None),
            Ok(Gathered::Carried(carried)) => break Ok(Some(carried)),
            Err(cause) => break Err(Failure::Input(io::Error::Capacity(cause))),
        }
    };
    let prefix = transfer::Len::prefix(header.len(), transfer::Len::MAX);
    let staged = staged?;
    let end = if close && protocol.egress.outbound.len() == 0 {
        End::Close
    } else {
        End::Open
    };
    let Some(Carried {
        stream,
        body,
        resident,
    }) = staged
    else {
        if prefix.nonzero().is_none() {
            drop(Turn::finish(native, End::Open));
            return Ok(ControlFlow::Break(()));
        }
        *progress = Progress::Committed;
        drop(Turn::finish(native, end));
        return Ok(ControlFlow::Continue(()));
    };
    *progress = Progress::Committed;
    let wire = transfer::NonZero::try_from(body.len())
        .map_err(|cause| Failure::Input(io::Error::Body(load::Error::Transfer(cause))))?;
    let held = match resident {
        Some(resident) => Resident::try_from(resident),
        None => Resident::try_from(data::raw::Payload::retained(&body)),
    }
    .map_err(|cause| Failure::Input(io::Error::Body(load::Error::Resident(cause))))?;
    let total = wire
        .checked_add(prefix)
        .map_err(|cause| Failure::Input(io::Error::Overflow(cause)))?;
    let observe = M::ENABLED && resident.is_some();
    let charge = if observe {
        *body.write_charge(&mut MaybeUninit::uninit())
    } else {
        hold::Charge::default()
    };
    let native = Turn::stage(native, body);
    // SAFETY: both extents were admitted on this same body and the written prefix.
    let result = unsafe {
        Staged::try_commit(native, Geometry::new(wire, held), total, stream.into(), end)
    };
    if observe {
        let change = match result {
            Ok(()) => owner::Change::Handoff,
            Err(_) => owner::Change::StagingReleased(cause::Staging::Closed),
        };
        owners::Projection::new(mode).apply(owner::Effect::new(
            exchange::Id::new(owner, stream),
            charge,
            change,
        ));
    }
    match result {
        Ok(()) => Ok(ControlFlow::Continue(())),
        Err(egress::Failure::Mismatch(cause)) => Err(Failure::Mismatch(cause)),
        Err(cause) => {
            conn.reject(conn::Failure::Write(cause));
            Ok(ControlFlow::Break(()))
        }
    }
}

const _: () = {
    assert!(
        size_of::<Entry<'_, '_>>()
            == size_of::<(group::Entry<'_, Shared<'_>, 1>, &mut usize, &mut usize)>()
    );
};
