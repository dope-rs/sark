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
        conn::egress::{self, exec},
        listener::conn::{self, write},
        wire,
    },
    net::link::egress::{Geometry, Resident, data, load},
};
use o3::{
    buffer::{
        self,
        bytes::{self, window::reserve},
        hold,
        resident::bound::Bound,
        write::Init as _,
    },
    depot::queue::group,
    mem::{self, slot::Occupied},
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
        machine::{Protocol, ops::state},
        outputs::{
            self, Payload, limits,
            payloads::{self, Data, DataSlot, Mark, Shared, WireSlot},
            transfer::{Selected, Tail},
        },
    },
    flow, frame,
    server::{
        runtime::output::{Failure, Progress},
        task::Transport,
    },
    stream,
};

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

pub(super) struct Prefix<'s, 'a> {
    ring: &'s reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    frame: &'s [u8],
    len: usize,
}

impl<'s, 'a> Prefix<'s, 'a> {
    pub(super) fn new(
        ring: &'s reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
        data: Option<&'s Data>,
    ) -> Self {
        let frame = data.map_or(&[][..], |data| data.header.as_ref());
        Self {
            ring,
            frame,
            len: ring.len() + frame.len(),
        }
    }
}

// SAFETY: the ring and frame remain immutable until their exact byte count has been copied.
unsafe impl buffer::raw::Initializer for Prefix<'_, '_> {
    fn len(&self) -> usize {
        self.len
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        use buffer::raw::IteratorExt;

        let (first, second) = self.ring.as_slices();
        let parts = [first, second, self.frame]
            .into_iter()
            .filter(|part| !part.is_empty());
        // SAFETY: the initializer contract admits their combined length in a disjoint target.
        unsafe { parts.copy_to(target.as_mut_ptr().cast()) };
    }
}

/// One admitted destination and the byte account of that exact ledger.
pub(in crate::conn) struct Entry<'a, 'd> {
    pub(super) slot: group::raw::Entry<'a, Shared<'d>, 1>,
    pub(super) bytes: &'a mut usize,
    pub(super) resident: &'a mut usize,
}

impl<'d> Entry<'_, 'd> {
    pub(in crate::conn) fn body(&mut self) -> &mut MaybeUninit<Payload<'d>> {
        // SAFETY: the bound group entry owns slot 0, with room and alignment for a DATA variant.
        let value = unsafe { self.slot.value_ptr(0) }.cast::<DataSlot<'d>>();
        unsafe { &mut *ptr::addr_of_mut!((*value.as_ptr()).body).cast() }
    }

    pub(super) fn wire_body(&mut self) -> &mut MaybeUninit<Payload<'d>> {
        // SAFETY: the bound group entry owns slot 0, with room and alignment for a wire variant.
        let value = unsafe { self.slot.value_ptr(0) }.cast::<WireSlot<'d>>();
        unsafe { &mut *ptr::addr_of_mut!((*value.as_ptr()).body).cast() }
    }

    /// # Safety
    /// The frame's inline bytes and zero or one initialized body have been
    /// admitted. Each supplied charge must belong to that body in this slot.
    pub(in crate::conn) unsafe fn publish_data<const N: usize>(
        mut self,
        mark: Mark,
        header: [u8; frame::HEADER_LEN],
        inline: bytes::Prefix<'_, { payloads::INLINE_PREFIX }>,
        credit: flow::Reserved,
        body: [(NonZero<usize>, usize); N],
    ) {
        const { assert!(N <= 1) };
        const { assert!(frame::HEADER_LEN + payloads::INLINE_PREFIX <= u8::MAX as usize) };
        let inline = inline.as_slice();
        let head_len = frame::HEADER_LEN + inline.len();
        let mut len = head_len;
        for (body_len, resident) in body {
            len += body_len.get();
            *self.resident += resident;
        }
        *self.bytes += len;
        let value = unsafe { self.slot.value_ptr(0) }.cast::<DataSlot<'d>>();
        unsafe {
            let data = (&mut *ptr::addr_of_mut!((*value.as_ptr()).data)
                .cast::<MaybeUninit<Data>>())
                .write(Data {
                    credit,
                    mark,
                    header: Frame {
                        bytes: [MaybeUninit::uninit(); _],
                        len: head_len as u8,
                    },
                });
            let (fixed, rest) = data.header.bytes.split_at_mut(frame::HEADER_LEN);
            fixed.write_copy_of_slice(&header);
            if !inline.is_empty() {
                // SAFETY: the bounded prefix fits the remainder of this exclusive DATA slot.
                ptr::copy_nonoverlapping(inline.as_ptr(), rest.as_mut_ptr().cast(), inline.len());
            }
            ptr::addr_of_mut!((*value.as_ptr()).tag).write(N as u8);
            self.slot.assume_init();
        }
    }

    /// # Safety
    /// The positive wire field and its exact extent are admitted.
    pub(super) unsafe fn publish_wire(
        mut self,
        stream: stream::Key,
        mark: Mark,
        body_len: NonZero<usize>,
    ) {
        *self.bytes += body_len.get();
        let value = unsafe { self.slot.value_ptr(0) }.cast::<WireSlot<'d>>();
        unsafe {
            ptr::addr_of_mut!((*value.as_ptr()).stream).write(stream);
            ptr::addr_of_mut!((*value.as_ptr()).mark).write(mark);
            ptr::addr_of_mut!((*value.as_ptr()).tag).write(2);
            self.slot.assume_init();
        }
    }
}

pub(super) fn release<const RESET: bool, R: crate::block::Initial>(
    payload: Occupied<'_, Shared<'_>>,
    state: &mut state::State<R>,
    observed: Option<&mut Option<event::Retirement>>,
) {
    let mut slot = payload.into_uninit();
    // SAFETY: removal transfers the live record to this sole destructor. Only
    // its active body and affine credit need to be consumed.
    let (data, body) = match unsafe { slot.get_mut().assume_init_mut() } {
        Shared::Wire { body, .. } => {
            unsafe { ptr::drop_in_place(body) };
            return;
        }
        Shared::Prefix(data) => (data, None),
        Shared::Data { data, body } => (data, Some(body)),
    };
    let credit = unsafe { ptr::addr_of!(data.credit).read() };
    if let Some(retired) = observed {
        let charge = match body.as_deref() {
            Some(body) => body.charge(),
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
    if RESET {
        state.cancel_flow(credit);
        if let Some(body) = body {
            unsafe { ptr::drop_in_place(body) };
        }
    } else {
        if let Some(body) = body {
            unsafe { ptr::drop_in_place(body) };
        }
        state.cancel_flow(credit);
    }
}

pub(super) fn send<'d, ID: Identity, W, B, G, M>(
    protocol: &mut Protocol<'d, Plan>,
    conn: &mut conn::Ctx<'_, '_, 'd, ID, W, B, M::Tag, exec::Guaranteed<G>>,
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
    use buffer::raw::Initializer;
    use write::error::Admission;

    let mut storage = MaybeUninit::uninit();
    let mut native = match write::raw::Output::try_new(conn, driver, &mut storage) {
        Ok(native) => native,
        Err(Admission::Deferred(_) | Admission::Closed) => return Ok(ControlFlow::Break(())),
        Err(Admission::Rejected(cause)) => return Err(Failure::Capacity(cause)),
    };
    let selected = Selected::new(
        &mut protocol.egress.outbound,
        transfer::Len::fixed::<{ write::HEADER_CAPACITY }>(),
    );
    let (data, source) = match selected.bound.slot.as_ref().map(group::Front::get) {
        Some(payloads::Shared::Prefix(data)) => (Some(data), None),
        Some(payloads::Shared::Data { data, body }) => {
            (Some(data), Some((data.credit.stream(), body)))
        }
        Some(payloads::Shared::Wire { stream, body, .. }) => (None, Some((*stream, body))),
        None => (None, None),
    };
    let header = Prefix::new(&selected.bytes, data);
    let prefix = transfer::Len::prefix(header.len(), transfer::Len::MAX);
    let (total, held, source) = match source {
        Some((stream, body)) => {
            let wire = transfer::NonZero::try_from(body.len())
                .map_err(|cause| Failure::Input(io::Error::Body(load::Error::Transfer(cause))))?;
            let held = Resident::try_from(data::raw::Payload::retained(body))
                .map_err(|cause| Failure::Input(io::Error::Body(load::Error::Resident(cause))))?;
            let total = wire
                .checked_add(prefix)
                .map_err(|cause| Failure::Input(io::Error::Overflow(cause)))?;
            (
                total,
                if data.is_some() { held.into_raw() } else { 0 },
                Some((stream, body, Geometry::new(wire, held))),
            )
        }
        None => match prefix.nonzero() {
            Some(total) => (total, 0, None),
            None => {
                write::raw::Output::finish(native, write::End::Open);
                return Ok(ControlFlow::Break(()));
            }
        },
    };
    let sent = total.widen().get();
    let end = if close && selected.bytes.total() + *selected.bound.bytes == sent {
        write::End::Close
    } else {
        write::End::Open
    };
    native
        .get_mut()
        .header()
        .try_init(header)
        .map_err(Failure::Prefix)?;

    let observe = M::ENABLED && data.is_some();
    // SAFETY: the selected front now transfers its credit once and will be forgotten.
    let credit = match data {
        Some(data) => Some(unsafe { ptr::read(&data.credit) }),
        None => None,
    };
    if selected.bound.slot.is_some() {
        payloads::Taken {
            bytes: &mut *selected.bound.bytes,
            resident: selected.bound.resident,
            charge: sent - selected.bytes.len(),
            retained: held,
        }
        .commit();
    }
    protocol.state.commit_write((
        credit,
        Tail::commit(
            selected.bytes,
            selected.head,
            selected.bound.bytes,
            selected.barrier,
        ),
    ));
    *progress = Progress::Committed;
    let Some((stream, body, geometry)) = source else {
        if let Some(front) = selected.bound.slot {
            front.unlink().forget();
        }
        write::raw::Output::finish(native, end);
        return Ok(ControlFlow::Continue(()));
    };
    let charge = if observe {
        body.charge()
    } else {
        hold::Charge::default()
    };
    // SAFETY: this physical front exclusively owns the body until the native slot takes it.
    let native = write::raw::Output::stage(native, unsafe { ptr::read(body) });
    if let Some(front) = selected.bound.slot {
        front.unlink().forget();
    }
    // SAFETY: both extents were admitted on this same body and the written prefix.
    let result =
        unsafe { write::raw::Output::try_commit(native, geometry, total, stream.into(), end) };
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
    let Err(cause) = result else {
        return Ok(ControlFlow::Continue(()));
    };

    match cause {
        egress::Failure::Mismatch(cause) => return Err(Failure::Mismatch(cause)),
        cause => conn.reject(conn::Failure::Write(cause)),
    }
    Ok(ControlFlow::Break(()))
}

const _: () = {
    assert!(
        size_of::<Entry<'_, '_>>()
            == size_of::<(group::raw::Entry<'_, Shared<'_>, 1>, &mut usize, &mut usize)>()
    );
};
