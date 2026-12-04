use std::{convert::Infallible, mem::MaybeUninit, ptr};

use dope::{
    core::{
        driver::{self, route::Identity},
        io::transfer,
    },
    manifold::network::{
        conn::egress::{self, exec, reserve::demand},
        listener::conn,
        wire,
    },
    net::link::egress::{Geometry, Resident, data, load},
};
use o3::{
    buffer::{
        hold,
        resident::{self, bound::Bound},
        segments,
        storage::Shared,
        write::Sink as _,
    },
    mem,
};
use sark_core::{
    life::{exchange, owners},
    manifold::client::io,
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause},
};

use crate::{
    conn::{
        event, machine,
        outputs::{
            payloads,
            transfer::{Selected, Tail},
        },
    },
    server::{
        runtime::output::{End, Failure, Progress},
        task::Transport,
    },
};

pub(crate) fn finish<'d, ID: Identity, W, F, E, B, G, M>(
    carrier: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    conn: &mut conn::Ctx<'_, '_, 'd, ID, W, B, M::Tag, exec::Guaranteed<G>>,
    driver: &mut driver::Local<'d>,
    end: End,
    mode: &mut M,
) -> Result<Progress, (Failure, Progress)>
where
    W: wire::Spec + 'd,
    F: rules::Policy,
    E: event::Evidence,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
    G: Bound,
    M: Transport<'d, ID>,
{
    use dope::manifold::network::listener::conn::write::{self, error::Admission};

    let owner = conn.id();
    let mut progress = Progress::Blocked;
    'flush: loop {
        if !carrier.transfer().has_write() {
            if matches!(end, End::Close) {
                conn.close_after();
            }
            return Ok(progress);
        }
        let failure = 'admit: {
            let mut storage = MaybeUninit::uninit();
            let mut native = match write::raw::Output::try_new(conn, driver, &mut storage) {
                Ok(native) => native,
                Err(Admission::Deferred(_) | Admission::Closed) => {
                    return Ok(progress);
                }
                Err(Admission::Rejected(cause)) => {
                    break 'admit Failure::Capacity(cause);
                }
            };
            let failure = 'prepare: {
                let protocol = &mut *carrier;
                let (selected, prefix) = protocol
                    .egress
                    .outbound
                    .transfer()
                    .select(demand::Prefix::<{ write::HEADER_CAPACITY }>::FULL);
                let Selected {
                    bytes,
                    head,
                    barrier,
                    bound,
                } = selected;
                let payloads::Front {
                    slot,
                    bytes: retained,
                    resident,
                } = bound;
                let cause = match slot {
                    None => {
                        let Some(total) = prefix.len().nonzero() else {
                            write::raw::Output::finish(native, write::End::Open);
                            return Ok(progress);
                        };
                        let drained = bytes.total() + *retained == total.widen().get();
                        let (first, second) = bytes.as_slices();
                        if let Err(cause) =
                            native
                                .get_mut()
                                .header()
                                .write_slices([first, second, &[], &[]])
                        {
                            break 'prepare Failure::Prefix(cause);
                        }
                        *head = head.after(bytes.len());
                        let mut tail = Tail {
                            bytes: bytes.commit(),
                            retained,
                            barrier,
                        };
                        let end = match (&end, drained) {
                            (End::Close, true) => write::End::Close,
                            (End::Close, false) | (End::Keep, _) => write::End::Open,
                        };
                        protocol.state.flush_resets(&mut tail);
                        write::raw::Output::finish(native, end);
                        progress = Progress::Committed;
                        continue 'flush;
                    }
                    Some(front) => match front.get() {
                        payloads::Shared::Prefix(data) => {
                            let total = prefix.len().into_raw();
                            let drained = bytes.total() + *retained == total;
                            let (first, second) = bytes.as_slices();
                            if let Err(cause) = native.get_mut().header().write_slices([
                                first,
                                second,
                                data.header.as_slice(),
                                data.inline.as_slice(),
                            ]) {
                                break 'prepare Failure::Prefix(cause);
                            }
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value =
                                ptr::from_mut(front.get_mut()).cast::<payloads::DataSlot<'d>>();
                            // SAFETY: the unlinked Prefix slot owns this initialized credit until forget.
                            let credit = unsafe { ptr::addr_of!((*value).data.credit).read() };
                            front.forget();
                            payloads::Taken {
                                bytes: &mut *retained,
                                resident: &mut *resident,
                                charge: total - bytes.len(),
                                retained: 0,
                            }
                            .commit();
                            let mut tail = Tail {
                                bytes: bytes.commit(),
                                retained,
                                barrier,
                            };
                            let end = match (&end, drained) {
                                (End::Close, true) => write::End::Close,
                                (End::Close, false) | (End::Keep, _) => write::End::Open,
                            };
                            protocol.state.accept_write(credit);
                            protocol.state.flush_resets(&mut tail);
                            write::raw::Output::finish(native, end);
                            progress = Progress::Committed;
                            continue 'flush;
                        }
                        payloads::Shared::Data { data, body } => {
                            let wire = match transfer::NonZero::try_from(body.len()) {
                                Ok(wire) => wire,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Body(
                                        load::Error::Transfer(cause),
                                    ));
                                }
                            };
                            let held = match Resident::try_from(data::raw::Payload::retained(body))
                            {
                                Ok(resident) => resident,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Body(
                                        load::Error::Resident(cause),
                                    ));
                                }
                            };
                            let geometry = Geometry::new(wire, held);
                            let total = match wire.checked_add(prefix.len()) {
                                Ok(total) => total,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Overflow(cause));
                                }
                            };
                            let drained = bytes.total() + *retained == total.widen().get();
                            let (first, second) = bytes.as_slices();
                            if let Err(cause) = native.get_mut().header().write_slices([
                                first,
                                second,
                                data.header.as_slice(),
                                data.inline.as_slice(),
                            ]) {
                                break 'prepare Failure::Prefix(cause);
                            }
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value =
                                ptr::from_mut(front.get_mut()).cast::<payloads::DataSlot<'d>>();
                            let (credit, body) = unsafe {
                                (
                                    ptr::addr_of!((*value).data.credit).read(),
                                    ptr::addr_of!((*value).body).read(),
                                )
                            };
                            front.forget();
                            payloads::Taken {
                                bytes: &mut *retained,
                                resident: &mut *resident,
                                charge: total.widen().get() - bytes.len(),
                                retained: geometry.resident().into_raw(),
                            }
                            .commit();
                            let mut tail = Tail {
                                bytes: bytes.commit(),
                                retained,
                                barrier,
                            };
                            let end = match (&end, drained) {
                                (End::Close, true) => write::End::Close,
                                (End::Close, false) | (End::Keep, _) => write::End::Open,
                            };
                            let stream = credit.stream();
                            protocol.state.accept_write(credit);
                            protocol.state.flush_resets(&mut tail);
                            let charge = if M::ENABLED {
                                body.charge()
                            } else {
                                hold::Charge::default()
                            };
                            let tag = stream.into();
                            // SAFETY: geometry and total describe this body and its initialized prefix.
                            let result = unsafe {
                                write::raw::Output::try_commit(
                                    native, body, geometry, total, tag, end,
                                )
                            };
                            progress = Progress::Committed;
                            match result {
                                Ok(()) => {
                                    if M::ENABLED {
                                        owners::Projection::new(mode).apply(owner::Effect::new(
                                            exchange::Id::new(owner, stream),
                                            charge,
                                            owner::Change::Handoff,
                                        ));
                                    }
                                    continue 'flush;
                                }
                                Err(cause) => {
                                    if M::ENABLED {
                                        owners::Projection::new(mode).apply(owner::Effect::new(
                                            exchange::Id::new(owner, stream),
                                            charge,
                                            owner::Change::StagingReleased(cause::Staging::Closed),
                                        ));
                                    }
                                    cause
                                }
                            }
                        }
                        payloads::Shared::Wire { body, .. } => {
                            let wire = match transfer::NonZero::try_from(body.len()) {
                                Ok(wire) => wire,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Body(
                                        load::Error::Transfer(cause),
                                    ));
                                }
                            };
                            let held = match Resident::try_from(data::raw::Payload::retained(body))
                            {
                                Ok(resident) => resident,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Body(
                                        load::Error::Resident(cause),
                                    ));
                                }
                            };
                            let geometry = Geometry::new(wire, held);
                            let total = match wire.checked_add(prefix.len()) {
                                Ok(total) => total,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Overflow(cause));
                                }
                            };
                            let drained = bytes.total() + *retained == total.widen().get();
                            let (first, second) = bytes.as_slices();
                            if let Err(cause) =
                                native
                                    .get_mut()
                                    .header()
                                    .write_slices([first, second, &[], &[]])
                            {
                                break 'prepare Failure::Prefix(cause);
                            }
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value =
                                ptr::from_mut(front.get_mut()).cast::<payloads::WireSlot<'d>>();
                            let (stream, body) = unsafe {
                                (
                                    ptr::addr_of!((*value).stream).read(),
                                    ptr::addr_of!((*value).body).read(),
                                )
                            };
                            front.forget();
                            payloads::Taken {
                                bytes: &mut *retained,
                                resident: &mut *resident,
                                charge: total.widen().get() - bytes.len(),
                                retained: 0,
                            }
                            .commit();
                            let mut tail = Tail {
                                bytes: bytes.commit(),
                                retained,
                                barrier,
                            };
                            let end = match (&end, drained) {
                                (End::Close, true) => write::End::Close,
                                (End::Close, false) | (End::Keep, _) => write::End::Open,
                            };
                            protocol.state.flush_resets(&mut tail);
                            let result = unsafe {
                                write::raw::Output::try_commit(
                                    native,
                                    body,
                                    geometry,
                                    total,
                                    stream.into(),
                                    end,
                                )
                            };
                            progress = Progress::Committed;
                            match result {
                                Ok(()) => continue 'flush,
                                Err(cause) => cause,
                            }
                        }
                    },
                };
                match cause {
                    egress::Failure::Mismatch(cause) => {
                        conn.close_after();
                        return Err((Failure::Mismatch(cause), progress));
                    }
                    cause => conn.reject(conn::Failure::Write(cause)),
                }
                return Ok(progress);
            };
            drop(native);
            failure
        };
        conn.close_after();
        return Err((failure, progress));
    }
}
