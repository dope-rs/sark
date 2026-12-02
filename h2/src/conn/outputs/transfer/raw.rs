use core::mem;

use dope::{
    core::{
        driver::{self, route::Identity},
        io::transfer,
    },
    manifold::network::{
        connection::egress::{exec, reserve::demand},
        listener::conn::{self, write},
        wire,
    },
    net::link::egress::{Geometry, Resident, data, load},
};
use o3::buffer::{hold, resident, segments, write::Sink as _};
use sark_http::owner::{self, cause};

use super::{Selected, Tail};
use crate::{
    conn::{event, outputs::payloads},
    frame::numbers,
    server::{
        runtime::output::{self, End, Progress},
        task::Transport,
    },
};

pub(crate) fn finish<'d, ID: Identity, W, C, B, G, M>(
    state: &mut C,
    conn: &mut conn::Ctx<'_, '_, 'd, ID, W, B, M::Tag, exec::Guaranteed<G>>,
    driver: &mut driver::Local<'d>,
    error: Option<numbers::ErrorCode>,
    mode: &mut M,
) -> Result<Progress, (output::Failure, Progress)>
where
    W: wire::Spec + 'd,
    C: output::State<'d>,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), core::convert::Infallible>: o3::mem::raw::Convert<B>,
    G: resident::bound::Bound,
    M: Transport<'d, ID>,
{
    let end = match error {
        Some(error) => {
            state.protocol().control().goaway(error);
            End::Close
        }
        None => state.settle(),
    };
    let owner = conn.id();
    let mut progress = Progress::Blocked;
    'flush: loop {
        if !state.protocol().transfer().has_write() {
            if matches!(end, End::Close) {
                conn.close_after();
            }
            return Ok(progress);
        }
        let failure = 'admit: {
            let mut storage = mem::MaybeUninit::uninit();
            let mut native = match conn.try_output(driver, &mut storage) {
                Ok(native) => native,
                Err(write::error::Admission::Deferred(_) | write::error::Admission::Closed) => {
                    return Ok(progress);
                }
                Err(write::error::Admission::Rejected(cause)) => {
                    break 'admit output::Failure::Capacity(cause);
                }
            };
            let failure = 'prepare: {
                let protocol = state.protocol();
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
                let (result, receipt) = match slot {
                    None => {
                        let Some(total) = prefix.len().nonzero() else {
                            write::Output::finish(native, write::End::Open);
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
                            break 'prepare output::Failure::Prefix(cause);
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
                        write::Output::finish(native, end);
                        (Ok(()), M::Receipt::default())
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
                                break 'prepare output::Failure::Prefix(cause);
                            }
                            // Prefix publication kept its fixed frame header in this selection.
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value = core::ptr::from_mut(front.get_mut())
                                .cast::<payloads::DataSlot<'d>>();
                            let credit =
                                unsafe { core::ptr::addr_of!((*value).data.credit).read() };
                            // All owning fields are consumed; no Shared reference follows.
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
                            write::Output::finish(native, end);
                            (Ok(()), M::Receipt::default())
                        }
                        payloads::Shared::Data { data, body } => {
                            let wire = match transfer::NonZero::try_from(body.len()) {
                                Ok(wire) => wire,
                                Err(cause) => {
                                    break 'prepare output::Failure::Input(
                                        sark_core::manifold::client::io::Error::Body(
                                            load::Error::Transfer(cause),
                                        ),
                                    );
                                }
                            };
                            let resident_bytes = match Resident::try_from(
                                data::raw::Payload::resident_bytes(body),
                            ) {
                                Ok(resident) => resident,
                                Err(cause) => {
                                    break 'prepare output::Failure::Input(
                                        sark_core::manifold::client::io::Error::Body(
                                            load::Error::Resident(cause),
                                        ),
                                    );
                                }
                            };
                            let geometry = Geometry::new(wire, resident_bytes);
                            let total = match wire.checked_add(prefix.len()) {
                                Ok(total) => total,
                                Err(cause) => {
                                    break 'prepare output::Failure::Input(
                                        sark_core::manifold::client::io::Error::Overflow(cause),
                                    );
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
                                break 'prepare output::Failure::Prefix(cause);
                            }
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value = core::ptr::from_mut(front.get_mut())
                                .cast::<payloads::DataSlot<'d>>();
                            let (credit, body) = unsafe {
                                (
                                    core::ptr::addr_of!((*value).data.credit).read(),
                                    core::ptr::addr_of!((*value).body).read(),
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
                            let write = <M::Write as event::Receipt>::new(
                                credit.stream(),
                                credit.amount(),
                                &body,
                            );
                            protocol.state.accept_write(credit);
                            protocol.state.flush_resets(&mut tail);
                            let charge = if M::ENABLED {
                                body.charge()
                            } else {
                                hold::Charge::default()
                            };
                            let (tag, receipt) = <M as Transport<'d, ID>>::retained(write, charge);
                            // This same positive body and exact written prefix own both admissions.
                            let result = unsafe {
                                write::output::raw::publish_admitted(
                                    native, body, geometry, total, tag, end,
                                )
                            };
                            (result, receipt)
                        }
                        payloads::Shared::Wire { body, .. } => {
                            let wire = match transfer::NonZero::try_from(body.len()) {
                                Ok(wire) => wire,
                                Err(cause) => {
                                    break 'prepare output::Failure::Input(
                                        sark_core::manifold::client::io::Error::Body(
                                            load::Error::Transfer(cause),
                                        ),
                                    );
                                }
                            };
                            let resident_bytes = match Resident::try_from(
                                data::raw::Payload::resident_bytes(body),
                            ) {
                                Ok(resident) => resident,
                                Err(cause) => {
                                    break 'prepare output::Failure::Input(
                                        sark_core::manifold::client::io::Error::Body(
                                            load::Error::Resident(cause),
                                        ),
                                    );
                                }
                            };
                            let geometry = Geometry::new(wire, resident_bytes);
                            let total = match wire.checked_add(prefix.len()) {
                                Ok(total) => total,
                                Err(cause) => {
                                    break 'prepare output::Failure::Input(
                                        sark_core::manifold::client::io::Error::Overflow(cause),
                                    );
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
                                break 'prepare output::Failure::Prefix(cause);
                            }
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value = core::ptr::from_mut(front.get_mut())
                                .cast::<payloads::WireSlot<'d>>();
                            let (stream, body) = unsafe {
                                (
                                    core::ptr::addr_of!((*value).stream).read(),
                                    core::ptr::addr_of!((*value).body).read(),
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
                                write::output::raw::publish_admitted(
                                    native,
                                    body,
                                    geometry,
                                    total,
                                    M::owned(stream),
                                    end,
                                )
                            };
                            (result, M::Receipt::default())
                        }
                    },
                };
                progress = Progress::Committed;
                match result {
                    Ok(()) => <M as Transport<'d, ID>>::observe(
                        receipt,
                        mode,
                        owner,
                        owner::Change::Handoff,
                    ),
                    Err(cause) => {
                        <M as Transport<'d, ID>>::observe(
                            receipt,
                            mode,
                            owner,
                            owner::Change::StagingReleased(cause::Staging::Closed),
                        );
                        match cause {
                            write::body::Failure::Mismatch(cause) => {
                                conn.close_after();
                                return Err((output::Failure::Mismatch(cause), progress));
                            }
                            cause => conn.reject_write(cause),
                        }
                        return Ok(progress);
                    }
                }
                continue 'flush;
            };
            drop(native);
            failure
        };
        conn.close_after();
        return Err((failure, progress));
    }
}
