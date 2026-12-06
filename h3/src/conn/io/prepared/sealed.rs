use std::{
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    ptr,
};

use dope_quic::stream::release;
use o3::{depot::queue::ring, mem::slot};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::{block, section::rules};

use crate::{
    conn::{
        self,
        io::{
            Prepared,
            replies::{Data, Pending, Reply},
            write::Entry,
        },
        output,
    },
    frame,
    qpack::encoder,
    stream,
};

pub(super) fn write<'s, 'd, I>(
    mut output: slot::raw::Vacant<'s, Pending<'d, I>>,
    initial: I,
    content: output::Content<'d>,
    charge: output::WriteCharge,
    body: Option<Data<'d>>,
    boundary: Boundary,
) -> slot::Occupied<'s, Pending<'d, I>> {
    let place = output.get_mut().as_mut_ptr();
    // SAFETY: each disjoint field is written once before the complete slot is published.
    unsafe {
        ptr::addr_of_mut!((*place).initial).write(initial);
        let trailing = ptr::addr_of_mut!((*place).trailing);
        let head = match body {
            Some(body) => {
                trailing.write(Some(body.entry(boundary)));
                Boundary::More
            }
            None => {
                trailing.write(None);
                boundary
            }
        };
        ptr::addr_of_mut!((*place).fields).write(Entry::fields(content, charge, head));
        output.assume_init()
    }
}

type Admission<'s, T, I, C> = ControlFlow<slot::Occupied<'s, T>, (slot::Occupied<'s, I>, C)>;

impl<'d, I> Pending<'d, I> {
    pub(crate) fn send<
        's,
        M: release::Mode,
        P: rules::Policy,
        A: rules::Push,
        H: block::Initial,
    >(
        owner: slot::Occupied<'s, Self>,
        conn: &mut conn::Connection<'d, P, A, H>,
        target: stream::Target,
    ) -> Result<Admission<'s, Self, I, M::Projection>, conn::Error> {
        let limit = conn.qpack.published();
        let section = conn.qpack.qpack_encoder.initial(target.stream_id().get());
        if section.as_ref().is_some_and(|head| !head.is_ready(limit)) {
            return Ok(ControlFlow::Break(owner));
        }
        let queues = &mut conn.queues;
        let mut backing = owner.into_uninit();
        let place = backing.get_mut().as_mut_ptr();
        // SAFETY: the occupied value exclusively owns both initialized fields.
        let fields = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*place).fields).cast::<MaybeUninit<Entry<'d>>>(),
            )
            .assume_init()
        };
        let attempt = match unsafe { &mut *ptr::addr_of_mut!((*place).trailing) } {
            None => match queues.try_write::<M, _, 1>([(target, fields)]) {
                Ok(retained) => Ok(retained),
                Err(rejected) => {
                    let ([(_, fields)], error) = rejected.into_parts();
                    mem::forget(fields);
                    Err(error)
                }
            },
            Some(trailing) => {
                let trailing = unsafe {
                    slot::raw::Vacant::new(
                        &mut *ptr::from_mut(trailing).cast::<MaybeUninit<Entry<'d>>>(),
                    )
                    .assume_init()
                };
                match queues.try_write::<M, _, 2>([(target, fields), (target, trailing)]) {
                    Ok(retained) => Ok(retained),
                    Err(rejected) => {
                        let ([(_, fields), (_, trailing)], error) = rejected.into_parts();
                        mem::forget(fields);
                        mem::forget(trailing);
                        Err(error)
                    }
                }
            }
        };
        match attempt {
            Ok(retained) => {
                // SAFETY: admission consumed the frame owners. The metadata remains initialized.
                let initial = unsafe {
                    slot::raw::Vacant::new(
                        &mut *ptr::addr_of_mut!((*place).initial).cast::<MaybeUninit<I>>(),
                    )
                    .assume_init()
                };
                if let Some(section) = section {
                    section.publish();
                }
                Ok(ControlFlow::Continue((initial, retained)))
            }
            Err(error) => {
                // SAFETY: rejected admission returned both unchanged initialized fields.
                let owner = unsafe { backing.assume_init() };
                if queues.is_pressure(&error) {
                    Ok(ControlFlow::Break(owner))
                } else {
                    Self::discard(owner, Reply::new(conn), target);
                    Err(error)
                }
            }
        }
    }
}

pub(super) fn queue_encoder(
    prepared: &mut Prepared<'_, '_>,
    prefix: frame::Prefix,
) -> Result<(), conn::Error> {
    let queue = match &mut *prepared.pending {
        Some(queue) => queue,
        empty @ None => empty.insert(
            ring::Fifo::try_new(prepared.capacity)
                .map_err(|error| conn::Error::Encode(encoder::Error::Allocation(error)))?,
        ),
    };
    // SAFETY: this encoder admitted one more nonempty batch while each queued
    // insertion remains pinned; the FIFO has this table's maximum / 32 extent.
    unsafe { ring::raw::Vacant::new(queue) }.push_back((prefix, prepared.fields.qpack.base()));
    Ok(())
}
