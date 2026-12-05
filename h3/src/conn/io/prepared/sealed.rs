use std::{
    mem::{self, MaybeUninit},
    ptr,
};

use dope_quic::stream::release;
use o3::{
    depot::{self, queue::ring},
    mem::slot,
};
use sark_core::manifold::stream::Boundary;

use crate::{
    conn::{
        self,
        io::{
            Prepared,
            replies::{Data, Pending},
            write::{self, Entry},
        },
        output,
    },
    frame,
    qpack::encoder,
    stream,
};

pub(super) fn write<'s, 'd>(
    mut output: slot::raw::Vacant<'s, Pending<'d>>,
    content: output::Content<'d>,
    charge: output::WriteCharge,
    body: Option<Data<'d>>,
    boundary: Boundary,
) -> slot::Occupied<'s, Pending<'d>> {
    let place = output.get_mut().as_mut_ptr();
    // SAFETY: the vacancy owns both fields. Neither write reads the other field.
    unsafe {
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

pub(in crate::conn::io) fn enqueue<'s, 'd, M: release::Mode>(
    owner: slot::Occupied<'s, Pending<'d>>,
    queues: &mut write::Queues<'d>,
    target: stream::Target,
) -> Result<M::Projection, (slot::Occupied<'s, Pending<'d>>, conn::Error)> {
    let mut backing = owner.into_uninit();
    let place = backing.get_mut().as_mut_ptr();
    mem::forget(backing);
    // SAFETY: the occupied value exclusively owns both initialized fields.
    let fields = unsafe {
        slot::raw::Vacant::new(
            &mut *ptr::addr_of_mut!((*place).fields).cast::<MaybeUninit<Entry<'d>>>(),
        )
        .assume_init()
    };
    let attempt = match unsafe { &mut *ptr::addr_of_mut!((*place).trailing) } {
        None => match write::Permit::new(queues, [(target, fields)]) {
            Ok(permit) => Ok(permit.commit::<M>()),
            Err(rejected) => {
                let ([(_, fields)], error) = rejected.into_parts();
                mem::forget(fields.into_uninit());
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
            match write::Permit::new(queues, [(target, fields), (target, trailing)]) {
                Ok(permit) => Ok(permit.commit::<M>()),
                Err(rejected) => {
                    let ([(_, fields), (_, trailing)], error) = rejected.into_parts();
                    mem::forget(fields.into_uninit());
                    mem::forget(trailing.into_uninit());
                    Err(error)
                }
            }
        }
    };
    match attempt {
        Ok(retained) => Ok(retained),
        Err(error) => {
            // SAFETY: rejected admission returned both unchanged initialized fields.
            let owner = unsafe {
                slot::raw::Vacant::new(&mut *place.cast::<MaybeUninit<Pending<'d>>>()).assume_init()
            };
            Err((owner, error))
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
    unsafe { depot::raw::RingEdit::vacant_raw(queue) }
        .push_back((prefix, prepared.fields.qpack.base()));
    Ok(())
}
