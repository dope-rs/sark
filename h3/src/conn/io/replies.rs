use std::{
    mem::{self, MaybeUninit},
    num::NonZero,
    ops::ControlFlow,
    ptr,
};

use dope_quic::{
    stream::{release, send::Buffer},
    wire::varint,
};
use o3::{
    buffer::{
        hold::{self, evidence},
        storage::inline,
    },
    depot::capacity,
    mem::slot,
};
use output::Payload as _;
use sark_core::manifold::stream::Boundary;
use sark_http::{
    field,
    field::metadata::{block, section::rules},
};

use crate::{
    conn::{
        self,
        io::{
            Prepared,
            prepared::Section,
            write::{self, Entry, budget, plan::Plan},
        },
        output,
    },
    frame, stream,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Empty,
    Length(varint::Overflow),
    Output(output::Overflow),
}

/// A nonempty DATA frame with validated wire and retention charges.
#[must_use = "validated DATA is invisible until committed"]
pub struct Data<'d> {
    pub(in crate::conn) plan: Plan<Buffer<'d>>,
}

impl<'d> Data<'d> {
    pub fn try_new(body: Buffer<'d>) -> Result<Self, (Error, Buffer<'d>)> {
        let charge = body.measure();
        let Some(length) = NonZero::new(charge.wire_bytes) else {
            return Err((Error::Empty, body));
        };
        let length = match varint::VarInt::try_from(length) {
            Ok(length) => length,
            Err(error) => return Err((Error::Length(error), body)),
        };
        let plan = match Plan::try_measured(length, body, charge) {
            Ok(plan) => plan,
            Err(rejected) => {
                let (body, error) = rejected.into_parts();
                return Err((Error::Output(error), body));
            }
        };
        Ok(Self { plan })
    }
}

/// Ordinary response owners whose initial QPACK references remain unpublished.
pub struct Pending<'d> {
    fields: Entry<'d>,
    trailing: Option<Entry<'d>>,
}

impl<'d> Pending<'d> {
    pub(in crate::conn) const fn new(fields: Entry<'d>, trailing: Option<Entry<'d>>) -> Self {
        Self { fields, trailing }
    }

    pub(crate) fn discard<P: rules::Policy, A: rules::Push, H: block::Initial>(
        owner: slot::Occupied<'_, Self>,
        reply: Reply<'_, 'd, P, A, H>,
        target: stream::Target,
    ) {
        reply.discard(target);
        drop(owner);
    }

    pub(crate) fn send<
        's,
        M: release::Mode,
        P: rules::Policy,
        A: rules::Push,
        H: block::Initial,
    >(
        owner: slot::Occupied<'s, Self>,
        reply: Reply<'_, 'd, P, A, H>,
        target: stream::Target,
    ) -> Result<ControlFlow<slot::Occupied<'s, Self>, M::Projection>, conn::Error> {
        let conn = reply.conn;
        let stream = target.stream_id().get();
        let limit = conn.qpack.published();
        let initial = conn.qpack.qpack_encoder.initial(stream);
        if initial.as_ref().is_some_and(|head| !head.is_ready(limit)) {
            return Ok(ControlFlow::Break(owner));
        }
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
            None => match write::Permit::new(&mut conn.queues, [(target, fields)]) {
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
                match write::Permit::new(&mut conn.queues, [(target, fields), (target, trailing)]) {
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
            Ok(retained) => {
                if let Some(initial) = initial {
                    initial.publish_initial();
                }
                Ok(ControlFlow::Continue(retained))
            }
            Err(error) => {
                // SAFETY: rejected admission returned both unchanged initialized fields.
                let owner = unsafe {
                    slot::raw::Vacant::new(&mut *place.cast::<MaybeUninit<Self>>()).assume_init()
                };
                if conn.queues.is_pressure(&error) {
                    Ok(ControlFlow::Break(owner))
                } else {
                    drop(initial);
                    Self::discard(owner, Reply::new(conn), target);
                    Err(error)
                }
            }
        }
    }
}

pub(crate) fn try_data<'d, T: output::Payload<'d>>(data: T) -> Result<Plan<T>, (conn::Error, T)> {
    let charge = data.measure();
    let length = match varint::VarInt::try_from(charge.wire_bytes) {
        Ok(length) => length,
        Err(error) => return Err((conn::Error::Length(error), data)),
    };
    Plan::try_measured(length, data, charge).map_err(|rejected| {
        let (data, error) = rejected.into_parts();
        (conn::Error::Output(error), data)
    })
}

/// Exclusive capability for one response admission transaction.
#[repr(transparent)]
pub struct Reply<
    'a,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A: rules::Push = rules::RejectPush,
    H: block::Initial = block::Response,
> {
    conn: &'a mut conn::Connection<'d, P, A, H>,
}

impl<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial> Reply<'a, 'd, P, A, H> {
    pub(in crate::conn) const fn new(conn: &'a mut conn::Connection<'d, P, A, H>) -> Self {
        Self { conn }
    }

    pub(crate) fn discard(self, target: stream::Target) {
        self.conn
            .qpack
            .qpack_encoder
            .discard_initial(target.stream_id().get());
    }

    pub fn finish(self, target: impl Into<stream::Target>) -> Result<hold::Charge, conn::Error> {
        let conn = self.conn;
        let target = target.into();
        let prefix = frame::Prefix::Inline(inline::Bytes::new());
        let retained = prefix.retention();
        let entry = Entry::single(budget::WriteClass::Regular, prefix, Boundary::End);
        conn.queues.enqueue(target, entry)?;
        Ok(retained)
    }

    /// Admits one data chunk, returning the same owners when refused. The payload
    /// type carries its own extent proof: a nonempty `segments::Nonempty` is
    /// consumed exactly like any other payload.
    pub fn send<T: output::Payload<'d>>(
        self,
        target: impl Into<stream::Target>,
        data: T,
        boundary: Boundary,
    ) -> Result<hold::Charge, (conn::Error, T)> {
        match self.send_with::<evidence::On, _>(target.into(), (try_data(data)?, boundary)) {
            Ok([charge]) => Ok(charge),
            Err((error, (plan, _))) => Err((error, plan.into_payload())),
        }
    }

    pub(crate) fn send_with<M: release::Mode, T: write::Stage<'d>>(
        self,
        target: stream::Target,
        input: T,
    ) -> Result<M::Projection, (conn::Error, T)> {
        let conn = self.conn;
        let ([(_, input)], error) = match write::Permit::new(&mut conn.queues, [(target, input)]) {
            Ok(permit) => return Ok(permit.commit::<M>()),
            Err(rejected) => rejected.into_parts(),
        };
        let error = if conn.queues.is_pressure(&error) {
            conn.queues
                .write_budget
                .check_pending(input.charge(), input.class())
                .err()
                .unwrap_or(error)
        } else {
            error
        };
        Err((error, input))
    }
}

impl<'a, 'd, P: rules::Policy, A: rules::Push> Reply<'a, 'd, P, A, block::Plan> {
    pub fn prepare<S: field::Source>(
        self,
        target: impl Into<stream::Target>,
        fields: S,
    ) -> Result<Prepared<'a, 'd>, conn::Error> {
        let conn = self.conn;
        let target = target.into();
        let capacity = capacity::Count::new((conn.qpack.qpack_encoder.maximum() / 32) as u32);
        let (fields, _) = Section::frame(
            target,
            frame::TYPE_HEADERS,
            None,
            &mut conn.qpack.qpack_encoder,
            conn.settings.peer_settings.as_ref(),
            fields,
            Boundary::More,
        )?;
        Ok(Prepared::new(
            fields,
            &mut conn.queues,
            conn.session.qpack_encoder,
            &mut conn.qpack.pending_encoder,
            capacity,
        ))
    }
}

const _: () =
    assert!(core::mem::size_of::<Reply<'static, 'static>>() == core::mem::size_of::<usize>());
