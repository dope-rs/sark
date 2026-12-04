use crate::{
    conn::{
        self,
        io::{Prepared, replies},
    },
    manifold::requests,
};
use dope_quic::{
    stream::{release, send::Buffer},
    wire::stream,
};
use o3::{
    buffer::{hold, hold::evidence::Off, resident, segments, storage},
    mem::slot,
};
use sark_core::{
    life::{self, exchange, response::Sink},
    manifold::{stream::Boundary, task::response},
};
use sark_http::{
    field::metadata::{block::Plan, section::rules},
    owner::evidence::{self, Sink as _},
    payload::response::Destination,
};
use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    ptr,
};

pub(super) struct Initial<M: release::Mode> {
    pub(super) body_bytes: usize,
    pub(super) linked: M::Projection,
    copied: bool,
    pub(super) state: response::State,
}

pub struct Pending<'d, M: release::Mode = Off> {
    initial: Initial<M>,
    reply: replies::Pending<'d>,
}

impl<M: release::Mode> Initial<M> {
    fn new(state: response::State) -> Self {
        Self {
            body_bytes: 0,
            linked: M::Projection::default(),
            copied: false,
            state,
        }
    }
}

impl<'place, 'd, M: release::Mode, S> Destination<'place, 'd, S, Infallible> for Initial<M>
where
    Self: 'place,
{
    type Place = &'place mut Self;
    type Stored = Option<Buffer<'d>>;

    fn empty(_: Self::Place) -> Self::Stored {
        None
    }

    fn owned(_: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        Some(Buffer::Owned(body.into_storage()))
    }

    fn allocated(output: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        if M::ENABLED {
            output.linked = hold::Charge::default().into();
        }
        Some(Buffer::Allocated(body.into_storage()))
    }

    fn shared<const COPIED: bool>(
        output: Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored {
        if COPIED {
            output.copied = true;
        } else if M::ENABLED {
            output.linked = hold::Charge::default().into();
        }
        Some(Buffer::from(
            segments::raw::Data::<'d, (), Infallible>::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(body)),
        ))
    }

    fn retained<const INPUT: bool>(
        output: Self::Place,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if M::ENABLED {
            output.linked = if INPUT {
                body.charge().into()
            } else {
                hold::Charge::default().into()
            };
        }
        Some(Buffer::from(body))
    }

    fn fixed<const DEFERRED: bool>(
        _: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        Some(Buffer::from(
            segments::raw::Data::<'d, (), Infallible>::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(body)),
        ))
    }
}

pub(super) struct Output<'a, 'd, M: release::Mode> {
    owner: slot::raw::Vacant<'a, Pending<'d, M>>,
}

impl<'a, 'd, M: release::Mode> Output<'a, 'd, M> {
    pub(super) fn new(
        mut owner: slot::raw::Vacant<'a, Pending<'d, M>>,
        state: response::State,
    ) -> Self {
        // SAFETY: the vacancy exclusively owns this metadata field.
        unsafe {
            ptr::addr_of_mut!((*owner.get_mut().as_mut_ptr()).initial).write(Initial::new(state))
        };
        Self { owner }
    }

    pub(super) fn initial(&mut self) -> &mut Initial<M> {
        // SAFETY: construction initialized this field; the output is still unpublished.
        unsafe { &mut *ptr::addr_of_mut!((*self.owner.get_mut().as_mut_ptr()).initial) }
    }

    pub(super) fn finish(
        self,
        prepared: Prepared<'_, 'd>,
        body: Option<Buffer<'d>>,
        boundary: Boundary,
    ) -> Result<slot::Occupied<'a, Pending<'d, M>>, conn::Error> {
        let body = match body {
            Some(body) => match replies::Data::try_new(body) {
                Ok(body) => Some(body),
                Err((error, _)) => {
                    prepared.discard();
                    return Err(conn::Error::Reply(error));
                }
            },
            None => None,
        };
        let mut owner = self.owner;
        let place = owner.get_mut().as_mut_ptr();
        // SAFETY: metadata is initialized; this disjoint reply field remains vacant.
        let reply = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*place).reply).cast::<MaybeUninit<replies::Pending<'d>>>(),
            )
        };
        let reply = prepared.defer(body, boundary, reply)?;
        mem::forget(reply.into_uninit());
        // SAFETY: both fields are initialized and the temporary field owner is disarmed.
        Ok(unsafe { owner.assume_init() })
    }
}

impl<'d, M: release::Mode> Pending<'d, M> {
    pub(in crate::manifold) fn send<'a, P: rules::Policy, C: Copy, O>(
        owner: slot::Occupied<'a, Self>,
        conn: &mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        id: requests::Id,
        life: &mut O,
        flow: exchange::Id<C, stream::Id>,
    ) -> Result<ControlFlow<slot::Occupied<'a, Self>, response::State>, conn::Error>
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        let mut vacant = owner.into_uninit();
        let place = vacant.get_mut().as_mut_ptr();
        let reply = unsafe { ptr::addr_of_mut!((*place).reply) };
        mem::forget(vacant);
        let reply = unsafe {
            slot::raw::Vacant::new(&mut *reply.cast::<mem::MaybeUninit<replies::Pending<'d>>>())
                .assume_init()
        };
        let sent = replies::Pending::send::<M, _, _, _>(reply, conn.reply(), id.target())?;
        match sent {
            ControlFlow::Break(reply) => {
                mem::forget(reply.into_uninit());
                Ok(ControlFlow::Break(unsafe {
                    slot::raw::Vacant::new(&mut *place.cast::<mem::MaybeUninit<Self>>())
                        .assume_init()
                }))
            }
            ControlFlow::Continue(charge) => {
                let bytes = unsafe { ptr::addr_of!((*place).initial.body_bytes).read() };
                let copied = unsafe { ptr::addr_of!((*place).initial.copied).read() };
                let linked = unsafe { ptr::addr_of!((*place).initial.linked).read() };
                let state = unsafe { ptr::addr_of!((*place).initial.state).read() };
                if O::ENABLED && copied {
                    Sink::new(life, flow).copied(evidence::Copy::borrowed(bytes));
                }
                if O::ENABLED {
                    life.observe(life::Event::ResponseCommitted {
                        exchange: flow,
                        body_bytes: bytes,
                        charge: charge.into(),
                        linked: linked.into(),
                    });
                }
                Ok(ControlFlow::Continue(state))
            }
        }
    }

    pub(in crate::manifold) fn discard<P: rules::Policy>(
        owner: slot::Occupied<'_, Self>,
        conn: &mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        id: requests::Id,
    ) {
        let mut vacant = owner.into_uninit();
        let place = vacant.get_mut().as_mut_ptr();
        let reply = unsafe { ptr::addr_of_mut!((*place).reply) };
        mem::forget(vacant);
        let reply = unsafe {
            slot::raw::Vacant::new(&mut *reply.cast::<mem::MaybeUninit<replies::Pending<'d>>>())
                .assume_init()
        };
        replies::Pending::discard(reply, conn.reply(), id.target());
    }
}
