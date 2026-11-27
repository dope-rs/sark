use std::{mem, ptr};
use super::*;
use sark_http::owner::evidence::Sink as _;

pub(super) fn begin<'a, 'd, M: release::Mode>(
    mut owner: slot::Vacant<'a, Pending<'d, M>>,
    state: response::State,
) -> slot::Occupied<'a, Initial<M, MaybeUninit<replies::Pending<'d>>>> {
    let place = owner.get_mut().as_mut_ptr()
        .cast::<Initial<M, MaybeUninit<replies::Pending<'d>>>>();
    // repr(C), and MaybeUninit<R> has exactly R's layout. Only the actual
    // Copy metadata is initialized; the reply field remains unpublished.
    unsafe {
        ptr::addr_of_mut!((*place).body_bytes).write(0);
        ptr::addr_of_mut!((*place).linked).write(M::Projection::default());
        ptr::addr_of_mut!((*place).copied).write(false);
        ptr::addr_of_mut!((*place).state).write(state);
    }
    mem::forget(owner);
    unsafe { slot::Vacant::new(&mut *place.cast::<MaybeUninit<_>>()).assume_init() }
}

pub(super) fn commit<'a, 'd, M: release::Mode, P: rules::Policy>(
    owner: slot::Occupied<'a, Initial<M, MaybeUninit<replies::Pending<'d>>>>,
    prepared: replies::Prepared<'_, 'd, P>,
    body: Option<replies::Data<'d>>,
    boundary: Boundary,
) -> Result<slot::Occupied<'a, Pending<'d, M>>, conn::Error> {
    let mut vacant = owner.into_uninit();
    let place = vacant.get_mut().as_mut_ptr();
    let reply = unsafe { ptr::addr_of_mut!((*place).reply) };
    mem::forget(vacant);
    let pending = prepared.defer(body, boundary)?;
    let reply = unsafe { slot::Vacant::new(&mut *reply) }.insert(pending);
    mem::forget(reply.into_uninit());
    // The original metadata and this exact reply field are now initialized.
    Ok(unsafe {
        slot::Vacant::new(&mut *place.cast::<MaybeUninit<Pending<'d, M>>>()).assume_init()
    })
}

impl<'d, M: release::Mode> Pending<'d, M> {
    pub(in crate::manifold) fn send<'a, P: rules::Policy, C: Copy, O>(
        owner: slot::Occupied<'a, Self>,
        conn: &mut conn::Connection<'d, P>,
        id: requests::Id,
        life: &mut O,
        flow: life::exchange::Id<C, StreamId>,
    ) -> Result<ControlFlow<slot::Occupied<'a, Self>, response::State>, conn::Error>
    where
        O: life::Mode<C, StreamId, Retention = M>,
    {
        let mut vacant = owner.into_uninit();
        let place = vacant.get_mut().as_mut_ptr();
        let reply = unsafe { ptr::addr_of_mut!((*place).reply) };
        mem::forget(vacant);
        let reply = unsafe {
            slot::Vacant::new(&mut *reply.cast::<MaybeUninit<replies::Pending<'d>>>()).assume_init()
        };
        let sent = replies::Pending::send::<M, _, _>(reply, conn.reply(), id.target())?;
        match sent {
            ControlFlow::Break(reply) => {
                mem::forget(reply.into_uninit());
                Ok(ControlFlow::Break(unsafe {
                    slot::Vacant::new(&mut *place.cast::<MaybeUninit<Self>>()).assume_init()
                }))
            }
            ControlFlow::Continue(charge) => {
                let body_bytes = unsafe { ptr::addr_of!((*place).body_bytes).read() };
                let copied = unsafe { ptr::addr_of!((*place).copied).read() };
                let linked = unsafe { ptr::addr_of!((*place).linked).read() };
                let state = unsafe { ptr::addr_of!((*place).state).read() };
                if O::ENABLED && copied {
                    sark_core::life::response::Sink::new(life, flow)
                        .copied(evidence::Copy::borrowed(body_bytes));
                }
                life.response_committed(flow, body_bytes, charge, linked);
                Ok(ControlFlow::Continue(state))
            }
        }
    }

    pub(in crate::manifold) fn discard<P: rules::Policy>(
        owner: slot::Occupied<'_, Self>,
        conn: &mut conn::Connection<'d, P>,
        id: requests::Id,
    ) {
        let mut vacant = owner.into_uninit();
        let place = vacant.get_mut().as_mut_ptr();
        let reply = unsafe { ptr::addr_of_mut!((*place).reply) };
        mem::forget(vacant);
        let reply = unsafe {
            slot::Vacant::new(&mut *reply.cast::<MaybeUninit<replies::Pending<'d>>>()).assume_init()
        };
        replies::Pending::discard(reply, conn.reply(), id.target());
    }
}
