use super::*;
use sark_http::owner::evidence::Sink as _;
use std::{mem, ptr};

pub(in crate::manifold) fn begin<'loan, 'a, 'd, M: release::Mode>(
    owner: &'loan mut slot::raw::Vacant<'a, Pending<'d, M>>,
    state: response::State,
) -> &'loan mut Initial<M> {
    let place = owner.get_mut().as_mut_ptr();
    // SAFETY: the vacant root owns this metadata field; its short loan excludes publication.
    unsafe {
        let initial = ptr::addr_of_mut!((*place).initial);
        initial.write(Initial::new(state));
        &mut *initial
    }
}

/// # Safety
/// This exact vacancy's initial field was initialized by begin and its loan has ended.
pub(in crate::manifold) unsafe fn commit<'a, 'd, M: release::Mode>(
    mut owner: slot::raw::Vacant<'a, Pending<'d, M>>,
    reply: replies::Pending<'d>,
) -> slot::Occupied<'a, Pending<'d, M>> {
    let place = owner.get_mut().as_mut_ptr();
    unsafe {
        ptr::addr_of_mut!((*place).reply).write(reply);
        owner.assume_init()
    }
}

impl<'d, M: release::Mode> Pending<'d, M> {
    pub(in crate::manifold) fn send<'a, P: rules::Policy, C: Copy, O>(
        owner: slot::Occupied<'a, Self>,
        conn: &mut conn::Connection<
            'd,
            P,
            sark_http::field::metadata::section::rules::RejectPush,
            sark_http::field::metadata::block::Plan,
        >,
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
            slot::raw::Vacant::new(&mut *reply.cast::<mem::MaybeUninit<replies::Pending<'d>>>())
                .assume_init()
        };
        let sent = replies::Pending::send::<M, _, _, _>(reply, conn.reply(), id.target())?;
        match sent {
            ControlFlow::Break(reply) => {
                mem::forget(reply.into_uninit());
                Ok(ControlFlow::Break(unsafe {
                    slot::raw::Vacant::new(&mut *place.cast::<mem::MaybeUninit<Self>>()).assume_init()
                }))
            }
            ControlFlow::Continue(charge) => {
                let body_bytes = unsafe { ptr::addr_of!((*place).initial.body_bytes).read() };
                let copied = unsafe { ptr::addr_of!((*place).initial.copied).read() };
                let linked = unsafe { ptr::addr_of!((*place).initial.linked).read() };
                let state = unsafe { ptr::addr_of!((*place).initial.state).read() };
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
        conn: &mut conn::Connection<
            'd,
            P,
            sark_http::field::metadata::section::rules::RejectPush,
            sark_http::field::metadata::block::Plan,
        >,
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
