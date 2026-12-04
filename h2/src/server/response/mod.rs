use std::ptr;

use o3::{buffer::hold, mem::slot};
use sark_core::{
    life::{self, exchange, response::Sink},
    manifold::task::response::State,
};
use sark_http::owner::{evidence, evidence::Sink as _};

use crate::{server::task::timers::Transitions, stream};

pub mod active;
pub mod encode;
pub mod guard;
pub mod opening;
pub mod raw;

pub enum Count {
    Pending,
    Settled,
}

#[repr(C)]
pub struct Head<'d> {
    pub(in crate::server) pending: raw::Pending<'d>,
    pub(in crate::server) state: State,
    pub(in crate::server) linked: hold::Charge,
    pub(in crate::server) copied: bool,
    pub(in crate::server) count: Count,
}

impl<'d> Head<'d> {
    pub(in crate::server) fn new<'a>(
        mut target: slot::raw::Vacant<'a, Self>,
        state: State,
        count: Count,
    ) -> slot::Occupied<'a, Self> {
        let dest = target.get_mut().as_mut_ptr();
        // SAFETY: the caller's vacancy retains this exact final head field exclusively.
        unsafe {
            ptr::addr_of_mut!((*dest).pending).write(raw::Pending::empty());
            ptr::addr_of_mut!((*dest).state).write(state);
            ptr::addr_of_mut!((*dest).linked).write(hold::Charge::default());
            ptr::addr_of_mut!((*dest).copied).write(false);
            ptr::addr_of_mut!((*dest).count).write(count);
            target.assume_init()
        }
    }

    pub(in crate::server) fn take(head: slot::Occupied<'_, Self>) -> raw::Pending<'d> {
        let mut vacant = head.into_uninit();
        // SAFETY: Pending is initialized; the other Head fields have no destructor.
        unsafe { ptr::addr_of!((*vacant.get_mut().as_mut_ptr()).pending).read() }
    }

    pub(in crate::server) fn observe<C: Copy, M>(
        &self,
        mode: &mut M,
        exchange: exchange::Id<C, stream::Key>,
    ) where
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        if self.copied {
            Sink::new(mode, exchange).copied(evidence::Copy::borrowed(self.pending.len()));
        }
        if M::ENABLED || <M::Observer as Transitions>::ENABLED {
            let charge = if M::ENABLED {
                self.pending.retention()
            } else {
                hold::Charge::default()
            };
            mode.observe(life::Event::ResponseCommitted {
                exchange,
                body_bytes: charge.logical_bytes,
                charge,
                linked: self.linked,
            });
        }
    }
}
