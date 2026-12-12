use o3::{buffer::hold, mem::slot};
use sark_core::{
    deadline::control::Transitions,
    life::{self, exchange, response::Sink},
    manifold::task::response::State,
};
use sark_http::owner::{evidence, evidence::Sink as _};

use crate::stream;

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

impl Head<'_> {
    pub(in crate::server) fn new<'a>(
        target: slot::Vacant<'a, Self>,
        state: State,
        count: Count,
    ) -> slot::Occupied<'a, Self> {
        target.insert(Self {
            pending: raw::Pending::Empty,
            state,
            linked: hold::Charge::default(),
            copied: false,
            count,
        })
    }

    pub(in crate::server) fn observe<C: Copy, M>(
        &self,
        mode: &mut M,
        exchange: exchange::Id<C, stream::Key>,
    ) where
        M: life::Mode<C, stream::Key, Observer: Transitions<stream::Key>>,
    {
        if self.copied {
            Sink::new(mode, exchange).copied(evidence::Copy::borrowed(self.pending.len()));
        }
        if M::ENABLED || <M::Observer as Transitions<stream::Key>>::ENABLED {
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
