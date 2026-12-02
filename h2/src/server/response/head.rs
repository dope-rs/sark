use o3::buffer::hold;
use sark_core::{
    life::{self, exchange},
    manifold::task::response::State,
};
use sark_http::owner::{evidence, evidence::Sink as _};

use crate::{
    server::{response::Pending, state::Transitions},
    stream,
};

pub enum Count {
    Pending,
    Settled,
}

#[repr(C)]
pub struct Head<'d> {
    pub(in crate::server) pending: Pending<'d>,
    pub(in crate::server) state: State,
    pub(in crate::server) linked: hold::Charge,
    pub(in crate::server) copied: bool,
    pub(in crate::server) count: Count,
}

impl<'d> Head<'d> {
    pub(in crate::server) fn observe<C: Copy, M: Transitions<C>>(
        &self,
        mode: &mut M,
        exchange: exchange::Id<C, stream::Key>,
    ) {
        if self.copied {
            life::response::Sink::new(mode, exchange)
                .copied(evidence::Copy::borrowed(self.pending.len()));
        }
        if M::ENABLED || M::EXCHANGE_DEADLINES {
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
