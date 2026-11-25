use o3::{
    buffer::{hold, resident},
};
use sark_core::{
    life::{self, exchange},
    manifold::task::response::State,
};
use sark_http::{
    field::metadata::section::rules,
    owner::{evidence, evidence::Sink as _},
};

use crate::{
    conn::{event, machine},
    server::{response::Pending, state::Transitions},
    stream,
};

pub(in crate::server) enum Count {
    Pending,
    Settled,
}

#[repr(C)]
pub(in crate::server) struct Head<'d> {
    pub(in crate::server) pending: Pending<'d>,
    pub(in crate::server) state: State,
    pub(in crate::server) linked: hold::Charge,
    pub(in crate::server) copied: bool,
    pub(in crate::server) count: Count,
}

pub(in crate::server) struct Staged<'a, 'd, F: rules::Policy, E: event::Evidence> {
    pub(in crate::server) connection: &'a mut machine::Connection<
        crate::ServerRole, F, resident::Shared<'d>, rules::RejectPush, E,
    >,
    pub(in crate::server) stream: stream::Key,
}

impl<F: rules::Policy, E: event::Evidence> Drop for Staged<'_, '_, F, E> {
    fn drop(&mut self) {
        self.connection.streams().headers().discard(self.stream);
    }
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

