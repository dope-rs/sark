use std::mem;

use crate::client::{CloseReason, channel, codec::Logic, mode::event::Event};
use dope::{
    core::driver::route::Identity,
    manifold::{
        client::{close, conn},
        network::conn::{egress::metadata::Queue, identity},
    },
};

use o3::{base::cell::region, buffer::storage::Shared};

#[derive(Default)]
enum Phase {
    #[default]
    Idle,
    Connecting([u8; 28]),
    Open,
    Closing(CloseReason),
}

#[derive(Default)]
#[repr(transparent)]
pub struct Status(Phase);

impl Status {
    pub(super) fn begin(&mut self, expected: [u8; 28]) {
        self.0 = Phase::Connecting(expected);
    }

    pub(super) fn open<'d, H, M: Event<'d, H, ID>, ID: Identity>(
        &mut self,
        accept: [u8; 28],
        app: &mut Logic<'_, 'd, H, M, ID>,
        id: conn::Id<'d, ID>,
        close: &impl close::Request,
        sink: Queue<'_, 'd, Shared>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let port = app.root;
        if !matches!(&self.0, Phase::Connecting(expected) if *expected == accept) {
            self.close(close, CloseReason::Protocol);
            return;
        }
        self.0 = Phase::Open;
        if matches!(
            port.shared.conn_id.bind(id, channel::Connection::Open),
            identity::Bind::Occupied
        ) {
            self.close(close, CloseReason::Local(close::LocalOrigin::Superseded));
            return;
        }
        port.shared.wake_waiter();
        port.shared.wake();
        M::open(&mut app.handler, port, id, sink, region);
    }

    pub(super) fn close(&mut self, request: &impl close::Request, reason: CloseReason) {
        let cause = reason.lifecycle();
        match &mut self.0 {
            Phase::Closing(_) => {}
            state @ (Phase::Idle | Phase::Connecting(_) | Phase::Open) => {
                *state = Phase::Closing(reason);
            }
        }
        request.request(close::Directive::reconnect(cause));
    }

    pub(super) fn take_reason(&mut self, cause: close::Reason) -> CloseReason {
        match mem::replace(&mut self.0, Phase::Idle) {
            Phase::Closing(reason) => reason,
            Phase::Idle | Phase::Connecting(_) | Phase::Open => match cause {
                close::Reason::Local(origin) => CloseReason::Local(origin),
                close::Reason::Capacity(cause) => CloseReason::Capacity(cause),
                close::Reason::EndpointRetired => CloseReason::EndpointRetired,
                close::Reason::Transport => CloseReason::Transport,
                close::Reason::Timeout(kind) => CloseReason::Timeout(kind),
                close::Reason::Protocol | close::Reason::Remote => CloseReason::Protocol,
                close::Reason::Receive(error) => CloseReason::Receive(error),
                close::Reason::Ingress(cause) => CloseReason::Ingress(cause),
                close::Reason::Egress(cause) => CloseReason::Reserve(cause),
            },
        }
    }
}

const _: () = assert!(mem::size_of::<Status>() == mem::size_of::<Phase>());
const _: () =
    assert!(mem::size_of::<Status>() <= mem::size_of::<CloseReason>() + mem::size_of::<usize>());
