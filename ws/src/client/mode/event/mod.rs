use dope::manifold::network::conn::egress::metadata::Queue;
use dope::{core::driver::route::Identity, manifold::client::conn};
use o3::{base::cell::region, buffer::storage};

use crate::client::{self, channel, headers, mode, send};

mod receive;

use receive::Receive;

type Token<'d> = region::Token<region::Identity<'d>>;

pub(in crate::client) trait Event<'d, H, ID: Identity>: Sized {
    fn receiver<'a>(handler: &'a mut H, region: &'a mut Token<'d>) -> impl Receive<'d, Self, ID>;

    fn handshake(
        handler: &mut H,
        req: headers::Request<'_>,
        region: &mut Token<'d>,
    ) -> Result<headers::Encoded, client::Error> {
        Self::receiver(handler, region).start(req)
    }

    fn open(
        handler: &mut H,
        port: &channel::Port<'d, ID>,
        id: conn::Id<'d, ID>,
        sink: Queue<'_, 'd, storage::Shared>,
        region: &mut Token<'d>,
    );

    fn message(handler: &mut H, msg: client::Message<'_>, region: &mut Token<'d>) {
        Self::receiver(handler, region).deliver(msg);
    }

    fn close(handler: &mut H, closed: client::Closed, region: &mut Token<'d>) {
        Self::receiver(handler, region).finish(closed);
    }
}

impl<'d, H: client::Handler<'d>, ID: Identity> Event<'d, H, ID> for mode::Local {
    fn receiver<'a>(handler: &'a mut H, region: &'a mut Token<'d>) -> impl Receive<'d, Self, ID> {
        (handler, region)
    }

    fn open(
        handler: &mut H,
        _: &channel::Port<'d, ID>,
        _: conn::Id<'d, ID>,
        _: Queue<'_, 'd, storage::Shared>,
        region: &mut Token<'d>,
    ) {
        handler.open(region);
    }
}

impl<'d, H: client::Observer, ID: Identity> Event<'d, H, ID> for mode::Observe {
    fn receiver<'a>(handler: &'a mut H, _: &'a mut Token<'d>) -> impl Receive<'d, Self, ID> {
        handler
    }

    fn open(
        handler: &mut H,
        _: &channel::Port<'d, ID>,
        _: conn::Id<'d, ID>,
        _: Queue<'_, 'd, storage::Shared>,
        _: &mut Token<'d>,
    ) {
        handler.open();
    }
}

impl<'d, H: client::Egress<'d, ID>, ID: Identity> Event<'d, H, ID> for mode::Egress {
    fn receiver<'a>(handler: &'a mut H, _: &'a mut Token<'d>) -> impl Receive<'d, Self, ID> {
        handler
    }

    fn open(
        handler: &mut H,
        port: &channel::Port<'d, ID>,
        id: conn::Id<'d, ID>,
        sink: Queue<'_, 'd, storage::Shared>,
        region: &mut Token<'d>,
    ) {
        let mut sender = send::Sender::new(id, sink, port, region);
        handler.open(&mut sender);
    }
}
