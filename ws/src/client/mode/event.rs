use dope::{
    core::driver::route::Identity,
    manifold::{client::conn, network::connection::egress},
};
use o3::{
    base::cell::{local::Access, region},
    buffer::storage,
};

use crate::client::{self, channel, headers, mode, send};

pub(in crate::client) trait Event<'d, H, ID: Identity> {
    fn handshake(
        handler: &mut H,
        req: headers::Request<'_>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<headers::Encoded, client::Error>;

    fn open(
        handler: &mut H,
        port: &channel::Port<'d, ID>,
        id: conn::Id<'d, ID>,
        sink: egress::Queue<'_, 'd, storage::Shared>,
        region: &mut region::Token<region::Identity<'d>>,
    );

    fn message(
        handler: &mut H,
        msg: client::Message<'_>,
        region: &mut region::Token<region::Identity<'d>>,
    );

    fn close(
        handler: &mut H,
        closed: client::Closed,
        region: &mut region::Token<region::Identity<'d>>,
    );
}

impl<'d, H: client::Handler<'d>, ID: Identity> Event<'d, H, ID> for mode::Local {
    fn handshake(
        handler: &mut H,
        req: headers::Request<'_>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<headers::Encoded, client::Error> {
        handler.handshake(req, Access::new(region))
    }

    fn open(
        handler: &mut H,
        _: &channel::Port<'d, ID>,
        _: conn::Id<'d, ID>,
        _: egress::Queue<'_, 'd, storage::Shared>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        handler.open(Access::new(region));
    }

    fn message(
        handler: &mut H,
        msg: client::Message<'_>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        handler.message(msg, Access::new(region));
    }

    fn close(
        handler: &mut H,
        closed: client::Closed,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        handler.close(closed, Access::new(region));
    }
}

impl<'d, H: client::Observer, ID: Identity> Event<'d, H, ID> for mode::Observe {
    fn handshake(
        handler: &mut H,
        req: headers::Request<'_>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<headers::Encoded, client::Error> {
        handler.handshake(req)
    }

    fn open(
        handler: &mut H,
        _: &channel::Port<'d, ID>,
        _: conn::Id<'d, ID>,
        _: egress::Queue<'_, 'd, storage::Shared>,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        handler.open();
    }

    fn message(
        handler: &mut H,
        msg: client::Message<'_>,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        handler.message(msg);
    }

    fn close(handler: &mut H, closed: client::Closed, _: &mut region::Token<region::Identity<'d>>) {
        handler.close(closed);
    }
}

impl<'d, H: client::Egress<'d, ID>, ID: Identity> Event<'d, H, ID> for mode::Egress {
    fn handshake(
        _: &mut H,
        req: headers::Request<'_>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<headers::Encoded, client::Error> {
        req.finish()
    }

    fn open(
        handler: &mut H,
        port: &channel::Port<'d, ID>,
        id: conn::Id<'d, ID>,
        sink: egress::Queue<'_, 'd, storage::Shared>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let mut sender = send::Sender::new(id, sink, port, region);
        handler.open(&mut sender);
    }

    fn message(
        handler: &mut H,
        msg: client::Message<'_>,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        handler.message(msg);
    }

    fn close(handler: &mut H, closed: client::Closed, _: &mut region::Token<region::Identity<'d>>) {
        handler.close(closed);
    }
}
