use dope::core::driver::route::Identity;

use crate::client::{self, headers, mode, mode::event::Token};

pub(in crate::client) trait Receive<'d, M, ID> {
    fn start(self, req: headers::Request<'_>) -> Result<headers::Encoded, client::Error>;
    fn deliver(self, msg: client::Message<'_>);
    fn finish(self, closed: client::Closed);
}

impl<'d, H: client::Handler<'d>, ID> Receive<'d, mode::Local, ID> for (&mut H, &mut Token<'d>) {
    fn start(self, req: headers::Request<'_>) -> Result<headers::Encoded, client::Error> {
        self.0.handshake(req, self.1)
    }

    fn deliver(self, msg: client::Message<'_>) {
        self.0.message(msg, self.1);
    }

    fn finish(self, closed: client::Closed) {
        self.0.close(closed, self.1);
    }
}

impl<'d, H: client::Observer, ID> Receive<'d, mode::Observe, ID> for &mut H {
    fn start(self, req: headers::Request<'_>) -> Result<headers::Encoded, client::Error> {
        self.handshake(req)
    }

    fn deliver(self, msg: client::Message<'_>) {
        self.message(msg);
    }

    fn finish(self, closed: client::Closed) {
        self.close(closed);
    }
}

impl<'d, H: client::Egress<'d, ID>, ID: Identity> Receive<'d, mode::Egress, ID> for &mut H {
    fn start(self, req: headers::Request<'_>) -> Result<headers::Encoded, client::Error> {
        req.finish()
    }

    fn deliver(self, msg: client::Message<'_>) {
        self.message(msg);
    }

    fn finish(self, closed: client::Closed) {
        self.close(closed);
    }
}
