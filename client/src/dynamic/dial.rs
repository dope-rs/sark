use std::task;

use dope::{
    core::{driver::route::Identity, io::socket::option},
    manifold::client::{
        attempt::{self, queue},
        conn,
    },
    net::tcp,
};
use dope_fiber::{abi, context};
use o3::depot::arena::slab::Vacancy;
use queue::mailbox::{self, Error};
use crate::connect;

use crate::dynamic::{channel, origin};

pub(crate) struct Dial<'app, 'd, ID: Identity> {
    port: &'app channel::Port<'d, ID>,
    state: Option<
        mailbox::Lease<
            'app,
            'd,
            tcp::Tcp,
            origin::Index<ID>,
            channel::Outcome<'d, ID>,
            ID,
        >,
    >,
}

pub(crate) enum Start<'app, 'd, ID: Identity> {
    Ready(Dial<'app, 'd, ID>),
    Pending(origin::Key<'app, ID>),
}

impl<'app, 'd, ID: Identity> Dial<'app, 'd, ID> {
    pub(crate) fn try_start(
        port: &'app channel::Port<'d, ID>,
        origin: origin::Key<'app, ID>,
    ) -> Result<Start<'app, 'd, ID>, connect::Error<Error<'d, ID>>> {
        let vacant = match port.pending.try_reserve() {
            Ok(vacant) => vacant,
            Err(Error::Queue(Vacancy::Full)) => return Ok(Start::Pending(origin)),
            Err(error) => return Err(connect::Error::Mailbox(error)),
        };
        let attempt = vacant.start(
            origin.index(),
            attempt::StreamTarget::new(origin.address(), option::Set::EMPTY),
        );
        Ok(Start::Ready(Self {
            port,
            state: Some(attempt),
        }))
    }
}

impl<ID: Identity> Drop for Dial<'_, '_, ID> {
    fn drop(&mut self) {
        let Some(attempt) = self.state.take() else {
            return;
        };
        if let mailbox::Cancellation::Settled(outcome) = attempt.cancel() {
            self.port.reclaim(outcome);
        }
    }
}

impl<'app, 'd, ID: Identity> abi::Fiber<'d>
    for Dial<'app, 'd, ID>
{
    type Output = Result<
        (queue::Lease<'app, 'd, tcp::Tcp, ID>, conn::Id<'d, ID>),
        connect::Error<Error<'d, ID>>,
    >;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let Some(attempt) = this.state.take() else {
            return task::Poll::Pending;
        };
        match attempt.poll(context.as_ref().completion()) {
            mailbox::Poll::Ready(channel::Outcome::Connected(conn), attempt) => {
                task::Poll::Ready(Ok((attempt, conn)))
            }
            mailbox::Poll::Ready(channel::Outcome::Failed(error), attempt) => {
                attempt.cancel();
                task::Poll::Ready(Err(error.into()))
            }
            mailbox::Poll::Pending(attempt) => {
                this.state = Some(attempt);
                task::Poll::Pending
            }
        }
    }
}
