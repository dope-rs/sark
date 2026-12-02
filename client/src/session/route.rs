use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::manifold::client::attempt::queue::mailbox;
use dope::manifold::client::{app, attempt, conn};
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;
use dope::net::tcp;
use o3::base::cell::region;

use crate::{
    channel::Port,
    config::report,
    dynamic::{channel, origin},
    exchange::{
        net::{self, PoolTag},
        protocol::Protocol,
        reuse,
    },
    session::Kind,
};

pub(crate) enum Connect<'d, ID: Identity> {
    Open(net::Open),
    Mailbox(mailbox::Error<'d, ID>, channel::Outcome<'d, ID>),
}

pub(crate) trait Route<'s, 'd, ID: Identity>:
    Kind<
        'd,
        ID,
        Tag: PoolTag<'d, ID>,
        Failure: report::Policy<
            <Self as Kind<'d, ID>>::Error,
            State<'d> = <Self as Kind<'d, ID>>::State,
        >,
    >
{
    type Receipt;

    fn can_wake(&self, region: &region::Token<region::Identity<'d>>) -> bool;

    fn protocol(&self) -> &Protocol<'d, ID, Self::Tag, Self::Error, Self::Failure>;

    fn reject(
        &self,
        attempt: &attempt::Completion<'_, 'd, ID, Self::Receipt>,
        error: net::Open,
    ) -> app::Admission;

    fn try_connect(
        &self,
        attempt: attempt::Completion<'_, 'd, ID, Self::Receipt>,
        conn: conn::Id<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Connect<'d, ID>>;
}

impl<'s, 'w, 'd, ID: Identity, W: wire::Spec + 'w, F: 'w> Route<'s, 'd, ID>
    for Port<'w, 'd, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Receipt = ();

    fn can_wake(&self, region: &region::Token<region::Identity<'d>>) -> bool {
        let net = &self.protocol.transport;
        net.pool.directory.ready.has_ready(region) && net.waiters.has_active()
    }

    fn protocol(&self) -> &Protocol<'d, ID, (), terminal::Error<'w, W>, F> {
        &self.protocol
    }

    fn reject(
        &self,
        _: &attempt::Completion<'_, 'd, ID, Self::Receipt>,
        error: net::Open,
    ) -> app::Admission {
        app::Admission::Rejected(error.close())
    }

    fn try_connect(
        &self,
        _: attempt::Completion<'_, 'd, ID, Self::Receipt>,
        conn: conn::Id<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Connect<'d, ID>> {
        self.protocol
            .transport
            .note_connect(driver, conn)
            .map_err(Connect::Open)
    }
}

impl<'s, 'd: 's, ID: Identity + 's> Route<'s, 'd, ID> for channel::Port<'d, ID> {
    type Receipt =
        &'s mailbox::Domain<'d, tcp::Tcp, origin::Index<ID>, channel::Outcome<'d, ID>, ID>;

    fn can_wake(&self, _: &region::Token<region::Identity<'d>>) -> bool {
        let source = &self.pending;
        (source.has_room() || source.is_exhausted()) && self.protocol.transport.waiters.has_active()
    }

    fn protocol(&self) -> &Protocol<'d, ID, Self::Tag> {
        &self.protocol
    }

    fn reject(
        &self,
        attempt: &attempt::Completion<'_, 'd, ID, Self::Receipt>,
        error: net::Open,
    ) -> app::Admission {
        self.fail(attempt, channel::Failure::Activation(error));
        app::Admission::Rejected(error.close())
    }

    fn try_connect(
        &self,
        attempt: attempt::Completion<'_, 'd, ID, Self::Receipt>,
        conn: conn::Id<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Connect<'d, ID>> {
        let transport = &self.protocol.transport;
        let reserve = match transport.pool.try_connect(conn) {
            Ok(reserve) => reserve,
            Err(error) => {
                self.fail(&attempt, channel::Failure::Activation(error));
                return Err(Connect::Open(error));
            }
        };
        let (origin, waiter) = attempt
            .try_settle(channel::Outcome::Connected(conn))
            .map_err(|(cause, outcome)| Connect::Mailbox(cause, outcome))?;
        transport.pool.connect(
            reserve,
            driver.region_token(),
            origin,
            reuse::Admission::Reserved,
        );
        transport.waiters.wake(origin);
        transport.waiters.wake_io();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
        Ok(())
    }
}
