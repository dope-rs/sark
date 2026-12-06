use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::manifold::client::attempt::queue::mailbox;
use dope::manifold::client::{app, attempt, conn};
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;

use crate::{
    channel::{Port, Protocol, dynamic},
    config::report,
    conn::connect,
    exchange::net::PoolTag,
    session::Kind,
};

pub(crate) enum Connect<'d, ID: Identity> {
    Open(connect::Open),
    Mailbox(mailbox::Error<'d, ID>, dynamic::Outcome<'d, ID>),
}

pub(crate) trait Route<'s, 'd, ID: Identity>:
    Kind<
        'd,
        ID,
        Tag: PoolTag<'d, ID>,
        Failure: report::raw::Policy<
            <Self as Kind<'d, ID>>::Error,
            State<'d> = <Self as Kind<'d, ID>>::State,
        >,
    >
{
    type Receipt;

    fn can_wake(&self) -> bool;

    fn protocol(&self) -> &Protocol<'d, ID, Self::Tag, Self::Error, Self::Failure>;

    fn reject(
        &self,
        attempt: &attempt::Completion<'_, 'd, ID, Self::Receipt>,
        error: connect::Open,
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
    F: report::raw::Policy<terminal::Error<'w, W>>,
{
    type Receipt = ();

    fn can_wake(&self) -> bool {
        let net = &self.protocol.transport;
        !net.pool.origins.is_empty() && net.waiters.has_active()
    }

    fn protocol(&self) -> &Protocol<'d, ID, (), terminal::Error<'w, W>, F> {
        &self.protocol
    }

    fn reject(
        &self,
        _: &attempt::Completion<'_, 'd, ID, Self::Receipt>,
        error: connect::Open,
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
