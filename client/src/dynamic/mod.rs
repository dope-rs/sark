//! Bounded, driver-owned HTTP origins discovered at request time.

use dope::core::client;
use dope::core::driver::route::{Identity, KeyTag};
use dope::manifold::app::env;
use dope::manifold::client::attempt::queue;
use dope::manifold::client::conn::engine;
use dope::manifold::network::wire;
use dope::manifold::timing;
use dope::net::tcp;

use crate::session;

pub mod channel;
mod handle;
pub mod origin;
mod raw;

pub use handle::Handle;

pub type Connector<'s, 'd, ID = KeyTag<0>> = engine::Machine<
    'd,
    'd,
    ID,
    session::Connector<'s, ID, channel::Port<'d, ID>>,
    &'s queue::mailbox::Domain<'d, tcp::Tcp, origin::Index<ID>, channel::Outcome<'d, ID>, ID>,
    env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>,
>;

impl<'s, 'd, ID: Identity> client::Provider<'d>
    for session::Connector<'s, ID, channel::Port<'d, ID>>
{
    type Client<'app>
        = Handle<'app, 'd, Self, ID>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (provider, bound) = context.into_parts();
        let port: &'s channel::Port<'d, ID> = provider.get_ref().root;
        Handle { port, bound }
    }
}
