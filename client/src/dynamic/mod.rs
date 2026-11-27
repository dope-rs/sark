//! Bounded, driver-owned HTTP origins discovered at request time.

use dope::core::driver::route::{Identity, KeyTag};
use dope::manifold::app::env;
use dope::manifold::client::attempt::queue;
use dope::manifold::client::conn::engine;
use dope::manifold::client::session::app::State;
use dope::manifold::timing;
use dope::net::tcp;
use dope::manifold::network::wire;
use dope::core::client;

use crate::session as conn;

pub mod channel;
pub(crate) mod dial;
mod handle;
pub mod origin;
mod raw;

pub use handle::Handle;

type Machine<'s, 'd, ID, Port> = engine::Machine<
    'd,
    'd,
    ID,
    State<'d, 'd, ID, conn::Connector<'s, ID, Port>, wire::Identity>,
    queue::Control<'s, 'd, tcp::Tcp, ID>,
    env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>,
>;

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(driver = 'd)]
#[repr(transparent)]
pub struct Connector<'s, 'd, ID: Identity = KeyTag<0>> {
    #[pin]
    #[app]
    pub(in crate::dynamic) engine:
        Machine<'s, 'd, ID, channel::Port<'d, ID>>,
}

impl<'s, 'd, ID: Identity> client::Provider<'d>
    for Connector<'s, 'd, ID>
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
        let port: &'s channel::Port<'d, ID> =
            provider.project_ref().engine.application().session().root;
        Handle { port, bound }
    }
}
