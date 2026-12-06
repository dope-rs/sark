pub mod bind;
mod config;
pub mod failure;

pub use config::Config;

pub(super) type Environment<W, P> = dope::manifold::app::env::Bundle<dope::net::tcp::Tcp, W, P>;
pub(super) type Install<'w, ID, W, P, R> =
    dope::manifold::network::listener::Install<'w, ID, Environment<W, P>, R>;
