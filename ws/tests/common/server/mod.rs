use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::executor;
use dope::core::executor::session;
use dope::core::io::socket;
use dope::manifold::app::{env, receive};
use dope::manifold::network::listener::topology::Layout;
use dope::manifold::network::listener::{config, handler};
use dope::manifold::network::{listener, wire};
use dope::manifold::timing::Throughput;
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::harness::GUARD;
use sark_ws::server::{self, app};

pub mod eof;

#[derive(Debug)]
pub enum Build {
    Config(server::ConfigError),
    Layout(errors::Claim),
}

pub fn try_new<H: app::Sink>(
    config: server::Config,
    handler: H,
) -> Result<(config::Prepared<tcp::Tcp>, app::App<H>, settings::Config), Build> {
    let (config, app) = config.prepare(handler).map_err(Build::Config)?;
    let layout = layout(&config).map_err(Build::Layout)?;
    Ok((config, app, layout))
}

pub fn layout(config: &config::Prepared<tcp::Tcp>) -> Result<settings::Config, errors::Claim> {
    Needs::from_tree(&Layout::<KeyTag<0>, receive::Coupled>::new(
        config.connections(),
    ))
    .and_then(|needs| needs.resolve::<Throughput>())
}

pub fn run<A, C, Report: dope::core::io::Report>(
    config: config::Prepared<tcp::Tcp>,
    app: A,
    bound: socket::Listener,
    layout: settings::Config,
    context: C,
    body: impl for<'watch, 'app, 'env, 'd> FnOnce(
        &mut session::App<
            'app,
            'env,
            'd,
            listener::Listener<
                'watch,
                'd,
                'd,
                KeyTag<0>,
                A,
                env::Bundle<tcp::Tcp, wire::Identity, Throughput>,
            >,
            Report,
            C::Shutdown,
        >,
        listener::Wait<'watch, 'd>,
    ),
    policy: &mut Report,
) where
    C: executor::Build,
    <C::Shutdown as executor::Startup>::Error: std::fmt::Debug,
    for<'d> A:
        handler::Application<'d, 'd, KeyTag<0>, Wire = wire::Identity, Input = receive::Coupled>,
{
    let generation = match context.try_build(layout) {
        Ok(generation) => Ok(generation),
        Err(ref error) => Err(error.kind()),
    }
    .expect("driver creation");
    let result = generation.run(
        (),
        (),
        |(), _, core| {
            let install = listener::Install::<
                KeyTag<0>,
                env::Bundle<tcp::Tcp, wire::Identity, Throughput>,
                _,
            >::new(config, wire::Identity)
            .with_bound(Some(bound));
            let hash = HashState::new(&core.driver(), listener::Domain::for_listener(0));
            let prepared = install
                .prepare(hash, &mut core.driver())
                .expect("listener preparation");
            let mut watch = listener::Watch::new();
            let (watch_ref, wait) = watch.split();
            let native = prepared
                .build(app, watch_ref, &mut core.driver())
                .expect("listener build");
            let result = core.with_quiesce(native, GUARD, |app| body(app, wait));
            assert!(watch.error().is_none(), "listener accept");
            result
                .as_ref()
                .map_err(session::Error::cause)
                .expect("listener session");
            result.ok().expect("checked listener session")
        },
        policy,
    );
    result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    result.ok().expect("checked driver retirement")
}
