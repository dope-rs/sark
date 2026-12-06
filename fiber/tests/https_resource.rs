use dope_tls::rustls;
pub mod common;

use std::cell::Cell;

use common::{
    client::{
        Shutdown,
        runtime::sockets::{self, Receive as _},
    },
    server,
    support::{self, Mode, resource},
};
use dope::core::BranchError;
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::driver::storage;
use dope::core::executor::Build as _;
use dope::manifold::network::wire;
use dope::manifold::timing::interval::Component;
use dope::manifold::{BuildError, app::creation};
use dope_tls::tls::{self, endpoint};
use sark_fiber::Throughput;
use sark_h1::server::{listener::bind, run::prepare};
use sark_http::field::date;

type InstallError = BranchError<creation::Error, BuildError<bind::Error>>;

#[test]
fn preserves_resource() {
    let hello = (200, b"hello".as_slice());

    for mode in [Mode::Plain, Mode::Tls] {
        let (harness, server) = server::Plan::isolated().expect("isolated listener");
        match mode {
            Mode::Plain => harness
                .run(
                    move |context, listener| {
                        let plan = server.with_bound(listener);
                        let clock = date::Clock::new().map_err(BranchError::First)?;
                        let failures = Cell::new(Vec::new());
                        let state = server::State(&failures);
                        let layout =
                            Needs::from_tree(&(Component::<KeyTag<2>>::every_second(), &plan))
                                .and_then(|needs| needs.resolve::<Throughput>())
                                .map_err(BranchError::Second)?;
                        let mut reports = server::Plan::reports(layout);
                        context.run(
                            layout,
                            (),
                            (plan, &state, &clock),
                            &mut reports,
                            |(plan, state, clock), _, session| {
                                let tick = resource::Tick::try_new(session.driver())
                                    .map_err(BranchError::First)?;
                                tick.try_serve::<wire::Identity, _>(
                                    plan,
                                    wire::Identity,
                                    state,
                                    clock,
                                    session,
                                )
                                .map_err(InstallError::Second)
                            },
                            |native| {
                                native
                                    .expect("resource driver")
                                    .expect("interval and HTTP installation")
                            },
                        );
                        Shutdown.try_observe(reports).expect("native reclamation");
                        let failures = failures.into_inner();
                        assert!(
                            failures.is_empty(),
                            "plaintext listener failures: {failures:?}"
                        );
                        Ok::<(), BranchError<date::Error, errors::Claim>>(())
                    },
                    |bind| {
                        let mut client = sockets::Plain::connect(bind)?;
                        client.request("/hello", bind)?;
                        assert_eq!(client.response()?.parts(), hello);
                        Ok::<_, sockets::Error>(())
                    },
                )
                .expect("plaintext resource harness"),
            Mode::Tls => harness
                .run(
                    move |context, listener| {
                        let config = support::KEYS
                            .try_server([], None)
                            .expect("TLS server config");
                        let wire = endpoint::Config::from(config);
                        let plan = server.with_bound(listener);
                        let owner = plan
                            .owner::<tls::Tls<rustls::ServerConnection>>()
                            .map_err(|error| BranchError::First(prepare::Error::Resource(error)))?;
                        let clock = date::Clock::new()
                            .map_err(|error| BranchError::First(prepare::Error::Date(error)))?;
                        let storage = storage::Value::new(owner);
                        let failures = Cell::new(Vec::new());
                        let state = server::State(&failures);
                        let layout =
                            Needs::from_tree(&(Component::<KeyTag<2>>::every_second(), &plan))
                                .and_then(|needs| needs.resolve::<Throughput>())
                                .map_err(BranchError::Second)?;
                        let mut reports = server::Plan::reports(layout);
                        context.run(
                            layout,
                            storage,
                            (plan, wire, &state, &clock),
                            &mut reports,
                            |(plan, wire, state, clock), storage, session| {
                                let tick = resource::Tick::try_new(session.driver())
                                    .map_err(BranchError::First)?;
                                let wire = match storage.pinned().get_ref().bind(wire) {
                                    Ok(wire) => wire,
                                    Err(never) => match never {},
                                };
                                tick.try_serve::<tls::Tls<rustls::ServerConnection>, _>(
                                    plan, wire, state, clock, session,
                                )
                                .map_err(InstallError::Second)
                            },
                            |native| {
                                native
                                    .expect("resource driver")
                                    .expect("interval and HTTP installation")
                            },
                        );
                        Shutdown.try_observe(reports).expect("native reclamation");
                        let failures = failures.into_inner();
                        assert!(failures.is_empty(), "TLS failures: {failures:?}");
                        Ok::<(), BranchError<prepare::Error, errors::Claim>>(())
                    },
                    |bind| {
                        let mut client = sockets::Tls::connect(
                            bind,
                            support::KEYS.try_client([]).expect("TLS client config"),
                        )?;
                        client.request("/hello", bind)?;
                        assert_eq!(client.response()?.parts(), hello);
                        Ok::<_, sockets::Error>(())
                    },
                )
                .expect("TLS resource harness"),
        }
        .expect("HTTP resource response");
    }
}
