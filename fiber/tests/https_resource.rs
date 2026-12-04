use dope_tls::rustls;
pub mod common;

use std::{cell::Cell, net::Ipv4Addr};

use common::{
    client::runtime::sockets,
    server,
    support::{self, Mode, Routes, resource},
};
use dope::core::BranchError;
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::driver::storage;
use dope::core::executor::Build as _;
use dope::manifold;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing::interval::{Component, Interval};
use dope::runtime::random::HashState;
use dope_tls::tls::{self, endpoint};
use sark_core::life::mode::Disabled;
use sark_fiber::{Config, Throughput};
use sark_h1::server::{
    date,
    run::{Root, prepare},
};

#[test]
fn preserves_resource() {
    let hello = |response: &[u8]| {
        let reply = sockets::Response::try_parse(response)?;
        assert_eq!((reply.status, reply.body), (200, b"hello".as_slice()));
        Ok::<_, sockets::Error>(())
    };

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
                        let created = match context.try_build(layout) {
                            Ok(native) => native,
                            Err(error) => panic!("driver creation: {:?}", error.kind()),
                        };
                        created
                            .run(
                                (),
                                (),
                                |(), _, session| {
                                    let tick = resource::Tick::try_new(&mut session.driver())
                                        .map_err(BranchError::First)?;
                                    let wire = wire::Identity;
                                    let (install, deadline) = plan.into_install(wire);
                                    let hash = HashState::new(
                                        &session.driver(),
                                        listener::Domain::for_listener(0),
                                    );
                                    let prepared = install
                                        .prepare(hash, &mut session.driver())
                                        .map_err(|error| {
                                            BranchError::Second(manifold::BuildError::Create(error))
                                        })?;
                                    let binding = prepared.binding(session.driver().driver_ref());
                                    let app = Routes::try_new(
                                        &state,
                                        Config::new(server::MAX_CONNECTIONS),
                                        Disabled,
                                        binding,
                                        deadline,
                                        &clock,
                                    )
                                    .map_err(|error| {
                                        BranchError::Second(manifold::BuildError::Factory(error))
                                    })?;
                                    let watch = listener::Watch::new();
                                    let listener = prepared
                                        .build(app, &watch, &mut session.driver())
                                        .map_err(|error| {
                                            BranchError::Second(manifold::BuildError::Create(error))
                                        })?;
                                    let date =
                                        Interval::<KeyTag<1>>::every_second(&mut session.driver())
                                            .map_err(|error| {
                                                BranchError::Second(manifold::BuildError::Create(
                                                    error,
                                                ))
                                            })?;
                                    let root = Root::new(listener, &clock, date);
                                    let (result, matched) = tick.serve(root, session);
                                    assert!(
                                        matched,
                                        "client must retain the installed interval route"
                                    );
                                    result
                                        .expect("provider session")
                                        .expect("HTTP listener drive");
                                    assert!(watch.error().is_none(), "listener accept");
                                    Ok(())
                                },
                                &mut (),
                            )
                            .as_ref()
                            .map_err(|error| error.cause())
                            .expect("resource driver")
                            .as_ref()
                            .expect("interval and HTTP installation");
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
                        hello(&client.response()?)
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
                        let created = match context.try_build(layout) {
                            Ok(native) => native,
                            Err(error) => panic!("driver creation: {:?}", error.kind()),
                        };
                        created
                            .run(
                                storage,
                                (),
                                |(), storage, session| {
                                    let tick = resource::Tick::try_new(&mut session.driver())
                                        .map_err(BranchError::First)?;
                                    let wire =
                                        storage.pinned().get_ref().bind(wire).map_err(|error| {
                                            BranchError::Second(BranchError::First(error))
                                        })?;
                                    let (install, deadline) = plan.into_install(wire);
                                    let hash = HashState::new(
                                        &session.driver(),
                                        listener::Domain::for_listener(0),
                                    );
                                    let prepared = install
                                        .prepare(hash, &mut session.driver())
                                        .map_err(|error| {
                                            BranchError::Second(BranchError::Second(
                                                manifold::BuildError::Create(error),
                                            ))
                                        })?;
                                    let binding = prepared.binding(session.driver().driver_ref());
                                    let app = Routes::try_new(
                                        &state,
                                        Config::new(server::MAX_CONNECTIONS),
                                        Disabled,
                                        binding,
                                        deadline,
                                        &clock,
                                    )
                                    .map_err(|error| {
                                        BranchError::Second(BranchError::Second(
                                            manifold::BuildError::Factory(error),
                                        ))
                                    })?;
                                    let watch = listener::Watch::new();
                                    let listener = prepared
                                        .build(app, &watch, &mut session.driver())
                                        .map_err(|error| {
                                            BranchError::Second(BranchError::Second(
                                                manifold::BuildError::Create(error),
                                            ))
                                        })?;
                                    let date =
                                        Interval::<KeyTag<1>>::every_second(&mut session.driver())
                                            .map_err(|error| {
                                                BranchError::Second(BranchError::Second(
                                                    manifold::BuildError::Create(error),
                                                ))
                                            })?;
                                    let root = Root::new(listener, &clock, date);
                                    let (result, matched) = tick.serve(root, session);
                                    assert!(
                                        matched,
                                        "client must retain the installed interval route"
                                    );
                                    result
                                        .expect("provider session")
                                        .expect("HTTP listener drive");
                                    assert!(watch.error().is_none(), "listener accept");
                                    Ok(())
                                },
                                &mut (),
                            )
                            .as_ref()
                            .map_err(|error| error.cause())
                            .expect("resource driver")
                            .as_ref()
                            .expect("interval and HTTP installation");
                        let failures = failures.into_inner();
                        assert!(failures.is_empty(), "TLS failures: {failures:?}");
                        Ok::<(), BranchError<prepare::Error, errors::Claim>>(())
                    },
                    |bind| {
                        let mut client = sockets::Tls::connect(
                            bind,
                            support::KEYS.try_client([]).expect("TLS client config"),
                            Ipv4Addr::LOCALHOST.into(),
                        )?;
                        client.request("/hello", bind)?;
                        hello(&client.response()?)
                    },
                )
                .expect("TLS resource harness"),
        }
        .expect("HTTP resource response");
    }
}
