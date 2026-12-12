use dope_test::harness::Executor;
use dope::core::executor::{
    Build as _,
    session::{Completed, OBSERVE, Session},
};
pub mod common;

use std::{mem, net::SocketAddr, num::NonZero, time};

use common::client::Shutdown;
use common::client::runtime::{Failure, origins, pools};
use dope::core::driver;
use dope::core::driver::route::KeyTag;
use dope::core::driver::{route, settings};
use dope::manifold::app::creation;
use dope::manifold::timing::Balanced;
use dope::net::link::egress;
use dope_test::alloc::Tracker;
use driver::settings::claim::Needs;
use o3::buffer::{pool::LayoutError, resident::Reuse};
use sark_client::{
    Host as _, channel,
    channel::{
        Topology,
        dynamic::{CreateError, Plan},
    },
    config,
    config::{Config, Error},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retains_provider_state() {
    use std::{
        cell::Cell,
        io::{Read, Write},
        net::TcpStream,
        pin,
    };

    use cartel_redis::client::{Node, plan, settings};
    use cartel_redis::protocol::parser::frame;
    use common::server::accept::Listeners;
    use common::{
        h2::{
            peer::Peer,
            server::{CONFIG, Request},
        },
        route::glue::{
            task,
            task::generics::{self, App, State},
        },
        server,
    };
    use dope::core::BranchError;
    use dope::core::client::provider::{Bind as _, Setup as _};
    use dope::core::driver::{
        route::kind::Any,
        route::table::conn::Capacity,
        settings::{Receive, errors::Claim},
        storage,
    };
    use dope::core::io::socket;
    use dope::core::io::socket::Listener;
    use dope::core::topology::lending;
    use dope::manifold::app::env::Bundle;
    use dope::manifold::network::listener::{Domain, Watch, config};
    use dope::manifold::network::wire::Identity;
    use dope::manifold::{BuildError, service};
    use dope::net::tcp::Tcp;
    use dope::runtime::random::HashState;
    use dope_test::harness::server::Pair;
    use dope_test::reclaim::Reports;
    use o3::base::cell::region::Token;
    use sark_core::{life::mode, manifold::stream::Boundary};
    use sark_fiber::{Config, Throughput};
    use sark_h1::server::run::prepare;
    use sark_h2::server::runtime::Plan;
    use sark_http::field::date::Clock;
    use sark_http::field::{Entry, Pseudo, Value};
    use sark_http::literal;

    let harness = Pair::bind().expect("bind dependent listener");
    let h2 = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("dependent H2 listener");
    let h2_addr = h2.local_addr();
    let plan = server::Plan::new(harness.addr(), time::Duration::from_secs(5)).build();
    harness
        .run(
            |context, listener| {
                let h2 = Plan::<KeyTag<3>>::new(
                    config::Prepared {
                        bind: h2_addr,
                        connections: Capacity::fixed::<1>(),
                        per_ip: None,
                        direct_flights: Default::default(),
                        backlog: socket::Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                    },
                    Receive::fixed::<64, { 32 << 10 }>(),
                    CONFIG,
                )
                .expect("dependent H2 plan")
                .with_bound(h2);
                let first = String::from("provider response");
                let encoded = Cell::new(0);
                let bytes = first.as_bytes();
                let observed = &encoded;
                let provider = Node::<2, Bundle<Tcp, Identity, Throughput>, _>::new(
                    settings::Builder::new(generics::REDIS)
                        .build()
                        .expect("Redis limits"),
                    service::Snapshot::empty(service::Revision::new(1)),
                    settings::DEFAULT_BACKOFF,
                    settings::DEFAULT_BACKOFF_MAXIMUM,
                    frame::Plan::new(),
                )
                .expect("Redis provider plan");
                let plan = plan.with_bound(listener);
                let config = Config::new(server::MAX_CONNECTIONS);
                let clock = Clock::new()
                    .map_err(|cause| BranchError::First(prepare::Error::Date(cause)))?;
                let layout = plan
                    .layout(&(&provider, &plan, &h2))
                    .map_err(BranchError::Second)?;
                let mut reports =
                    Reports::new(layout, [<route::FrameworkTag<Any> as route::Tag>::ROUTE]);
                {
                    let mut place = Default::default();
                    let outcome = context
                        .try_build(layout, &mut place)
                        .map_err(|error| format!("{:?}", error.kind()))
                        .expect("native creation")
                        .run(
                            storage::Value::new(clock),
                            (provider, plan, h2, config, bytes, observed),
                            |(provider, plan, h2, config, bytes, observed),
                             storage,
                             session,
                             (source, listener, other): &mut (_, _, _),
                             root| {
                                let (routes, h1_key) = root.split().1.split();
                                let (routes, cli_key) = routes.split().0.split();
                                let (_, h2_key) = routes.split();
                                let clock = storage.pinned().get_ref();
                                let mut parser = Default::default();
                                let (port, pending) = provider
                                    .prepare(&mut parser, session.driver())
                                    .map_err(BuildError::Factory)?;
                                let owner = port
                                    .bind(
                                        (pending, source, cli_key.rank::<2>()),
                                        session.driver(),
                                    )
                                    .map_err(BuildError::Create)?;
                                let mut watch = Watch::new();
                                let h2_watch = Watch::new();
                                let (observer, wait) = watch.split();
                                let (result, ()) = OBSERVE.lend(session, owner, |session, head| {
                                    let client = head.root_client();
                                    Token::scope(|brand| {
                                        Token::scope(|h2_brand| {
                                            let (prepared, deadline) = match plan.prepare_in(
                                                Identity,
                                                clock,
                                                session.driver(),
                                                h1_key.rank::<0>(),
                                            ) {
                                                Ok(prepared) => prepared,
                                                Err(cause) => {
                                                    return (
                                                        Completed::reject(
                                                            session,
                                                            head,
                                                            BranchError::First(BuildError::Create(
                                                                cause,
                                                            )),
                                                        ),
                                                        (),
                                                    );
                                                }
                                            };
                                            let hash = HashState::new(
                                                session.driver(),
                                                Domain::for_listener(3),
                                            );
                                            let (pending, h2) = match h2.tasks(2).prepare_in(
                                                Identity,
                                                hash,
                                                session.driver(),
                                                h2_key.rank::<3>(),
                                            ) {
                                                Ok(prepared) => prepared,
                                                Err(cause) => {
                                                    return (
                                                        Completed::reject(
                                                            session,
                                                            head,
                                                            BranchError::Second(
                                                                BranchError::Second(cause),
                                                            ),
                                                        ),
                                                        (),
                                                    );
                                                }
                                            };
                                            let mut session =
                                                match Session::admit(session, head, ()) {
                                                    Ok(session) => session,
                                                    Err(failed) => return (failed, ()),
                                                };
                                            let state = pin::pin!(State::<_, 2> {
                                                source: (
                                                    client,
                                                    task::State {
                                                        first: bytes,
                                                        second: b"",
                                                        encoded: observed
                                                    },
                                                ),
                                            });
                                            let state = state.as_ref().get_ref();
                                            let app = match App::try_new(
                                                brand,
                                                state,
                                                config,
                                                mode::Disabled(()),
                                                prepared.binding(session.driver().driver_ref()),
                                                deadline,
                                                clock,
                                            ) {
                                                Ok(app) => app,
                                                Err(cause) => {
                                                    return (
                                                        session.reject(BranchError::First(
                                                            BuildError::Factory(cause),
                                                        )),
                                                        (),
                                                    );
                                                }
                                            };
                                            let app = match prepared.build(
                                                app,
                                                observer,
                                                session.driver(),
                                                listener,
                                            ) {
                                                Ok(app) => app,
                                                Err(cause) => {
                                                    return (
                                                        session.reject(BranchError::First(
                                                            BuildError::Create(cause),
                                                        )),
                                                        (),
                                                    );
                                                }
                                            };

                                            let router = match App::try_h2(
                                                h2_brand,
                                                state,
                                                config,
                                                pending,
                                                h2.binding(session.driver().driver_ref()),
                                            ) {
                                                Ok(router) => router,
                                                Err(cause) => {
                                                    return (
                                                        session.reject(BranchError::Second(
                                                            BranchError::First(cause),
                                                        )),
                                                        (),
                                                    );
                                                }
                                            };
                                            let h2 = match h2.build(
                                                router,
                                                &h2_watch,
                                                session.driver(),
                                                other,
                                            ) {
                                                Ok(listener) => listener,
                                                Err(cause) => {
                                                    return (
                                                        session.reject(BranchError::Second(
                                                            BranchError::Second(cause),
                                                        )),
                                                        (),
                                                    );
                                                }
                                            };
                                            (
                                                session.drive_until(
                                                    Listeners::new(app, h2),
                                                    (),
                                                    wait,
                                                ),
                                                (),
                                            )
                                        })
                                    })
                                });
                                let result = match result {
                                    Ok(output) => Ok(output),
                                    Err(lending::Error::Run(cause)) => Err(cause),
                                    Err(lending::Error::Build(cause)) => {
                                        return Ok(Err(lending::Error::Build(cause)));
                                    }
                                };
                                Ok::<_, BuildError<plan::Error>>(
                                    watch.finish(result).map_err(lending::Error::Run),
                                )
                            },
                            &mut reports,
                        )
                        .map_err(|error| error.failure())
                        .expect("native retirement");
                    let (drive, shutdown) = outcome
                        .as_ref()
                        .expect("provider preparation")
                        .as_ref()
                        .map_err(|cause| match cause {
                            lending::Error::Build(cause) => BranchError::First(cause),
                            lending::Error::Run(cause) => BranchError::Second(cause.cause()),
                        })
                        .expect("server session");
                    assert!(shutdown.is_none(), "{shutdown:?}");
                    drive.as_ref().expect("listener completion");
                }
                Shutdown.try_observe(reports).expect("native reclamation");
                assert_eq!(encoded.get(), 2);
                Ok::<_, BranchError<prepare::Error, Claim>>(())
            },
            |address| {
                let mut socket = TcpStream::connect(address).expect("connect dependent client");
                socket
                    .set_read_timeout(Some(time::Duration::from_secs(3)))
                    .expect("set dependent response deadline");
                socket
                    .write_all(b"GET / HTTP/1.1\r\nHost: task\r\nConnection: close\r\n\r\n")
                    .expect("write dependent request");
                let mut response = Vec::new();
                socket
                    .read_to_end(&mut response)
                    .expect("read dependent response");
                assert!(response.ends_with(b"provider response"));
                let (mut socket, mut client) =
                    Peer::try_connect(h2_addr, time::Duration::from_secs(3))
                        .expect("dependent H2 client");
                let mut headers = Request::new(b"/").try_headers().expect("H2 request fields");
                headers[0] = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET")));
                let stream = client
                    .egress()
                    .request(headers, Boundary::End)
                    .expect("H2 request");
                Peer::new(&mut socket, &mut client)
                    .try_flush()
                    .expect("H2 request flush");
                let (_, body) = Peer::new(&mut socket, &mut client)
                    .try_response(stream)
                    .expect("H2 response");
                assert_eq!(body, b"provider response");
            },
        )
        .expect("dependent server harness");
}

#[test]
fn http_storage_layout() {
    let plan = channel::Plan::<KeyTag<0>>::new(
        config::Config::try_new("127.0.0.1").expect("HTTP host allocation"),
        Topology::new(1, 1),
    );
    let plan = plan.expect("valid HTTP port plan");
    let layout = Needs::from_tree(&plan).and_then(|needs| needs.resolve::<Balanced>());
    let layout = layout.expect("HTTP resource layout");
    let resident = config::DEFAULT_REQUEST_SLOTS
        .checked_mul(config::DEFAULT_REQUEST_CAPACITY)
        .expect("default resident capacity fits");
    let expected = egress::Config::shared(egress::Credit::new(
        egress::Entries::new(config::DEFAULT_REQUEST_SLOTS),
        egress::Resident::new(resident),
    ));
    Executor((), layout)
        .try_run(&mut Shutdown, |session, domain, root| {
            let mut place = mem::MaybeUninit::uninit();
            let port = plan.try_build(session.driver(), &mut place, root.split().0, domain)?;
            assert_eq!(port.egress(), expected);
            Ok::<(), creation::Error>(())
        })
        .expect("HTTP driver")
        .expect("HTTP port allocation");
}

#[test]
fn http_requires_resident() {
    let refusal = Reuse {
        retained: NonZero::<usize>::MIN,
        previous: 1,
        requested: 1,
    };
    let config = Config::try_new("127.0.0.1")
        .expect("HTTP host allocation")
        .plain_memory(1);
    let plan = channel::Plan::<KeyTag<0>>::new(config, Topology::new(1, 1))
        .expect("test operation must succeed");
    let native = Executor((), settings::Config::for_profile::<Balanced>())
        .try_run(&mut Shutdown, |session, domain, seed| {
            Failure::exhaust(domain).expect("retain the last byte");
            let mut place = mem::MaybeUninit::uninit();
            let port = plan.try_build(session.driver(), &mut place, seed.split().0, domain)?;
            drop(port);
            Ok::<(), creation::Error>(())
        });
    assert!(matches!(
        native.expect("HTTP driver"),
        Err(creation::Error::Resident(cause)) if cause == refusal
    ));

    let config = Config::try_new("127.0.0.1")
        .expect("HTTP host allocation")
        .plain_memory(1);
    let plan = Plan::<KeyTag<0>>::new(config, 1, 1, 1).expect("test operation must succeed");
    let native = Executor((), settings::Config::for_profile::<Balanced>())
        .try_run(&mut Shutdown, |session, domain, seed| {
            Failure::exhaust(domain).expect("retain the last byte");
            let mut place = mem::MaybeUninit::uninit();
            let port = plan.try_build(session.driver(), &mut place, seed.split().0, domain)?;
            drop(port);
            Ok::<(), CreateError>(())
        });
    assert!(matches!(
        native.expect("HTTP driver"),
        Err(CreateError::Manifold(creation::Error::Resident(cause))) if cause == refusal
    ));
}

#[test]
fn rejects_backoff() {
    let http = channel::Plan::<KeyTag<0>>::new(
        config::Config::try_new("127.0.0.1").expect("HTTP host allocation"),
        Topology::new(1, 1),
    )
    .expect("HTTP plan");
    assert!(matches!(
        http.plan(time::Duration::ZERO, time::Duration::from_secs(1)),
        Err(config::Error::ConnectorConfig(
            dope::manifold::service::health::Error::Base
        ))
    ));
}

#[test]
fn fixed_host_is_borrowed() {
    pools::Plan::new(
        SocketAddr::from(([127, 0, 0, 1], 9)),
        Config::new(String::from("Example.TEST:8080")),
        1,
        1,
    )
    .expect("fixed client topology")
    .enter(
        (),
        |scope| {
            let client = scope.handle;
            assert_eq!(mem::size_of_val(&client), mem::size_of::<&()>());
            let (host, alloc) = Tracker::usage(|| client.host());
            assert_eq!(host, "Example.TEST:8080");
            assert_eq!(alloc, (0, 0));
        },
        &mut Shutdown,
    )
    .expect("HTTP client execution");
}

#[test]
fn host_borrows_authority() {
    origins::Plan::new(Config::new(String::from("[2001:DB8::1]:8080")), 1, 1, 1)
        .expect("on-demand client topology")
        .enter(
            (),
            |app| {
                let client = app.handle;
                let (host, alloc) = Tracker::usage(|| client.host());
                assert_eq!(host, "[2001:DB8::1]:8080");
                assert_eq!(alloc, (0, 0));
            },
            &mut Shutdown,
        )
        .expect("HTTP client execution");
}

#[test]
fn rejects_request_layout() {
    assert!(matches!(
        channel::Plan::<KeyTag<0>>::new(
            Config::try_new("127.0.0.1")
                .expect("HTTP host allocation")
                .request_pool(0, 1),
            Topology::new(1, 1)
        ),
        Err(Error::RequestSlots)
    ));
    assert!(matches!(
        channel::Plan::<KeyTag<0>>::new(
            Config::try_new("127.0.0.1")
                .expect("HTTP host allocation")
                .request_pool(1, 0),
            Topology::new(1, 1)
        ),
        Err(Error::RequestLayout(LayoutError::ZeroCapacity))
    ));
    assert!(matches!(
        channel::Plan::<KeyTag<0>>::new(
            Config::new(String::from("127.0.0.1")).request_pool(65_536, 65_536),
            Topology::new(1, 1)
        ),
        Err(Error::RequestResidentCapacity)
    ));
}

#[test]
fn rejects_invalid_host() {
    assert!(matches!(
        channel::Plan::<KeyTag<0>>::new(
            Config::try_new("bad\nhost").expect("HTTP host allocation"),
            Topology::new(1, 1)
        ),
        Err(Error::HostAuthority(_))
    ));
}

#[test]
fn rejects_userinfo() {
    let host = "user:secret@127.0.0.1:80";
    assert!(matches!(
        channel::Plan::<KeyTag<0>>::new(
            Config::try_new(host).expect("HTTP host allocation"),
            Topology::new(1, 1)
        ),
        Err(Error::HostUserInfo)
    ));
    assert!(matches!(
        Plan::<KeyTag<0>>::new(
            Config::try_new(host).expect("HTTP host allocation"),
            1,
            1,
            1
        ),
        Err(CreateError::Config(Error::HostUserInfo))
    ));
}

#[test]
fn supports_default_plan() {
    for capacity in 1..=5 {
        (channel::Plan::<KeyTag<0>>::new(
            Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            Topology::new(capacity, 1),
        ))
        .as_ref()
        .expect("test operation must succeed");
        (Plan::<KeyTag<0>>::new(
            Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            capacity,
            1,
            capacity,
        ))
        .as_ref()
        .expect("test operation must succeed");
    }
}

#[test]
fn bounds_connection_target() {
    let topology = Topology::new(5, 1);
    assert_eq!(topology.lanes(), 5);
    assert_eq!(topology.target(), 1);
    assert_eq!(topology.timers(), 1);
    let plan = channel::Plan::<KeyTag<0>>::new(
        Config::try_new("127.0.0.1").expect("HTTP host allocation"),
        topology,
    );
    let plan = plan.expect("one connection can use five response lanes");
    assert_eq!(plan.target(), 1);
    for count in [0, 6] {
        assert!(
            matches!(channel::Plan::<KeyTag<0>>::new(Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            Topology::new(5, 1).with_target(count)),
            Err(Error::ConnectorConnections { connections: actual, response_lanes: 5 }) if actual == count)
        );
    }
}

#[test]
fn sizes_each_lane() {
    for capacity in 1..=5 {
        let config = || {
            Config::try_new("127.0.0.1")
                .expect("HTTP host allocation")
                .queue_bytes(64)
                .inflight(1)
        };
        (channel::Plan::<KeyTag<0>>::new(
            config(),
            Topology::new(capacity, 1).with_target(capacity),
        ))
        .as_ref()
        .expect("test operation must succeed");
        (Plan::<KeyTag<0>>::new(config(), capacity, 1, capacity))
            .as_ref()
            .expect("test operation must succeed");
    }
}
