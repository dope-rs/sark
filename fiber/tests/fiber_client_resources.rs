pub mod common;

use std::{mem, net::SocketAddr, time};

use common::client::{assert_shutdown};
use common::client::runtime::{origins, pools};
use dope::core::driver;
use dope::core::driver::life::creation::Attempt;
use dope::core::driver::{route, settings};
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings::Resource as _;
use dope::core::driver::storage::Exhausted;
use dope::core::io::Reclaimed;
use dope::manifold::app::creation;
use dope::manifold::timing::Balanced;
use dope::runtime::executor;
use dope::runtime::executor::session;
use dope_test::{alloc::Tracker, scope::{Driver, Run}};
use driver::settings::claim::Needs;
use o3::buffer::pool::LayoutError;
use sark_client::{
    self as client,
    channel,
    channel::Topology,
    config,
    config::{Config, Error},
    dynamic,
    dynamic::channel::{CreateError, Plan},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retains_provider_state() {
    use std::{
        cell::Cell,
        io::{Read, Write},
        net::TcpStream,
    };

    use cartel_redis::client::{plan, settings, settings::init};
    use common::{
        h2::{peer::Peer, server::Request},
        route::glue::{
            task,
            task::generics::{self, App, State},
        },
        server,
    };
    use dope::core::BranchError;
    use dope::core::io::socket;
    use dope::core::io::socket::Listener;
    use dope::manifold::{BuildError, service};
    use dope::manifold::app::Host as ListenerHost;
    use dope::manifold::app::env::Bundle;
    use dope::manifold::network::listener::config;
    use dope::net::tcp::Tcp;
    use dope::manifold::network::wire::{Identity, domain};
    use dope::runtime::topology::lending;
    use dope_fiber::task::storage::scope::Brand;
    use dope_test::harness::server::Pair;
    use sark_core::manifold::stream::Boundary;
    use sark_fiber::{Config, Throughput, server::PrepareError};
    use sark_h1::server::date::Clock;
    use sark_h2::server::{runtime::Plan as H2Plan, task::timers::Disabled};
    use sark_http::field::{self, Entry, Pseudo, Value};

    let harness = Pair::bind().expect("bind dependent listener");
    let h2 = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("dependent H2 listener");
    let h2_address = h2.local_addr();
    let plan = server::Plan::new(harness.addr(), time::Duration::from_secs(5)).build();
    harness
        .check(
            |context, listener| {
                let h2 = H2Plan::<KeyTag<3>>::new(
                    config::Prepared {
                        bind: h2_address,
                        connections: driver::route::table::conn::Capacity::fixed::<1>(),
                        per_ip: None,
                        direct_flights: Default::default(),
                        backlog: socket::Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                    },
                    driver::settings::Receive::fixed::<64, { 32 << 10 }>(),
                    common::h2::server::CONFIG,
                ).expect("dependent H2 plan").with_bound(h2);
                let first = String::from("provider response");
                let encoded = Cell::new(0);
                let bytes = first.as_bytes();
                let observed = &encoded;
                let provider = plan::Plan::<2>::new(
                    settings::Config::new(generics::REDIS).expect("Redis limits"),
                )
                .assemble::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
                    service::Snapshot::empty(service::Revision::new(1)),
                    settings::DEFAULT_BACKOFF,
                    settings::DEFAULT_BACKOFF_MAXIMUM,
                    init::Plan::new(),
                )
                .expect("Redis provider plan");
                let plan = plan.with_bound(listener);
                let config = Config::new(server::MAX_CONNECTIONS);
                let recovery = drop;
                let clock = Clock::new().map_err(PrepareError::Date)?;
                let layout = Needs::from_tree(&(&provider, &plan, &h2))
                    .and_then(|needs| needs.apply_to(plan.config()))
                    .map_err(PrepareError::Layout)?;
                let mut completion = session::Completion::new();
                let report = &mut completion;
                let mut attempt = Attempt::new();
                let generation = executor::Build::try_build(context, &mut attempt, layout);
                generation.as_ref().map_err(|cause| cause.kind()).expect("driver creation");
                let generation = generation.ok().expect("checked driver creation");
                let mut teardown = driver::life::domain::Teardown::default();
                {
                    let outcome = executor::enter(
                        generation, &mut teardown, driver::storage::Value::new(clock),
                        Run::new(|storage, mut session| {
                            let clock = storage.pinned().get_ref();
                            let cartel_redis::client::Node {
                                config: redis, set, plan: connector, init,
                            } = provider;
                            let parser = cartel_redis::protocol::parser::storage::Storage::try_new(redis.parser())
                                .map_err(cartel_redis::client::plan::Error::from)
                                .map_err(BuildError::Factory)?;
                            let port = cartel_redis::Port::<2>::try_new(redis, &parser, &mut session.driver())
                                .map_err(BuildError::Factory)?;
                            let port = std::pin::pin!(port);
                            let port = port.as_ref().get_ref();
                            let memory = redis.memory_bound().ingress;
                            let ingress = dope::manifold::client::session::ingress::Plan::local(
                                dope::manifold::client::session::ingress::Bytes::from_limit(memory.retained),
                                memory.owners,
                            );
                            let bound = service::bindings::Bound::bind(port, init);
                            let setup = dope::manifold::client::session::Setup::new(bound, ingress);
                            let hash = dope::runtime::random::HashState::new(
                                &session.driver(), service::health::Domain::for_id(2),
                            );
                            let pool = connector.bind(domain::Local::new(Identity), hash)
                                .prepare::<_, _, service::sync::Replace, _, Bundle<Tcp, Identity, Throughput>, 16>(
                                    setup, set, &mut session.driver(),
                                ).map_err(BuildError::Create)?;
                            let owner = ListenerHost::new(pool);
                            let mut watch = dope::manifold::network::listener::Watch::new();
                            let h2_watch = dope::manifold::network::listener::Watch::new();
                            let (watch_ref, wait) = watch.split();
                            let (result, ()) = session.with_provider(report, owner, |mut session| {
                                let client = session.root_client();
                                Brand::with(|brand| Brand::with(|h2_brand| {
                                    let hash = dope::runtime::random::HashState::new(
                                        &session.driver(),
                                        dope::manifold::network::listener::Domain::for_listener(0),
                                    );
                                    let (prepared, deadline) = match plan.prepare_in(
                                        domain::Local::new(Identity), clock, hash, &mut session.driver(),
                                    ) {
                                        Ok(prepared) => prepared,
                                        Err(cause) => return (
                                            session.reject(BranchError::First(BuildError::Create(cause))), (),
                                        ),
                                    };
                                    let hash = dope::runtime::random::HashState::new(
                                        &session.driver(),
                                        dope::manifold::network::listener::Domain::for_listener(3),
                                    );
                                    let h2 = match h2.tasks(2).prepare_in(
                                        domain::Local::new(Identity), hash, &mut session.driver(),
                                    ) {
                                        Ok(prepared) => prepared,
                                        Err(cause) => return (session.reject(BranchError::Second(
                                            BranchError::Second(BuildError::Create(cause)),
                                        )), ()),
                                    };
                                    let mut session = match session.admit(None) {
                                        Ok(session) => session,
                                        Err(failed) => return (failed.complete(), ()),
                                    };
                                    let state = std::pin::pin!(State::<_, 2> {
                                        source: (
                                            client,
                                            task::State { first: bytes, second: b"", encoded: observed },
                                        ),
                                    });
                                    let state = state.as_ref().get_ref();
                                    let app = match App::try_new(
                                        brand, state, config, prepared.binding(session.driver().driver_ref()),
                                        deadline, clock,
                                    ) {
                                        Ok(app) => app,
                                        Err(cause) => return (
                                            session.reject(BranchError::First(BuildError::Factory(cause))), (),
                                        ),
                                    };
                                    let app = match prepared.build(app, watch_ref, &mut session.driver()) {
                                        Ok(app) => app,
                                        Err(cause) => return (
                                            session.reject(BranchError::First(BuildError::Create(cause))), (),
                                        ),
                                    };
                                    let h2 = match h2.try_configure(
                                        Disabled, sark_h2::server::task::service::Native::new(),
                                    ) {
                                        Ok(prepared) => prepared,
                                        Err(cause) => return (session.reject(BranchError::Second(
                                            BranchError::Second(BuildError::Factory(
                                                sark_h2::server::runtime::startup::Failure::Protocol(cause),
                                            )),
                                        )), ()),
                                    };
                                    let router = match App::try_multiplexed::<_, 2, Identity, KeyTag<3>, _>(
                                        h2_brand, state, config, h2.binding(session.driver().driver_ref()),
                                    ) {
                                        Ok(router) => router,
                                        Err(cause) => return (
                                            session.reject(BranchError::Second(BranchError::First(cause))), (),
                                        ),
                                    };
                                    let h2 = match h2.build(router, &h2_watch, &mut session.driver()) {
                                        Ok(listener) => listener,
                                        Err(cause) => return (
                                            session.reject(BranchError::Second(BranchError::Second(cause))), (),
                                        ),
                                    };
                                    (
                                        session.drive_until(
                                            server::accept::Listeners::new(app, ListenerHost::new(h2)), wait,
                                        ),
                                        (),
                                    )
                                }))
                            });
                            Ok::<_, BuildError<cartel_redis::client::plan::Error>>(watch.finish(result))
                        }),
                        recovery,
                    );
                    outcome.as_ref().map_err(|cause| cause.cause()).expect("native retirement")
                        .as_ref().expect("provider preparation")
                        .as_ref().map_err(|cause| match cause {
                            lending::Error::Build(cause) => BranchError::First(cause),
                            lending::Error::Run(cause) => BranchError::Second(cause.cause()),
                        }).expect("server session")
                        .as_ref().expect("listener completion");
                }
                assert_eq!(encoded.get(), 2);
                Ok::<_, PrepareError>(())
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
                let (mut socket, mut client) = Peer::try_connect(h2_address, time::Duration::from_secs(3))
                    .expect("dependent H2 client");
                let mut headers = Request::new(b"/").try_headers().expect("H2 request fields");
                headers[0] = Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"GET")));
                let stream = client.streams().headers().request(headers, Boundary::End).expect("H2 request");
                Peer::new(&mut socket, &mut client).try_flush().expect("H2 request flush");
                let (_, body) = Peer::new(&mut socket, &mut client).try_response(stream).expect("H2 response");
                assert_eq!(body, b"provider response");
            },
            |result| assert!(result.is_ok(), "dependent preparation: {:?}", result.err()),
        )
        .expect("dependent server harness");
}

#[test]
fn handles_are_one_pointer() {
    assert_eq!(
        mem::size_of::<
            client::request::Handle<
                'static,
                'static,
                'static,
                (),
            >,
        >(),
        mem::size_of::<&'static ()>()
    );
    assert_eq!(
        mem::size_of::<
            dynamic::Handle<'static, 'static, ()>,
        >(),
        mem::size_of::<&'static ()>()
    );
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
    let expected = dope::net::link::egress::Config::shared(dope::net::link::egress::Credit::new(
        dope::net::link::egress::Entries::new(config::DEFAULT_REQUEST_SLOTS),
        dope::net::link::egress::Resident::new(resident),
    ));
    Driver::new(layout).run(
        (),
        Run::new(|_, mut session| {
            let port = plan.try_build(&mut session.driver())?;
            assert!((port.egress()) == (expected));
            Ok::<(), creation::Error>(())
        }),
        |event| std::assert_matches!(event, Reclaimed::Shutdown),
        |result| assert!(matches!(result, Ok(Ok(()))), "HTTP port allocation"),
    );
}

#[test]
fn http_requires_resident() {
    let plan = channel::Plan::<KeyTag<0>>::new(
        config::Config::try_new("127.0.0.1").expect("HTTP host allocation"),
        Topology::new(1, 1),
    );
    let plan = plan.expect("test operation must succeed");
    Driver::new(settings::Config::for_profile::<Balanced>()).run(
        (),
        Run::new(|_, mut session| {
            let port = plan.try_build(&mut session.driver())?;
            drop(port);
            Ok::<(), creation::Error>(())
        }),
        |event| std::assert_matches!(event, Reclaimed::Shutdown),
        |result| assert!(matches!(
            result,
            Ok(Err(creation::Error::Resident(Exhausted::Domains { capacity: 0 })))
        )),
    );

    let plan = Plan::<KeyTag<0>>::new(
        config::Config::try_new("127.0.0.1").expect("HTTP host allocation"),
        1,
        1,
        1,
    );
    let plan = plan.expect("test operation must succeed");
    Driver::new(settings::Config::for_profile::<Balanced>()).run(
        (),
        Run::new(|_, mut session| {
            let port = plan.try_build(&mut session.driver())?;
            drop(port);
            Ok::<(), CreateError>(())
        }),
        |event| std::assert_matches!(event, Reclaimed::Shutdown),
        |result| assert!(matches!(
            result,
            Ok(Err(CreateError::Manifold(creation::Error::Resident(
                Exhausted::Domains { capacity: 0 }
            ))))
        )),
    );
}

#[test]
fn claims_route_once() {
    use driver::settings::{claim::Needs, errors::Claim};
    let http = channel::Plan::<KeyTag<0>>::new(
        config::Config::try_new("127.0.0.1").expect("HTTP host allocation"),
        Topology::new(1, 1),
    );
    let http = http.expect("test operation must succeed");
    let backoff = time::Duration::from_millis(1);
    let plan = http.plan(backoff, backoff);
    let plan = plan.expect("test operation must succeed");
    let needs = plan.include_in(Needs::new());
    let needs = needs.expect("test operation must succeed");
    assert!(
        matches!(plan.include_in(needs), Err(Claim::DuplicateRoute(route)) if route == route::Id::fixed::<0>())
    );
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
            let (host, alloc) = Tracker::usage(|| client.host());
            assert_eq!(host, "Example.TEST:8080");
            assert_eq!(alloc, (0, 0));
        },
        assert_shutdown,
        |cause| panic!("{cause:?}"),
    )
    .expect("fixed application shutdown");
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
            assert_shutdown,
            |cause| panic!("{cause:?}"),
        )
        .expect("on-demand application shutdown");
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
