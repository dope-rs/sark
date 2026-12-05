pub mod common;

use std::{
    cell::Cell,
    convert::Infallible,
    fmt,
    io::{self, Read, Write},
    marker::PhantomData,
    net::{Ipv4Addr, Shutdown, SocketAddr, TcpStream},
    time::Duration,
};

use common::{
    client::{self, runtime::sockets},
    h1::stacks,
    h1::{
        DUPLEX_STATE, MultiDuplexApplication, SingleDuplexApplication,
        branches::{self, Kind},
    },
    route::body::tunnels::{
        ConnectDispatch, Duplex, Receive as _, Snapshot, State, WEBSOCKET_FRAMES,
        WEBSOCKET_OPENING, WEBSOCKET_REPLY,
    },
    server::{self, Plan},
    support,
};
use dope::{
    core::io::socket::Listener,
    core::{
        driver::route::{FrameworkTag, KeyTag, Tag, kind},
        executor::{Build as _, session::Session},
        topology::lending,
    },
    manifold::app::receive::limits::Budget,
    manifold::{
        network::{listener, wire},
        timing::interval::Interval,
    },
    runtime::random::HashState,
};
use dope_test::{
    fibers,
    reclaim::Reports,
    harness::{
        observe::VecCellExt as _,
        peer::{self, Peer, Stream},
        server::Pair,
    },
};
use dope_tls::tls::endpoint;
use o3::{base::cell::region::Token, buffer::hold::limits::Bound};
use sark_core::life::{audit, mode};
use sark_fiber::Config;
use sark_fiber::server::Serve as _;
use sark_h1::server::run;

fn serve(
    end: bool,
    client: impl FnOnce(&mut &Stream<'_>) -> Result<(), peer::Error> + Send,
) -> (Snapshot, Option<audit::Snapshot>, Vec<stacks::Step>) {
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let address = listener.local_addr();
    let plan = Plan::new(address, Duration::from_secs(10))
        .build()
        .gated_scoped();
    let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("resources");
    let counters = Duplex::default();
    let state = State {
        counters: &counters,
        finish_output_on_input: end,
        hold_output_on_finish: false,
    };
    let events = Cell::new(Vec::new());
    let audit = Cell::new(None);
    let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let built = ().try_build(layout);
    match built {
        Ok(exec) => {
            let result = exec.run(
                (),
                (),
                |(), _, session| {
                    Token::scope(|brand| {
                        let (install, deadline) = plan.into_install(wire::Identity);
                        let hash =
                            HashState::new(&session.driver(), listener::Domain::for_listener(0));
                        let prepared = install
                            .prepare(hash, &mut session.driver())
                            .expect("listener preparation");
                        let binding = prepared.binding(session.driver().driver_ref());
                        let router = ConnectDispatch::try_new::<wire::Identity, _, _, _>(
                            brand,
                            &state,
                            Config::new(server::MAX_CONNECTIONS)
                                .with_budget(Budget::new(Bound::new(4096), 0)),
                            mode::Observed::new(stacks::Probe(
                                &events,
                                &audit,
                                |cause: &dyn fmt::Debug| {
                                    state.counters.diagnostics.push(format!("{cause:?}"));
                                },
                            )),
                            binding,
                            deadline,
                            &clock,
                        )
                        .expect("duplex app");
                        let watch = listener::Watch::new();
                        let listener = prepared
                            .build(router, &watch, &mut session.driver())
                            .expect("listener build");
                        let date = Interval::<KeyTag<1>>::every_second(&mut session.driver())
                            .expect("Date interval");
                        let root = run::Root::new(listener, &clock, date);
                        Session::run_for(session, root, Duration::from_secs(5), |app| {
                            Peer::at(address)
                                .with(client, |peer| {
                                    fibers::TEST
                                        .try_wait(
                                            app,
                                            &stacks::Count {
                                                events: &events,
                                                step: stacks::Step::Closed,
                                            },
                                            1,
                                        )
                                        .expect("closed session");
                                    peer.finish().expect("peer finish").expect("CONNECT peer");
                                })
                                .expect("peer");
                        })
                        .expect("runtime");
                        assert!(watch.error().is_none(), "listener accept");
                    })
                },
                &mut reports,
            );
            result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("server");
            client::Shutdown.try_observe(reports).expect("native reclamation");
        }
        Err(ref cause) => assert!(built.is_ok(), "driver creation: {:?}", cause.kind()),
    }
    (state.counters.snapshot(), audit.get(), events.into_inner())
}

#[test]
fn drain_writes_response() {
    let (_, staged, _) = serve(false, |socket| {
        socket.write_all(
            b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\nGET /no-date HTTP/1.1\r\nHost: x\r\n\r\n",
        )?;
        let mut received = Vec::new();
        socket.read_until(&mut received, b"\r\n\r\nok")?;
        assert!(received.starts_with(b"HTTP/1.1 200 OK\r\n"));
        assert!(
            received
                .windows(21)
                .any(|pair| pair == b"pongHTTP/1.1 200 OK\r\n")
        );
        Ok(())
    });
    assert_eq!(staged, Some(audit::Snapshot::default().task_slots(1)));
}

#[test]
fn connect_keeps_ownership() {
    for (version, header) in [
        ("HTTP/1.0", "Connection: keep-alive\r\n"),
        ("HTTP/1.1", ""),
        ("HTTP/1.1", "Connection: upgrade\r\n"),
    ] {
        let (seen, ..) = serve(false, move |socket| {
            let request = format!(
                "CONNECT upstream.example:443 {version}\r\nHost: upstream.example:443\r\n{header}\r\nearly"
            );
            socket.write_all(request.as_bytes())?;
            let mut received = Vec::new();
            socket.read_until(&mut received, b"\r\n\r\nearlyready")?;
            assert!(
                received.starts_with(
                    format!("{version} 200 Connection Established\r\n\r\n").as_bytes()
                ),
                "unexpected CONNECT response: {:?}",
                String::from_utf8_lossy(&received),
            );
            socket.write_all(b"later")?;
            socket.read_until(&mut received, b"earlyreadylater")?;
            socket.shutdown(Shutdown::Write)?;
            socket.read_to_end(&mut received)?;
            assert!(received.ends_with(b"finished"));
            Ok(())
        });
        assert_eq!(seen.capability, 1);
        assert_eq!(seen.input_finished, 1);
    }

    let wire = b"CONNECT upstream.example:443 HTTP/1.1\r\nHost: upstream.example:443\r\nConnection: close\r\nContent-Length: 1\r\n\r\nx";
    for wire in [&wire[..wire.len() - 1], wire.as_slice()] {
        let (seen, ..) = serve(false, move |socket| {
            socket.write_all(wire)?;
            socket.shutdown(Shutdown::Write)?;
            let mut received = Vec::new();
            socket.read_to_end(&mut received)?;
            assert!(received.starts_with(b"HTTP/1.1 400 "));
            Ok(())
        });
        assert_eq!(seen.capability, 0);
        assert_eq!(seen.dropped, 0);
    }
}

#[test]
fn upgrade_preserves_order() {
    let (seen, _, events) = serve(false, |socket| {
        let mut pipeline = b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\n".repeat(32);
        pipeline.extend_from_slice(b"GET /wait HTTP/1.1\r\nHost: x\r\n\r\nGET ");
        socket.write_all(&pipeline)?;
        let mut received = Vec::new();
        socket.read_until(&mut received, b"pong")?;
        socket.write_all(b"/w")?;
        socket.read_until(&mut received, b"\r\n\r\nwaited")?;
        assert_eq!(
            received
                .windows(4)
                .filter(|bytes| *bytes == b"pong")
                .count(),
            32
        );
        socket.write_all(&[&WEBSOCKET_OPENING[b"GET /w".len()..], WEBSOCKET_FRAMES].concat())?;
        received.clear();
        socket.read_to_end(&mut received)?;
        assert_eq!(received, WEBSOCKET_REPLY);
        Ok(())
    });
    assert_eq!(seen.capability, 1);
    assert_eq!(seen.after_finish, 1);
    assert_eq!(
        events
            .iter()
            .filter(|step| **step == stacks::Step::Pending)
            .count(),
        1
    );
    assert_eq!(seen.dropped, 1);
    assert!(seen.diagnostics.is_empty(), "{seen:?}");
    assert!(seen.websocket_failures.is_empty(), "{seen:?}");
}

#[test]
fn upgrade_rejects_once() {
    use sark_ws::server;

    for (fields, error) in [
        (b"Origin: https://other.test\r\n".as_slice(), None),
        (
            b"Sec-WebSocket-Key: duplicate\r\n".as_slice(),
            Some("Upgrade(Duplicate(Key))"),
        ),
        (
            b"Content-Length: 1\r\n".as_slice(),
            Some("Upgrade(Body(Fixed(1)))"),
        ),
        (
            b"Sec-WebSocket-Key: duplicate\r\nContent-Length: 1\r\n".as_slice(),
            Some("Upgrade(Duplicate(Key))"),
        ),
    ] {
        let (seen, ..) = serve(false, move |socket| {
            socket.write_all(
                &[
                    &WEBSOCKET_OPENING[..WEBSOCKET_OPENING.len() - 2],
                    fields,
                    b"\r\n",
                    WEBSOCKET_FRAMES,
                ]
                .concat(),
            )?;
            let mut received = Vec::new();
            socket.read_to_end(&mut received)?;
            assert_eq!(
                received,
                if error.is_none() {
                    server::Response::FORBIDDEN
                } else {
                    server::Response::REJECTION
                }
            );
            Ok(())
        });
        assert_eq!(seen.capability, usize::from(error.is_none()));
        assert_eq!(seen.after_finish, 0);
        assert_eq!(seen.dropped, u32::from(error.is_none()));
        if let Some(error) = error {
            assert_eq!(seen.diagnostics, [error]);
            assert!(seen.websocket_failures.is_empty());
        } else {
            assert!(seen.diagnostics.is_empty());
            assert!(matches!(
                seen.websocket_failures.as_slice(),
                [server::Error::Forbidden]
            ));
        }
    }
}

#[test]
fn tail_precedes_finish() {
    let (seen, ..) = serve(false, |socket| {
        socket.write_all(
            b"CONNECT upstream.example:443 HTTP/1.1\r\n\
                  Host: upstream.example:443\r\n\
                  \r\n\
                  tail-before-fin",
        )?;
        socket.shutdown(Shutdown::Write)?;

        let mut received = Vec::new();
        socket.read_to_end(&mut received)?;
        assert!(received.starts_with(b"HTTP/1.1 200 Connection Established\r\n\r\n"));
        assert!(received.ends_with(b"tail-before-finreadyfinished"));
        Ok(())
    });
    assert_eq!(seen.input_finished, 1);
}

#[test]
fn input_outlives_output() {
    let (seen, ..) = serve(true, |socket| {
        socket.write_all(
            b"CONNECT upstream.example:443 HTTP/1.1\r\n\
                  Host: upstream.example:443\r\n\
                  \r\n",
        )?;

        let mut received = Vec::new();
        socket.read_until(&mut received, b"\r\n\r\nready")?;
        socket.write_all(b"first")?;
        socket.read_to_end(&mut received)?;
        assert!(received.ends_with(b"first"));
        socket.write_all(b"after-finish")?;
        socket.shutdown(Shutdown::Write)?;
        Ok(())
    });

    assert_eq!(seen.after_finish, b"after-finish".len(),);
    assert_eq!(seen.input_finished, 1);
}

#[test]
fn tls_finish_after_switch() {
    for prefix in [
        b"".as_slice(),
        b"GET /wait HTTP/1.1\r\nHost: x\r\n\r\n".as_slice(),
    ] {
        let harness = Pair::bind().expect("TLS duplex listener");
        let plan = Plan::new(harness.addr(), Duration::from_secs(10)).build();
        harness
            .run(
                |context, listener| {
                    let counters = Duplex::default();
                    let state = State {
                        counters: &counters,
                        finish_output_on_input: false,
                        hold_output_on_finish: false,
                    };
                    let mut reports = Plan::try_reports(&plan).expect("retirement plan");
                    ConnectDispatch::serve_with(
                        plan.with_bound(listener),
                        endpoint::Config::from(
                            support::KEYS.try_server([], None).expect("TLS server config"),
                        ),
                        context,
                        state,
                        Config::new(server::MAX_CONNECTIONS)
                            .with_budget(Budget::new(Bound::new(4096), 0)),
                        &mut reports,
                    )
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("server execution");
                    client::Shutdown.try_observe(reports).expect("native reclamation");
                    assert_eq!(counters.snapshot().input_finished, 1);
                    assert!(counters.failures.take().is_empty());
                    assert!(counters.timer_failures.take().is_empty());
                    Ok::<(), Infallible>(())
                },
                |address| {
                    let client = sockets::Tls::connect(
                        address,
                        support::KEYS.try_client([]).expect("TLS client config"),
                        Ipv4Addr::LOCALHOST.into(),
                    )
                    .expect("TLS duplex connect");
                    let mut input = prefix.to_vec();
                    input.extend_from_slice(
                        b"CONNECT upstream.example:443 HTTP/1.1\r\nHost: upstream.example:443\r\n\r\ntail-before-fin",
                    );
                    let received = client.close_after(&input).expect("TLS duplex close");
                    assert!(
                        received.ends_with(b"tail-before-finreadyfinished"),
                        "TLS switch with prefix {:?}: received {:?}",
                        String::from_utf8_lossy(prefix),
                        String::from_utf8_lossy(&received),
                    );
                },
            )
            .expect("TLS duplex harness");
    }
}

#[test]
fn drain_stops_input() {
    use sark_core::life::session;

    let harness = Pair::bind().expect("draining duplex listener");
    let lifetime = session::Config::try_new(Duration::from_millis(100), Duration::from_millis(250))
        .expect("duplex lifetime");
    let plan = Plan::new(harness.addr(), Duration::from_secs(10))
        .build()
        .session(lifetime);
    harness
        .run(
            |context, listener| {
                let counters = Duplex::default();
                let state = State {
                    counters: &counters,
                    finish_output_on_input: false,
                    hold_output_on_finish: true,
                };
                let mut reports = Plan::try_reports(&plan).expect("retirement plan");
                ConnectDispatch::serve(
                    plan.with_bound(listener),
                    context,
                    state,
                    Config::new(server::MAX_CONNECTIONS)
                        .with_budget(Budget::new(Bound::new(4096), 0)),
                    &mut reports,
                )
                .as_ref()
                .map_err(|error| error.cause())
                .expect("server execution");
                client::Shutdown.try_observe(reports).expect("native reclamation");
                let seen = counters.snapshot();
                assert_eq!(seen.input_finished, 1);
                assert_eq!(seen.after_finish, 0);
                Ok::<(), Infallible>(())
            },
            |address| {
                let mut socket = TcpStream::connect(address).expect("draining duplex connect");
                socket
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("drain timeout");
                socket.write_all(
                    b"CONNECT upstream.example:443 HTTP/1.1\r\nHost: upstream.example:443\r\n\r\n",
                ).expect("draining CONNECT");
                let expected = b"HTTP/1.1 200 Connection Established\r\n\r\nreadyfinished";
                let mut received = vec![0; expected.len()];
                socket
                    .read_exact(&mut received)
                    .expect("duplex input finish");
                assert_eq!(received, expected);
                socket
                    .write_all(b"after-finish")
                    .expect("late duplex input");
                let mut tail = Vec::new();
                if let Err(cause) = socket.read_to_end(&mut tail) {
                    assert_eq!(
                        cause.kind(),
                        io::ErrorKind::ConnectionReset,
                        "draining duplex close: {cause:?}",
                    );
                }
                assert!(tail.is_empty());
            },
        )
        .expect("draining duplex harness");
}

#[test]
fn runs_scoped_duplex() {
    for kind in [Kind::Single, Kind::Multiple, Kind::Conditional] {
        let harness = Pair::bind().expect("bind scoped duplex listener");
        let plan = server::Plan::new(harness.addr(), Duration::from_secs(5))
            .build()
            .gated_scoped();
        harness
            .run(
                |context, listener| {
                    let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("server resources");
                    let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
                    let built = context.try_build(layout);
                    match built {
                        Ok(exec) => {
                                            let result = exec.run(
                                (), (),
                                |(), _, session| {
                                    let state = DUPLEX_STATE;
                                    let config = Config::new(server::MAX_CONNECTIONS)
                                        .with_budget(Budget::new(Bound::new(4096), 0));
                                    let (install, deadline) = plan.into_install(wire::Identity);
                                    let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
                                    let prepared = install.prepare(hash, &mut session.driver()).expect("listener preparation");
                                    let binding = prepared.binding(session.driver().driver_ref());
                                    let mut watch = listener::Watch::new();
                                    let (watcher, wait) = watch.split();
                                    match kind {
                                        Kind::Multiple => {
                                                let app = MultiDuplexApplication::try_new(&state, config, mode::Disabled, binding, deadline, &clock).expect("duplex app");
                                                let listener = prepared.build(app, watcher, &mut session.driver()).expect("listener build");
                                                let date = Interval::<KeyTag<1>>::every_second(&mut session.driver()).expect("Date interval");
                                                let root = run::Root::new(listener, &clock, date);
                                                let done = match Session::admit(session, (), None) {
                                                    Ok(session) => session.drive_until::<_, _, Infallible, _>(root, wait),
                                                    Err(failed) => {
                                                        drop(root);
                                                        drop(wait);
                                                        failed
                                                    }
                                                };
                                                let done = match done.finish() {
                                                    Ok(output) => Ok(output),
                                                    Err(lending::Error::Build(never)) => match never {},
                                                    Err(lending::Error::Run(cause)) => Err(cause),
                                                };
                                                watch.finish(done)
                                                    .as_ref().map_err(|cause| cause.cause())
                                                    .expect("session").as_ref().expect("drive");
                                        }
                                        Kind::Single => {
                                                let app = SingleDuplexApplication::try_new(&state, config, mode::Disabled, binding, deadline, &clock).expect("duplex app");
                                                let listener = prepared.build(app, watcher, &mut session.driver()).expect("listener build");
                                                let date = Interval::<KeyTag<1>>::every_second(&mut session.driver()).expect("Date interval");
                                                let root = run::Root::new(listener, &clock, date);
                                                let done = match Session::admit(session, (), None) {
                                                    Ok(session) => session.drive_until::<_, _, Infallible, _>(root, wait),
                                                    Err(failed) => {
                                                        drop(root);
                                                        drop(wait);
                                                        failed
                                                    }
                                                };
                                                let done = match done.finish() {
                                                    Ok(output) => Ok(output),
                                                    Err(lending::Error::Build(never)) => match never {},
                                                    Err(lending::Error::Run(cause)) => Err(cause),
                                                };
                                                watch.finish(done)
                                                    .as_ref().map_err(|cause| cause.cause())
                                                    .expect("session").as_ref().expect("drive");
                                        }
                                        Kind::Conditional => {
                                            let bytes = String::from("borrowed");
                                            let state = branches::State {
                                                bytes: bytes.as_bytes(), source: Cell::new(0), driver: PhantomData,
                                            };
                                                let app = branches::App::try_new(&state, config, mode::Disabled, binding, deadline, &clock).expect("duplex app");
                                                let listener = prepared.build(app, watcher, &mut session.driver()).expect("listener build");
                                                let date = Interval::<KeyTag<1>>::every_second(&mut session.driver()).expect("Date interval");
                                                let root = run::Root::new(listener, &clock, date);
                                                let done = match Session::admit(session, (), None) {
                                                    Ok(session) => session.drive_until::<_, _, Infallible, _>(root, wait),
                                                    Err(failed) => {
                                                        drop(root);
                                                        drop(wait);
                                                        failed
                                                    }
                                                };
                                                let done = match done.finish() {
                                                    Ok(output) => Ok(output),
                                                    Err(lending::Error::Build(never)) => match never {},
                                                    Err(lending::Error::Run(cause)) => Err(cause),
                                                };
                                                watch.finish(done)
                                                    .as_ref().map_err(|cause| cause.cause())
                                                    .expect("session").as_ref().expect("drive");
                                                assert_eq!(state.source.get(), bytes.len());
                                        }
                                    }
                                },
                                &mut reports,
                            );
                            result.as_ref().map_err(|error| error.cause()).expect("driver retirement");
                            client::Shutdown.try_observe(reports).expect("native reclamation");
                        }
                        Err(ref cause) => assert!(built.is_ok(), "driver creation: {:?}", cause.kind()),
                    }
                    Ok::<(), Infallible>(())
                },
                |address| {
                    let mut socket = TcpStream::connect(address).expect("connect scoped duplex client");
                    socket
                        .set_read_timeout(Some(Duration::from_secs(3)))
                        .expect("set response deadline");
                    socket
                        .write_all(
                            b"CONNECT upstream.example:443 HTTP/1.1\r\nHost: upstream.example:443\r\n\r\n",
                        )
                        .expect("write CONNECT request");
                    socket.shutdown(Shutdown::Write).expect("finish duplex input");
                    let mut response = Vec::new();
                    socket.read_to_end(&mut response).expect("read CONNECT response");
                    assert!(response.starts_with(b"HTTP/1.1 200 Connection Established\r\n\r\n"));
                },
            )
            .expect("scoped duplex harness");
    }
}
