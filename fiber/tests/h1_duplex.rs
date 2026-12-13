pub mod common;

use dope_test::harness::Executor;
use std::{
    cell::Cell,
    convert::Infallible,
    io::{self, Read, Write},
    marker::PhantomData,
    net::{Shutdown, SocketAddr, TcpStream},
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
    route::keep::events::Log,
    server::{self, Plan},
    support,
};
use dope::{
    core::io::socket::Listener,
    core::{
        driver::route::KeyTag,
        executor::session::{OBSERVE, PROPAGATE},
    },
    manifold::app::receive::limits::Budget,
    manifold::{
        network::{listener, wire},
        timing::interval::Interval,
    },
    runtime::random::HashState,
};
use dope_test::{
    harness::{
        peer::{self, Peer, Stream},
        server::Pair,
    },
    turn,
};
use o3::{base::cell::region::Seed, buffer::hold::limits::Bound};
use sark_core::life::{audit, mode};
use sark_fiber::Config;
use sark_h1::server::run;

const CONFIG: Config<Budget> =
    Config::new(server::MAX_CONNECTIONS).with_budget(Budget::new(Bound::new(4096), 0));
const CONNECT: &[u8] =
    b"CONNECT upstream.example:443 HTTP/1.1\r\nHost: upstream.example:443\r\n\r\n";
const TAIL: &[u8] =
    b"CONNECT upstream.example:443 HTTP/1.1\r\nHost: upstream.example:443\r\n\r\ntail-before-fin";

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
    let mut reports = Plan::reports(layout);
    Executor((), layout)
        .try_run(&mut reports, |session, domains, root| {
            Seed::scope(&mut (), |seed, ()| {
                let brand = seed.token();
                let (install, deadline) = plan.into_install(wire::Identity);
                let hash = HashState::new(session.driver(), listener::Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, session.driver(), root.split().1.split().1.rank::<0>())
                    .expect("listener preparation");
                let binding = prepared.binding(session.driver().driver_ref());
                let router = ConnectDispatch::try_new::<wire::Identity, _, _, _, _>(
                    brand,
                    &state,
                    CONFIG,
                    mode::Observed::new(Log::<stacks::Step>(
                        &events,
                        &audit,
                        &state.counters.diagnostics,
                    )),
                    binding,
                    deadline,
                    &clock,
                )
                .expect("duplex app");
                let watch = listener::Watch::new();
                let listener = prepared
                    .build(router, &watch, session.driver(), domains)
                    .expect("listener build");
                let date =
                    Interval::<KeyTag<1>>::every_second(session.driver()).expect("Date interval");
                let root = run::Root::new(listener, &clock, date);
                PROPAGATE
                    .run(session, root, Duration::from_secs(5), |app| {
                        Peer::at(address)
                            .with(client, |peer| {
                                turn::TEST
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
        })
        .expect("server");
    client::Shutdown
        .try_observe(reports)
        .expect("native reclamation");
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
    for (version, header, early) in [
        ("HTTP/1.0", "Connection: keep-alive\r\n", true),
        ("HTTP/1.1", "", true),
        ("HTTP/1.1", "Connection: upgrade\r\n", true),
        ("HTTP/1.1", "", false),
    ] {
        let (seen, ..) = serve(false, move |socket| {
            let mut received = Vec::new();
            let suffix = if early {
                let request = format!(
                    "CONNECT upstream.example:443 {version}\r\nHost: upstream.example:443\r\n{header}\r\nearly"
                );
                socket.write_all(request.as_bytes())?;
                socket.read_until(&mut received, b"\r\n\r\nearlyready")?;
                socket.write_all(b"later")?;
                socket.read_until(&mut received, b"earlyreadylater")?;
                b"finished".as_slice()
            } else {
                socket.write_all(TAIL)?;
                b"tail-before-finreadyfinished"
            };
            socket.shutdown(Shutdown::Write)?;
            socket.read_to_end(&mut received)?;
            assert!(
                received
                    .strip_prefix(version.as_bytes())
                    .is_some_and(|rest| rest.starts_with(b" 200 Connection Established\r\n\r\n"))
            );
            assert!(received.ends_with(suffix));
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
fn input_outlives_output() {
    let (seen, ..) = serve(true, |socket| {
        socket.write_all(CONNECT)?;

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
                    Plan::try_tls::<ConnectDispatch, _>(
                        plan.with_bound(listener),
                        context,
                        state,
                        CONFIG,
                        support::KEYS,
                    )
                    .expect("TLS server execution and reclamation");
                    assert_eq!(counters.snapshot().input_finished, 1);
                    assert!(counters.failures.take().is_empty());
                    assert!(counters.timer_failures.take().is_empty());
                    Ok::<(), Infallible>(())
                },
                |address| {
                    let client = sockets::Tls::connect(
                        address,
                        support::KEYS.try_client([]).expect("TLS client config"),
                    )
                    .expect("TLS duplex connect");
                    let input = [prefix, TAIL].concat();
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
                Plan::try_serve::<ConnectDispatch, _>(
                    plan.with_bound(listener),
                    context,
                    state,
                    CONFIG,
                )
                .expect("server claims and reclamation");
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
                socket.write_all(CONNECT).expect("draining CONNECT");
                const EXPECTED: &[u8] = b"HTTP/1.1 200 Connection Established\r\n\r\nreadyfinished";
                let mut received = [0; EXPECTED.len()];
                socket
                    .read_exact(&mut received)
                    .expect("duplex input finish");
                assert_eq!(received.as_slice(), EXPECTED);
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
        let plan = Plan::new(harness.addr(), Duration::from_secs(5)).build();
        harness
            .run(
                |context, listener| {
                    let plan = plan.with_bound(listener);
                    match kind {
                        Kind::Single => Plan::try_serve::<SingleDuplexApplication<_, _>, _>(
                            plan,
                            context,
                            DUPLEX_STATE,
                            CONFIG,
                        ),
                        Kind::Multiple => Plan::try_serve::<MultiDuplexApplication<_, _>, _>(
                            plan,
                            context,
                            DUPLEX_STATE,
                            CONFIG,
                        ),
                        Kind::Conditional => {
                            let (plan, clock, layout) =
                                plan.gated_scoped().prepare().expect("server resources");
                            let mut reports = Plan::reports(layout);
                            Executor(context, layout)
                                .try_run(&mut reports, |session, domains, root| {
                                    let (install, deadline) = plan.into_install(wire::Identity);
                                    let hash = HashState::new(
                                        session.driver(),
                                        listener::Domain::for_listener(0),
                                    );
                                    let prepared = install
                                        .prepare(
                                            hash,
                                            session.driver(),
                                            root.split().1.split().1.rank::<0>(),
                                        )
                                        .expect("listener preparation");
                                    let binding = prepared.binding(session.driver().driver_ref());
                                    let mut watch = listener::Watch::new();
                                    let (watcher, wait) = watch.split();
                                    let bytes = String::from("borrowed");
                                    let state = branches::State {
                                        bytes: bytes.as_bytes(),
                                        source: Cell::new(0),
                                        driver: PhantomData,
                                    };
                                    let app = branches::App::try_new(
                                        &state,
                                        CONFIG,
                                        mode::Disabled(()),
                                        binding,
                                        deadline,
                                        &clock,
                                    )
                                    .expect("duplex app");
                                    let listener = prepared
                                        .build(app, watcher, session.driver(), domains)
                                        .expect("listener build");
                                    let date =
                                        Interval::<KeyTag<1>>::every_second(session.driver())
                                            .expect("Date interval");
                                    let root = run::Root::new(listener, &clock, date);
                                    let done = OBSERVE
                                        .run(session, root, (), |app| app.drive_until((), wait));
                                    let (drive, shutdown) = watch.finish(done).expect("session");
                                    assert!(shutdown.is_none(), "{shutdown:?}");
                                    let _ = drive.expect("drive");
                                    assert_eq!(state.source.get(), bytes.len());
                                })
                                .expect("driver retirement");
                            client::Shutdown
                                .try_observe(reports)
                                .expect("native reclamation");
                            Ok(())
                        }
                    }
                    .expect("scoped duplex");
                    Ok::<(), Infallible>(())
                },
                |address| {
                    let mut socket =
                        TcpStream::connect(address).expect("connect scoped duplex client");
                    socket
                        .set_read_timeout(Some(Duration::from_secs(3)))
                        .expect("set response deadline");
                    socket.write_all(CONNECT).expect("write CONNECT request");
                    socket
                        .shutdown(Shutdown::Write)
                        .expect("finish duplex input");
                    let mut response = Vec::new();
                    socket
                        .read_to_end(&mut response)
                        .expect("read CONNECT response");
                    assert!(response.starts_with(b"HTTP/1.1 200 Connection Established\r\n\r\n"));
                },
            )
            .expect("scoped duplex harness");
    }
}
