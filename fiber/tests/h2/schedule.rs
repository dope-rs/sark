use crate::common;
use dope::core::executor::session::PROPAGATE;
use dope_fiber::session::Drive as _;
use dope_test::harness::Executor;

use std::{array, cell::Cell, net::SocketAddr, task::Poll, time::Duration};

use common::{
    h2::{
        apps::{H2TaskApp, LARGE_JSON},
        events::{Count, Log},
        facts::{GuardProbe, Identity, ROUTE, State},
        peer::Peer,
        server::{CONFIG, Request, Server},
    },
    server::Plan,
};
use dope::core::driver::schedule;
use dope::core::driver::settings::claim::Needs;
use dope::core::io::socket::Listener;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_fiber::task::PollFn;
use dope_test::{
    harness::{server::Pair, signals::Progress as _},
    turn,
};
use o3::base::cell::region::Seed;
use sark_core::http::field::metadata::block::Response;
use sark_core::{
    life::mode,
    manifold::{
        deadline::{self, config::Config},
        stream::Boundary,
    },
};
use sark_h2::conn::{
    config::{self, capacity},
    machine::Connection,
};

#[test]
fn pre_fin_yields() {
    Server::check(CONFIG, 8, |peer| {
        let large = Request::new(b"/large")
            .try_start(peer.client, Boundary::More)
            .expect("start large H2 request");
        peer.try_send(large, LARGE_JSON, Boundary::End)
            .expect("H2 peer send");
        let quick = Request::new(b"/quick")
            .try_start(peer.client, Boundary::End)
            .expect("start quick H2 request");
        peer.try_flush().expect("H2 peer flush");

        let (order, bodies) = peer
            .try_statuses(&[large, quick], b"200")
            .expect("H2 peer statuses");
        let bodies = <[Vec<u8>; 2]>::try_from(bodies).expect("two response bodies");
        assert_eq!(bodies[0], b"large");
        assert_eq!(bodies[1], b"quick");
        assert_eq!(
            order.first(),
            Some(&1),
            "cooperative JSON work must not head-of-line block a later stream",
        );
    })
    .expect("H2 fairness runtime")
    .expect("H2 peer connection");
}

#[test]
fn completion_yields_build() {
    const BURST: usize = 64;

    let harness = Pair::bind().expect("H2 harness");
    harness
        .check(
            move |context, listener| {
                Server::new(CONFIG, 128, State::default()).try_run(
                    context,
                    listener,
                    mode::Disabled(()),
                )
            },
            |address| {
                let (mut task_io, mut task) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let (mut burst_io, mut peer) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");

                let build = Request::new(b"/large")
                    .try_start(&mut task, Boundary::More)
                    .expect("start cooperative H2 build");
                let mut task = Peer::new(&mut task_io, &mut task);
                task.try_send(build, LARGE_JSON, Boundary::End)
                    .expect("H2 peer send");
                task.try_flush().expect("H2 peer flush");
                let burst = array::from_fn::<_, BURST, _>(|_| {
                    Request::new(b"/quick")
                        .try_start(&mut peer, Boundary::End)
                        .expect("H2 completion burst")
                });
                let mut peer = Peer::new(&mut burst_io, &mut peer);
                peer.try_flush().expect("H2 peer flush");

                let (_, body) = task.try_response(build).expect("H2 peer response");
                assert_eq!(
                    body, b"large",
                    "completion delivery on another owner must not starve request construction",
                );

                let (_, bodies) = peer.try_statuses(&burst, b"200").expect("H2 peer statuses");
                assert_eq!(bodies.len(), BURST);
                assert!(bodies.iter().all(|body| body == b"quick"));
            },
            |result| result.expect("H2 server"),
        )
        .expect("H2 completion/build fairness runtime");
}

#[test]
fn close_cancels_once() {
    for streamed in [false, true] {
        let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
        let address = listener.local_addr();
        let server = Server::new(CONFIG, 2, State::default());
        let plan = server.try_plan(address).expect("plan").with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.exact::<timing::Throughput>())
            .expect("resources");
        let mut reports = Plan::reports(layout);
        let facts = Cell::new(Vec::new());
        let mut faults = Vec::new();
        Executor((), layout)
            .try_run(&mut reports, |session, domains, root| {
                Seed::scope(&mut (), |seed, ()| {
                    let brand = seed.token();
                    let wire = wire::Identity;
                    {
                        let watch = listener::Watch::new();
                        let driver = session.driver();
                        let hash = HashState::new(driver, listener::Domain::for_listener(ROUTE));
                        let (pending, prepared) = plan
                            .tasks(2)
                            .observe(Log(&facts, &mut faults))
                            .prepare_in(wire, hash, driver, root.split().1.split().1.rank::<0>())
                            .expect("install");

                        let router = H2TaskApp::try_h2(
                            brand,
                            &server.state,
                            sark_fiber::Config::new(2),
                            pending,
                            prepared.binding(driver.driver_ref()),
                        )
                        .expect("H2 application");
                        let listener = prepared
                            .build(router, &watch, driver, domains)
                            .expect("observed H2 listener");
                        PROPAGATE
                            .run(session, listener, Duration::from_secs(3), |app| {
                                let (mut socket, mut client) =
                                    Peer::try_connect(address, Duration::from_secs(3))
                                        .expect("H2 peer connection");
                                let path = if streamed {
                                    b"/stream".as_slice()
                                } else {
                                    b"/blocked"
                                };
                                let first = Request::new(path)
                                    .try_start(&mut client, Boundary::End)
                                    .expect("first task");
                                let second = Request::new(path)
                                    .try_start(&mut client, Boundary::End)
                                    .expect("second task");
                                assert_ne!(first, second);
                                Peer::new(&mut socket, &mut client)
                                    .try_flush()
                                    .expect("H2 peer flush");
                                turn::TEST
                                    .try_wait(
                                        app,
                                        &Count {
                                            facts: &facts,
                                            event: if streamed {
                                                "response-committed"
                                            } else {
                                                "task-admitted"
                                            },
                                        },
                                        2,
                                    )
                                    .expect("H2 progress");
                                assert_eq!(
                                    Count {
                                        facts: &facts,
                                        event: "task-admitted"
                                    }
                                    .hits(),
                                    2
                                );
                                drop(socket);
                                drop(client);
                                turn::TEST
                                    .try_wait(
                                        app,
                                        &Count {
                                            facts: &facts,
                                            event: if streamed {
                                                "exchange-retired"
                                            } else {
                                                "task-cancelled"
                                            },
                                        },
                                        2,
                                    )
                                    .expect("H2 progress");
                                let observed = facts.take();
                                let mut cancels = observed
                                    .iter()
                                    .filter_map(|&(kind, stream)| {
                                        (kind == "task-cancelled")
                                            .then_some(Identity::from(stream).wire())
                                    })
                                    .collect::<Vec<_>>();
                                facts.set(observed);
                                cancels.sort_unstable();
                                let mut expected =
                                    [u64::from(first.into_u32()), u64::from(second.into_u32())];
                                expected.sort_unstable();
                                if streamed {
                                    assert!(
                                        cancels.is_empty(),
                                        "ready tasks are not cancelled twice"
                                    );
                                    for event in ["task-poll-ready", "exchange-retired"] {
                                        assert_eq!(
                                            Count {
                                                facts: &facts,
                                                event
                                            }
                                            .hits(),
                                            2
                                        );
                                    }
                                    assert_eq!(server.state.stream.drops.get(), 2);
                                    assert!(!server.state.stream.moved.get());
                                } else {
                                    assert_eq!(cancels, expected);
                                }
                            })
                            .expect("runtime");
                    };
                })
            })
            .expect("H2 topology");
        assert_eq!(server.state.observed(), (false, None), "{faults:?}");
        reports.assert_empty();
    }
}

#[test]
fn burst_wakes_siblings() {
    const TASKS: usize = 5;
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let address = listener.local_addr();
    let server = Server::new(CONFIG, TASKS, State::default());
    let plan = server.try_plan(address).expect("plan").with_bound(listener);
    let layout = Needs::from_tree(&plan)
        .and_then(|needs| needs.exact::<timing::Throughput>())
        .expect("resources");
    let mut reports = Plan::reports(layout);
    let facts = Cell::new(Vec::new());
    let mut faults = Vec::new();
    Executor((), layout)
        .try_run(&mut reports, |session, domains, root| {
            Seed::scope(&mut (), |seed, ()| {
                let brand = seed.token();
                let wire = wire::Identity;
                {
                    let watch = listener::Watch::new();
                    let driver = session.driver();
                    let hash = HashState::new(driver, listener::Domain::for_listener(ROUTE));
                    let (pending, prepared) = plan
                        .tasks(TASKS)
                        .observe(Log(&facts, &mut faults))
                        .prepare_in(wire, hash, driver, root.split().1.split().1.rank::<0>())
                        .expect("H2 storage");

                    let router = H2TaskApp::try_h2(
                        brand,
                        &server.state,
                        sark_fiber::Config::new(TASKS),
                        pending,
                        prepared.binding(driver.driver_ref()),
                    )
                    .expect("H2 application");
                    let listener = prepared
                        .build(router, &watch, driver, domains)
                        .expect("H2 listener");

                    let start = driver.driver_ref().clock().now().into();
                    PROPAGATE
                        .run(session, listener, (start, Duration::from_secs(3)), |app| {
                            let (mut socket, mut client) =
                                Peer::try_connect(address, Duration::from_secs(3))
                                    .expect("H2 peer connection");
                            for _ in 0..TASKS {
                                Request::new(b"/parked")
                                    .try_start(&mut client, Boundary::End)
                                    .expect("parked task");
                            }
                            Peer::new(&mut socket, &mut client)
                                .try_flush()
                                .expect("H2 peer flush");
                            assert!(client.protocol().queued() == 0);
                            let pending = Count {
                                facts: &facts,
                                event: "task-poll-pending",
                            };
                            app.drive(
                                (start, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if pending.hits() < TASKS as u32 {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("first waits");
                            assert_eq!(pending.hits(), TASKS as u32);
                            let next = start
                                .try_add(Duration::from_secs(1))
                                .expect("second wait time");
                            let mut yielded = false;
                            let snapshot = app
                                .drive(
                                    (next, Duration::from_secs(3)),
                                    PollFn::new(|context| {
                                        if !yielded {
                                            yielded = true;
                                            context.wake();
                                            return Poll::Pending;
                                        }
                                        Poll::Ready(pending.hits() - TASKS as u32)
                                    }),
                                )
                                .expect("second waits");
                            assert_eq!(snapshot, TASKS as u32);
                            drop(socket);
                            drop(client);
                            let cancels = Count {
                                facts: &facts,
                                event: "task-cancelled",
                            };
                            app.drive(
                                (next, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if cancels.hits() < TASKS as u32 {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("cancelled waits");
                            assert_eq!(cancels.hits(), TASKS as u32);
                        })
                        .expect("runtime");
                };
            })
        })
        .expect("H2 topology");
    assert_eq!(server.state.observed(), (false, None), "{faults:?}");
    reports.assert_empty();
}

#[test]
fn renewals_precede_tasks() {
    use common::h2::events::{Probe, Rejection, Renewals, Wait};
    use common::h2::tls::{Rpc, UNARY_HEAD};
    use sark_core::{
        http::field::{Entry, Lower, Value},
        literal,
    };
    use sark_grpc::server::{Bank, config::Limits};
    use sark_h2::frame::{
        self, Block,
        layout::Headers,
        numbers::{ErrorCode, Increment},
        payload::Continuation,
    };
    use std::{io::Write as _, time::Instant};

    const STREAMS: usize = schedule::LIMIT + 1;
    const TOTAL: Duration = Duration::from_millis(10);
    for (phase, capacity) in [
        (deadline::Phase::BodyIdle, STREAMS + 2),
        (deadline::Phase::Head, 2),
        (deadline::Phase::Head, 1),
        (deadline::Phase::ResponseAdmission, STREAMS + 2),
    ] {
        let protocol = config::Config {
            stream_capacity: capacity,
            payload_capacity: capacity::Payload::new(STREAMS, STREAMS + 1)
                .expect("retained body owners"),
            ..Default::default()
        };
        let split = phase == deadline::Phase::Head;
        let pressure = phase == deadline::Phase::ResponseAdmission;
        let timer = if split {
            Config::try_new(deadline::Phase::Total, TOTAL)
                .expect("total deadline")
                .try_with(deadline::Phase::Head, Duration::from_secs(1))
                .expect("header deadline")
        } else {
            Config::try_new(deadline::Phase::BodyIdle, Duration::from_secs(1))
                .expect("body deadline")
                .try_with(deadline::Phase::Handler, Duration::from_secs(1))
                .expect("handler deadline")
                .try_with(deadline::Phase::ResponseAdmission, Duration::from_secs(1))
                .expect("response deadline")
                .try_with(deadline::Phase::Total, Duration::from_secs(2))
                .expect("total deadline")
        };
        let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
        let address = listener.local_addr();
        let mut limits = CONFIG;
        if pressure {
            limits.max_outbound_bytes = 1;
        }
        let server =
            Server::new(limits, 1, State::with_guard(GuardProbe::default())).with_config(protocol);
        let plan = server.try_plan(address).expect("plan").with_bound(listener);
        let layout = Needs::from_tree(&plan)
            .and_then(|needs| needs.exact::<timing::Throughput>())
            .expect("resources");
        let mut reports = Plan::reports(layout);
        let observed = Renewals::default();
        let mut reserved = [false; STREAMS];
        let slots = [const { Cell::new(None) }; 9];
        let bank = Bank::<Rpc>::try_new(
            plan.connections().count(),
            Limits::try_new(
                protocol.stream_capacity,
                Limits::default().bytes(),
                Default::default(),
                Default::default(),
            )
            .expect("stream slots"),
        )
        .expect("gRPC bank");
        Executor((), layout)
            .try_run(&mut reports, |session, domains, root| {
                Seed::scope(&mut (), |seed, ()| {
                    let brand = seed.token();
                    let wire = wire::Identity;
                    let watch = listener::Watch::new();
                    let driver = session.driver();
                    let hash = HashState::new(driver, listener::Domain::for_listener(ROUTE));
                    let (pending, prepared) = plan
                        .tasks(1)
                        .observe(if pressure {
                            Probe::Pressure(&slots)
                        } else {
                            Probe::Renew(&observed, &mut reserved)
                        })
                        .prepare_in(wire, hash, driver, root.split().1.split().1.rank::<0>())
                        .expect("H2 storage");
                    let router = H2TaskApp::try_h2_grpc(
                        brand,
                        &server.state,
                        sark_fiber::Config::new(1),
                        pending,
                        prepared.binding(driver.driver_ref()),
                        &bank,
                    )
                    .expect("H2 application")
                    .with_timer(timer);
                    let listener = prepared
                        .build(router, &watch, driver, domains)
                        .expect("H2 listener");

                    let start = driver.driver_ref().clock().now().into();
                    PROPAGATE
                        .run(session, listener, (start, Duration::from_secs(3)), |app| {
                            let mut socket = Peer::try_open(address, Duration::from_secs(3))
                                .expect("H2 peer connection");
                            let mut config = protocol;
                            config.local_settings.initial_window_size = 0;
                            let mut client = Connection::<Response>::with_config(config)
                                .expect("H2 peer capacity");
                            if pressure {
                                use Rejection::{Committed, Expired, Finished};

                                let mut peer = Peer::new(&mut socket, &mut client);
                                Request::new(b"/quick")
                                    .try_start(peer.client, Boundary::End)
                                    .expect("stalled DATA stream");
                                peer.try_flush().expect("request");
                                let wall = Instant::now();
                                for (seconds, expected) in [
                                    (0, Committed),
                                    (0, Finished),
                                    (1, Expired(deadline::Phase::ResponseAdmission)),
                                    (2, Expired(deadline::Phase::Total)),
                                ] {
                                    if expected == Finished {
                                        let mut burst = Vec::new();
                                        for _ in &slots[1..] {
                                            Request::new(b"/missing")
                                                .try_start(peer.client, Boundary::End)
                                                .expect("empty 404");
                                        }
                                        Peer::new(&mut burst, peer.client)
                                            .try_flush()
                                            .expect("batch rejected heads");
                                        peer.socket.write_all(&burst).expect("one burst");
                                    }
                                    let at =
                                        start.try_add(Duration::from_secs(seconds)).expect("tick");
                                    while !slots.iter().any(|slot| slot.get() == Some(expected)) {
                                        assert!(
                                            wall.elapsed() < Duration::from_secs(3),
                                            "{expected:?}"
                                        );
                                        app.turn(at)
                                            .expect("blocked HEADERS turn")
                                            .wait(at, Duration::ZERO)
                                            .expect("fixed deadline");
                                    }
                                    if seconds == 1 {
                                        assert_eq!(slots[0].get(), Some(Committed));
                                    }
                                }
                                assert_eq!(slots[0].get(), Some(Expired(deadline::Phase::Total)));
                                return;
                            }
                            if split {
                                let mut bytes = Vec::new();
                                Peer::new(&mut bytes, &mut client)
                                    .try_flush()
                                    .expect("H2 preface");
                                let mut rpc = UNARY_HEAD;
                                rpc[5] = Entry::new(
                                    literal!(Lower::try_bytes(b"grpc-timeout")),
                                    literal!(Value::try_bytes(b"2m")),
                                );
                                let http = Request::new(b"/segmented").try_headers().expect("path");
                                let reuse = capacity == 1;
                                for (base, fields) in [(0, rpc.as_slice()), (8, http.as_slice())] {
                                    let key = client
                                        .egress()
                                        .request_key(fields, Boundary::More)
                                        .expect("body stream");
                                    let wire = client.protocol().output().0;
                                    let block = &wire[frame::HEADER_LEN..];
                                    Headers::new(
                                        key.id(),
                                        Boundary::More,
                                        Block::More,
                                        None,
                                        &block[..1],
                                    )
                                    .expect("initial fragment")
                                    .encode(&mut bytes)
                                    .expect("headers");
                                    socket.write_all(&bytes).expect("H2 fragment");
                                    bytes.clear();
                                    Continuation::new(key.id(), Block::End, &block[1..])
                                        .expect("final fragment")
                                        .encode(&mut bytes)
                                        .expect("continuation");
                                    client.consume(wire.len());
                                    let (id, ticks) = if reuse {
                                        client
                                            .egress()
                                            .try_cancel(key, ErrorCode::Cancel)
                                            .expect("RPC reset");
                                        let next = client
                                            .egress()
                                            .request(http.as_slice(), Boundary::More)
                                            .expect("reuse RPC slot");
                                        Peer::new(&mut bytes, &mut client)
                                            .try_flush()
                                            .expect("new HTTP head");
                                        (next, [0, 6, 10, 16].as_slice())
                                    } else if base == 0 {
                                        (key.id(), [0, 6].as_slice())
                                    } else {
                                        (key.id(), [0, 6, 10].as_slice())
                                    };
                                    for &ms in ticks {
                                        if ms == 6 {
                                            socket.write_all(&bytes).expect("complete H2 head");
                                            bytes.clear();
                                        }
                                        let at = start
                                            .try_add(Duration::from_millis(base + ms))
                                            .expect("clock tick");
                                        let guard = Instant::now();
                                        let heads = usize::from((reuse || base != 0) && ms != 0);
                                        let expired = ms == if reuse { 16 } else { 10 };
                                        loop {
                                            let left = Cell::new(Duration::MAX);
                                            app.turn(at)
                                                .expect("H2 turn")
                                                .wait(Wait(at, &left), Duration::ZERO)
                                                .expect("listener deadline");
                                            let ready = match ms {
                                                0 => left.get() == TOTAL,
                                                6 if reuse => observed.heads.get() == 1,
                                                6 if base == 0 => {
                                                    left.get() == Duration::from_millis(2)
                                                }
                                                6 => {
                                                    observed.heads.get() == 1
                                                        && left.get() == Duration::from_millis(4)
                                                }
                                                10 if reuse => {
                                                    left.get() == Duration::from_millis(6)
                                                }
                                                _ => observed.expired.get().is_some(),
                                            };
                                            if ready {
                                                break;
                                            }
                                            assert!(
                                                guard.elapsed() < Duration::from_secs(3),
                                                "reuse={reuse} {base}+{ms} ms, wait {:?}, heads {}",
                                                left.get(),
                                                observed.heads.get()
                                            );
                                        }
                                        assert_eq!(observed.heads.get(), heads);
                                        assert_eq!(
                                            observed.expired.get(),
                                            expired.then_some((id, deadline::Phase::Total))
                                        );
                                    }
                                    if reuse {
                                        break;
                                    }
                                }
                                return;
                            }
                            let streams = array::from_fn::<_, STREAMS, _>(|_| {
                                Request::new(b"/segmented")
                                    .try_start(&mut client, Boundary::More)
                                    .expect("body stream")
                            });
                            let guarded = Request::new(b"/guarded/body")
                                .try_start(&mut client, Boundary::More)
                                .expect("guarded request");
                            observed.guarded.set(Some(guarded));
                            Peer::new(&mut socket, &mut client)
                                .try_flush()
                                .expect("body heads");
                            app.drive(
                                (start, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if observed.heads.get() <= STREAMS
                                        || observed.guard.get().is_none()
                                    {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("body admissions");

                            let parked = Request::new(b"/parked")
                                .try_start(&mut client, Boundary::End)
                                .expect("parked task");
                            Peer::new(&mut socket, &mut client)
                                .try_flush()
                                .expect("parked request");
                            let handler = start
                                .try_add(Duration::from_millis(250))
                                .expect("handler start time");
                            app.drive(
                                (handler, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if observed.pending.get() == 0 {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("registered task timer");

                            Peer::new(&mut socket, &mut client)
                                .try_send(guarded, b"discarded", Boundary::End)
                                .expect("guard input completion");
                            for stream in streams {
                                Peer::new(&mut socket, &mut client)
                                    .try_send(stream, b"first-", Boundary::More)
                                    .expect("timely body progress");
                            }
                            Peer::new(&mut socket, &mut client)
                                .try_flush()
                                .expect("partial body");
                            let partial = start
                                .try_add(Duration::from_millis(500))
                                .expect("partial body time");
                            app.drive(
                                (partial, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if observed.ready.get() != STREAMS {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("lazy body renewal");
                            assert_eq!(observed.guard.get(), Some(Rejection::Finished));

                            let due = handler
                                .try_add(Duration::from_secs(1))
                                .expect("handler expiry time");
                            app.drive(
                                (due, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if !observed.cancelled.get() {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("expiry before task repoll");
                            assert_eq!(observed.pending.get(), 1);
                            assert_eq!(
                                observed.expired.get(),
                                Some((parked, deadline::Phase::Handler))
                            );
                            assert_eq!(observed.guard.get(), Some(Rejection::Finished));
                            let credit = Increment::new(7).expect("guarded body credit");
                            Peer::new(&mut socket, &mut client)
                                .try_credit(guarded, credit)
                                .expect("resume committed DATA");
                            app.drive(
                                (due, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if observed.guard.get() != Some(Rejection::Rejected) {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("guarded DATA completed after admission deadline");
                        })
                        .expect("runtime");
                })
            })
            .expect("H2 topology");
        assert_eq!(server.state.observed(), (false, None));
        reports.assert_empty();
    }
}

#[test]
fn deferred_guard_resumes() {
    use Boundary::{End, More};

    let mut config = CONFIG;
    config.max_outbound_bytes = 1;
    Pair::bind()
        .expect("H2 harness")
        .check(
            move |context, listener| {
                let state = State::with_guard(GuardProbe {
                    padded: true,
                    ..GuardProbe::default()
                });
                let server = Server::new(config, 1, state).with_config(config::Config {
                    payload_capacity: capacity::Payload::new(64, 1).expect("one header owner"),
                    hpack_encoder: capacity::Encoder {
                        header_list: 9 << 10,
                        ..Default::default()
                    },
                    ..Default::default()
                });
                server
                    .try_run(context, listener, mode::Disabled(()))
                    .map(|()| {
                        assert_eq!(server.state.guard_counts(), Some((8, 3)));
                        assert_eq!(server.state.stream.calls.get(), 1);
                    })
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer");
                let mut peer = Peer::new(&mut socket, &mut client);
                let body = b"/guarded/body".as_slice();
                let task = b"/guarded/task/denied".as_slice();
                let first = Request::new(body)
                    .try_start(peer.client, More)
                    .expect("fill header owner");
                let allow = [
                    b"/guarded/task/1".as_slice(),
                    b"/guarded/sync",
                    b"/guarded/stream",
                ]
                .map(|path| {
                    Request::new(path)
                        .try_start(peer.client, More)
                        .expect("defer guard with input open")
                });
                let [denied, held, partial] =
                    [(task, End), (body, More), (task, More)].map(|(path, boundary)| {
                        Request::new(path)
                            .try_start(peer.client, boundary)
                            .expect("guarded request")
                    });
                let streams = [first, denied, held, partial];
                for stream in [streams[0], streams[2]] {
                    peer.client
                        .egress()
                        .trail(stream, [])
                        .expect("guarded trailers");
                }
                peer.try_send(streams[3], b"a", More).expect("partial body");
                peer.try_send(streams[3], b"b", End).expect("body end");
                peer.try_flush().expect("guarded request burst");
                let (_, bodies) = peer
                    .try_statuses(&streams, b"401")
                    .expect("every deferred guard resumes after egress release");
                assert!(bodies.iter().all(|body| body == b"guarded"));

                for (stream, reply) in
                    allow
                        .into_iter()
                        .zip([b"allowed".as_slice(), b"allowed", b"alpha-beta-gamma"])
                {
                    peer.try_send(stream, &[], End).expect("empty DATA END");
                    peer.try_flush().expect("finish allowed input");
                    let (_, body) = peer.try_statuses(&[stream], b"200").expect("allowed reply");
                    assert_eq!(body[0], reply);
                }

                let ready = [b"/direct/count".as_slice(), b"/guarded/task/1"].map(|path| {
                    Request::new(path)
                        .try_start(peer.client, End)
                        .expect("defer complete guard behind empty response")
                });
                peer.try_flush().expect("ready guard burst");
                let (_, body) = peer.try_statuses(&ready, b"200").expect("complete guard");
                assert!(body[0].is_empty());
                assert_eq!(body[1], b"allowed");
            },
            |result| result.expect("H2 server"),
        )
        .expect("deferred guard runtime");
}
