use dope_test::harness::Executor;
use dope::core::executor::{session::PROPAGATE};
pub mod common;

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
use dope::core::executor::task::PollFn;
use dope::core::io::socket::Listener;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_test::{
    fibers,
    harness::{server::Pair, signals::Progress as _},
};
use o3::base::cell::region::Token;
use sark_core::{deadline, deadline::config::Config, life::mode, manifold::stream::Boundary};
use sark_h2::conn::{
    config::{self, capacity},
    machine::Connection,
};
use sark_http::field::metadata::block::Response;

#[test]
fn pre_fin_yields() {
    Server::check(
        CONFIG,
        8,
        |peer| {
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
        },
        |result| result.expect("H2 server"),
    )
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
                Peer::new(&mut task_io, &mut task)
                    .try_send(build, LARGE_JSON, Boundary::End)
                    .expect("H2 peer send");
                Peer::new(&mut task_io, &mut task)
                    .try_flush()
                    .expect("H2 peer flush");

                let mut burst = Vec::with_capacity(BURST);
                for _ in 0..BURST {
                    burst.push(
                        Request::new(b"/quick")
                            .try_start(&mut peer, Boundary::End)
                            .expect("start H2 completion burst member"),
                    );
                }
                Peer::new(&mut burst_io, &mut peer)
                    .try_flush()
                    .expect("H2 peer flush");

                let (_, body) = Peer::new(&mut task_io, &mut task)
                    .try_response(build)
                    .expect("H2 peer response");
                assert_eq!(
                    body, b"large",
                    "completion delivery on another owner must not starve request construction",
                );

                let (_, bodies) = Peer::new(&mut burst_io, &mut peer)
                    .try_statuses(&burst, b"200")
                    .expect("H2 peer statuses");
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
                Token::scope(|brand| {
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
                                fibers::TEST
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
                                fibers::TEST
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
                                    assert_eq!(
                                        Count {
                                            facts: &facts,
                                            event: "task-poll-ready"
                                        }
                                        .hits(),
                                        2
                                    );
                                    assert_eq!(
                                        Count {
                                            facts: &facts,
                                            event: "exchange-retired"
                                        }
                                        .hits(),
                                        2
                                    );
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
            Token::scope(|brand| {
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
    const STREAMS: usize = schedule::LIMIT + 1;
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let address = listener.local_addr();
    let protocol = config::Config {
        stream_capacity: STREAMS + 2,
        payload_capacity: capacity::Payload::new(STREAMS, STREAMS + 1)
            .expect("retained body owners"),
        ..Default::default()
    };
    let server =
        Server::new(CONFIG, 1, State::with_guard(GuardProbe::default())).with_config(protocol);
    let plan = server.try_plan(address).expect("plan").with_bound(listener);
    let layout = Needs::from_tree(&plan)
        .and_then(|needs| needs.exact::<timing::Throughput>())
        .expect("resources");
    let mut reports = Plan::reports(layout);
    let facts = Cell::new(Vec::new());
    let mut faults = Vec::new();
    Executor((), layout)
        .try_run(&mut reports, |session, domains, root| {
            Token::scope(|brand| {
                let timer = Config::try_new(deadline::Phase::BodyIdle, Duration::from_secs(1))
                    .expect("body deadline")
                    .try_with(deadline::Phase::Handler, Duration::from_secs(1))
                    .expect("handler deadline");
                let wire = wire::Identity;
                {
                    let watch = listener::Watch::new();
                    let driver = session.driver();
                    let hash = HashState::new(driver, listener::Domain::for_listener(ROUTE));
                    let (pending, prepared) = plan
                        .tasks(1)
                        .observe(Log(&facts, &mut faults))
                        .prepare_in(wire, hash, driver, root.split().1.split().1.rank::<0>())
                        .expect("H2 storage");
                    let due = timer;
                    let router = H2TaskApp::try_h2(
                        brand,
                        &server.state,
                        sark_fiber::Config::new(1),
                        pending,
                        prepared.binding(driver.driver_ref()),
                    )
                    .expect("H2 application")
                    .with_timer(due);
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
                            let streams = array::from_fn::<_, STREAMS, _>(|_| {
                                Request::new(b"/segmented")
                                    .try_start(&mut client, Boundary::More)
                                    .expect("body stream")
                            });
                            let guarded = Request::new(b"/guarded/body")
                                .try_start(&mut client, Boundary::More)
                                .expect("guarded request");
                            Peer::new(&mut socket, &mut client)
                                .try_flush()
                                .expect("body heads");
                            let heads = Count {
                                facts: &facts,
                                event: "head-admitted",
                            };
                            let commit = Count {
                                facts: &facts,
                                event: "response-committed",
                            };
                            app.drive(
                                (start, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if heads.hits() < STREAMS as u32 + 1 || commit.hits() == 0 {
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
                            let pending = Count {
                                facts: &facts,
                                event: "task-poll-pending",
                            };
                            app.drive(
                                (handler, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if pending.hits() == 0 {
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
                                    let observed = facts.take();
                                    let ready = streams.iter().all(|stream| {
                                        observed.iter().any(|&(kind, identity)| {
                                            kind == "pre-admission-reserved"
                                                && Identity::from(identity).wire()
                                                    == u64::from(stream.into_u32())
                                        })
                                    });
                                    facts.set(observed);
                                    if !ready {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("lazy body renewal");
                            let observed = facts.take();
                            assert_eq!(
                                observed
                                    .iter()
                                    .filter(|&&(kind, identity)| {
                                        kind == "input-finished"
                                            && Identity::from(identity).wire()
                                                == u64::from(guarded.into_u32())
                                    })
                                    .count(),
                                1,
                            );
                            facts.set(observed);

                            let due = handler
                                .try_add(Duration::from_secs(1))
                                .expect("handler expiry time");
                            let cancels = Count {
                                facts: &facts,
                                event: "task-cancelled",
                            };
                            app.drive(
                                (due, Duration::from_secs(3)),
                                PollFn::new(|context| {
                                    if cancels.hits() == 0 {
                                        context.wake();
                                        return Poll::Pending;
                                    }
                                    Poll::Ready(())
                                }),
                            )
                            .expect("expiry before task repoll");
                            assert_eq!(pending.hits(), 1);
                            let observed = facts.take();
                            let expired = observed
                                .iter()
                                .filter_map(|&(kind, stream)| {
                                    (kind == "exchange-deadline-expired")
                                        .then_some(Identity::from(stream).wire())
                                })
                                .collect::<Vec<_>>();
                            assert_eq!(expired, [u64::from(parked.into_u32())]);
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
fn deferred_guard_resumes() {
    use Boundary::{End, More};

    let mut config = CONFIG;
    config.max_outbound_bytes = 1;
    Pair::bind()
        .expect("H2 harness")
        .check(
            move |context, listener| {
                {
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
                        .map(|()| server.state.guard_counts())
                }
                .map(|actual| assert_eq!(actual, Some((4, 0))))
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer");
                let mut peer = Peer::new(&mut socket, &mut client);
                let body = b"/guarded/body".as_slice();
                let task = b"/guarded/task/denied".as_slice();
                let streams = [(body, More), (task, End), (body, More), (task, More)].map(
                    |(path, boundary)| {
                        Request::new(path)
                            .try_start(peer.client, boundary)
                            .expect("guarded request")
                    },
                );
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
            },
            |result| result.expect("H2 server"),
        )
        .expect("deferred guard runtime");
}
