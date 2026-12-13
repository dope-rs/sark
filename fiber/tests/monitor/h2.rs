use crate::common;
use dope::core::executor::{Build as _, session::PROPAGATE};
use dope_test::{harness::Executor, reclaim::Events};
use o3::buffer::resident::Domain;
use std::pin::pin;

use std::{
    cell::Cell,
    convert::Infallible,
    io::{Read as _, Write as _},
    num::NonZero,
    time::Duration,
};

use common::h2::{
    apps::{H2TaskApp, REFUSALS, REFUSE_BODY},
    events::{Credit, CreditLog, Faults, Log},
    facts::State,
    peer::Peer,
    server::{CONFIG, Request, Server},
};
use common::server::Plan;
use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule;
use dope::core::driver::settings::claim::Needs;
use dope::manifold::network::{
    listener::{self, handler::Application},
    wire,
};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_test::{alloc::Tracker, harness::server::Pair, setup};
use o3::base::cell::region::Seed;
use sark_core::http::field::metadata::{block::Validation, hpack::decode::Admission};
use sark_core::{
    life::{mode::Observed, session::report::On},
    manifold::stream::Boundary,
};
use sark_h2::{
    conn::{self, event::Rejected},
    frame::numbers,
};

#[test]
fn construction_owns_alloc() {
    let server = Server::new(CONFIG, 1, State::default());
    let plan = server
        .try_plan(([127, 0, 0, 1], 0).into())
        .expect("calibration plan");
    let layout = Needs::from_tree(&plan)
        .and_then(|needs| needs.exact::<timing::Throughput>())
        .expect("calibration layout");
    let mut reports = Events::default();
    let allocs = Executor((), layout)
        .try_run(&mut reports, |core, domain: &mut Domain, root| {
            use dope::core::driver::{Binding, schedule::ready::node::owner};
            let budget = domain
                .try_budget(0, root.split().1.split().1.rank::<0>())
                .expect("calibration budget");
            let binding = Binding::new(
                core.driver_ref().timer(),
                owner::Capacity::from(plan.connections()),
            );
            let events = Cell::new(Vec::new());
            let mut causes = Vec::new();
            let (pending, _) = plan
                .tasks(1)
                .observe(Log(&events, &mut causes))
                .into_install::<wire::Identity, _>(wire::Identity);
            Seed::scope(&mut (), |seed, ()| {
                let brand = seed.token();
                let handler = H2TaskApp::try_h2::<KeyTag<0>, wire::Identity, _, _>(
                    brand,
                    &server.state,
                    sark_fiber::Config::new(1),
                    pending,
                    binding,
                )
                .expect("H2 calibration");
                let handler = pin!(handler);
                let seed = core.driver_ref().random_seed();
                Tracker::count(|| {
                    Application::<KeyTag<0>>::connection(handler.as_ref(), seed, (), &budget)
                        .map(drop)
                        .expect("connection")
                })
                .1
            })
        })
        .expect("calibration");
    reports.assert_empty();
    for (left, expected) in [(2, "Book(Exhausted)"), (1, "Tasks(Exhausted)")] {
        Pair::bind()
            .expect("listener")
            .run(
                |context, listener| {
                    let server = Server::new(CONFIG, 1, State::default());
                    let plan = server
                        .try_plan(listener.local_addr())
                        .expect("plan")
                        .with_bound(listener);
                    let layout = Needs::from_tree(&plan)
                        .and_then(|needs| needs.exact::<timing::Throughput>())
                        .expect("resources");
                    let events = Cell::new(Vec::new());
                    let mut causes = Vec::new();
                    let mut reports = Plan::reports(layout);
                    Executor(context, layout)
                        .try_run(&mut reports, |session, domains, root| {
                            Seed::scope(&mut (), |seed, ()| {
                                let brand = seed.token();
                                let driver = session.driver();
                                {
                                    let watch = listener::Watch::new();
                                    let hash =
                                        HashState::new(driver, listener::Domain::for_listener(0));
                                    let (pending, prepared) = plan
                                        .tasks(1)
                                        .observe(Log(&events, &mut causes))
                                        .prepare_in(
                                            wire::Identity,
                                            hash,
                                            driver,
                                            root.split().1.split().1.rank::<0>(),
                                        )
                                        .expect("H2 storage");

                                    let factory = H2TaskApp::try_h2(
                                        brand,
                                        &server.state,
                                        sark_fiber::Config::new(1),
                                        pending,
                                        prepared.binding(driver.driver_ref()),
                                    )
                                    .expect("H2 application");
                                    let listener = prepared
                                        .build(factory, &watch, driver, domains)
                                        .expect("H2 listener");

                                    PROPAGATE
                                        .run(session, listener, Duration::from_secs(2), |app| {
                                            Tracker::fail_after(allocs - left, || {
                                                app.run(()).map(|_| ())
                                            })
                                        })
                                        .expect("runtime")
                                        .expect("drive");
                                };
                            })
                        })
                        .expect("native lifecycle");
                    reports.assert_empty();
                    assert_eq!(causes, [expected]);
                    Ok::<_, Infallible>(())
                },
                |address| {
                    let mut socket = Peer::try_open(address, Duration::from_secs(3)).expect("peer");
                    assert_eq!(socket.read(&mut [0]).expect("rejected connection"), 0);
                },
            )
            .expect("pair");
    }
}

#[test]
fn stream_failure_isolated() {
    use std::rc::Rc;

    use common::{
        chunks::Trace,
        route::body::stream::{Failure, StreamFailureDispatch},
    };
    use sark_core::{
        http::field::{Entry, Pseudo, Value},
        literal,
    };
    use sark_h2::conn::event::Event;

    Pair::bind()
        .expect("listener")
        .run(
            |context, listener| {
                let plan = Server::new(CONFIG, 2, State::default())
                    .try_plan(listener.local_addr())
                    .expect("plan")
                    .with_bound(listener);
                let layout = Needs::from_tree(&plan)
                    .and_then(|needs| needs.exact::<timing::Throughput>())
                    .expect("resources");
                let mut reports = Plan::reports(layout);
                let cause = String::from("read-failed");
                let trace = Rc::new(Trace::default());
                let state = Failure {
                    cause: &cause,
                    trace: Rc::clone(&trace),
                };
                let mut causes = Vec::new();
                Executor(context, layout)
                    .try_run(&mut reports, |session, domains, root| {
                        Seed::scope(&mut (), |seed, ()| {
                            let brand = seed.token();
                            let driver = session.driver();
                            {
                                let watch = listener::Watch::new();
                                let hash =
                                    HashState::new(driver, listener::Domain::for_listener(0));
                                let (pending, prepared) = plan
                                    .tasks(2)
                                    .report(On(Faults(&mut causes)))
                                    .prepare_in(
                                        wire::Identity,
                                        hash,
                                        driver,
                                        root.split().1.split().1.rank::<0>(),
                                    )
                                    .expect("H2 storage");

                                let router = StreamFailureDispatch::try_h2(
                                    brand,
                                    &state,
                                    sark_fiber::Config::new(2),
                                    pending,
                                    prepared.binding(driver.driver_ref()),
                                )
                                .expect("H2 application");
                                let listener = prepared
                                    .build(router, &watch, driver, domains)
                                    .expect("H2 listener");

                                PROPAGATE
                                    .run(session, listener, Duration::from_secs(2), |app| {
                                        app.run(()).map(|_| ())
                                    })
                                    .expect("runtime")
                                    .expect("drive")
                            };
                        })
                    })
                    .expect("native lifecycle");
                reports.assert_empty();
                assert_eq!(causes, [format!("{cause:?}")]);
                assert_eq!(trace.polls.get(), 4);
                assert_eq!(trace.drops.get(), 2);
                assert!(!trace.moved.get());
                Ok::<_, Infallible>(())
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("peer");
                let streams = [b"/later".as_slice(), b"/next"].map(|path| {
                    let mut fields = Request::new(path).try_headers().expect("fields");
                    fields[0] = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET")));
                    client
                        .egress()
                        .request(fields, Boundary::End)
                        .expect("request")
                });
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_flush().expect("flush");
                let mut rest = [b"before-error".as_slice(), b"next"];
                let mut headers = [false; 2];
                let mut done = [false; 2];
                let mut input = [0; 4096];
                while !done.iter().all(|done| *done) {
                    let read = peer.socket.read(&mut input).expect("responses");
                    assert_ne!(read, 0, "connection remains open");
                    let _ = peer
                        .client
                        .ingress()
                        .ingest(&input[..read])
                        .expect("ingress");
                    while let Some(event) = Peer::try_event(peer.client).expect("decode input") {
                        let (id, boundary) = match &event {
                            Event::Head {
                                stream_id: id,
                                boundary,
                                ..
                            }
                            | Event::Data {
                                stream_id: id,
                                boundary,
                                ..
                            } => (*id, *boundary),
                            Event::StreamReset {
                                stream_id: id,
                                error,
                                ..
                            } => {
                                assert_eq!(*id, streams[0]);
                                assert_eq!(*error, numbers::ErrorCode::InternalError);
                                assert!(!done[0], "one reset");
                                done[0] = true;
                                continue;
                            }
                            Event::GoAway { .. } => panic!("sibling must survive"),
                            _ => continue,
                        };
                        let slot = streams
                            .iter()
                            .position(|stream| *stream == id)
                            .expect("stream");
                        if let Event::Head { head, .. } = event {
                            headers[slot] = head
                                .fields()
                                .iter()
                                .any(|field| field.name == b":status" && field.value == b"200");
                        } else if let Event::Data { data, .. } = event {
                            for part in data.chunks() {
                                rest[slot] = rest[slot].strip_prefix(part).expect("body segment");
                            }
                        }
                        if boundary == Boundary::End {
                            assert_eq!(slot, 1, "failed stream cannot end successfully");
                            done[slot] = true;
                        }
                    }
                    peer.try_flush().expect("flush control");
                }
                assert_eq!(headers, [true; 2]);
                assert_eq!(rest, [b"".as_slice(); 2]);
                let mut fields = Request::new(b"/later").try_headers().expect("HEAD fields");
                fields[0] = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"HEAD")));
                let head = peer
                    .client
                    .egress()
                    .request(fields, Boundary::End)
                    .expect("HEAD");
                peer.try_flush().expect("flush HEAD");
                let (headers, body) = peer.try_response(head).expect("reused task slot");
                assert!(
                    headers
                        .iter()
                        .any(|field| field.name == b":status" && field.value == b"200")
                );
                assert!(body.is_empty());
            },
        )
        .expect("pair");
}

#[test]
fn response_cause_once() {
    use common::h2::{facts::GuardProbe, server::CONNECT, tls::Rpc};
    use sark_core::life::audit;
    use sark_grpc::server::{Bank, config::Limits};
    use sark_h2::frame::{self, controls::Settings};

    for mixed in [false, true] {
        Pair::bind()
            .expect("listener")
            .run(
                |context, listener| {
                    let server = Server::new(
                        CONFIG,
                        2,
                        State {
                            guard: Some(GuardProbe::default()),
                            ..State::try_body().expect("response owner")
                        },
                    );
                    let plan = server
                        .try_plan(listener.local_addr())
                        .expect("plan")
                        .with_bound(listener)
                        .with_streams(NonZero::new(2).expect("streams"));
                    let defaults = Limits::default();
                    let limits =
                        Limits::try_new(2, defaults.bytes(), defaults.input(), defaults.output())
                            .expect("calls");
                    let bank = Bank::<Rpc>::try_new(plan.connections().count(), limits)
                        .expect("gRPC bank");
                    let storage = setup::Value(bank);
                    let layout = Needs::from_tree(&plan)
                        .and_then(|needs| needs.resolve::<timing::Throughput>())
                        .expect("resources");
                    let mut reports = Plan::reports(layout);
                    let events = Cell::new(Vec::new());
                    let credit = Cell::new(Credit::default());
                    let mut causes = Vec::new();
                    let mut stray = Vec::new();
                    let mut place = Default::default();
                    context
                        .try_build(layout, &mut place)
                        .map_err(|error| format!("{:?}", error.kind()))
                        .expect("driver creation")
                        .run(
                            storage,
                            (),
                            |(), storage, session, domains, root| {
                                Seed::scope(&mut (), |seed, ()| {
                                    let brand = seed.token();
                                    let driver = session.driver();
                                    let wire = wire::Identity;
                                    let watch = listener::Watch::new();
                                    let hash =
                                        HashState::new(driver, listener::Domain::for_listener(0));
                                    let tasks = plan.tasks(2);
                                    let grant = root.split().1.split().1.rank::<0>();
                                    let fiber = sark_fiber::Config::new(2);
                                    if mixed {
                                        let bank = storage.pinned().get_ref();
                                        let (pending, prepared) = tasks
                                            .report(On(Faults(&mut causes)))
                                            .prepare_in(wire, hash, driver, grant)
                                            .expect("prepare");

                                        let router = H2TaskApp::try_h2_grpc(
                                            brand,
                                            &server.state,
                                            fiber,
                                            pending,
                                            prepared.binding(driver.driver_ref()),
                                            bank,
                                        )
                                        .expect("H2 application");
                                        let listener = prepared
                                            .build(router, &watch, driver, domains)
                                            .expect("mixed listener");
                                        PROPAGATE
                                            .run(session, listener, Duration::from_secs(2), |app| {
                                                app.run(()).map(|_| ())
                                            })
                                            .expect("runtime")
                                            .expect("drive");
                                    } else {
                                        let (pending, prepared) = tasks
                                            .observe(CreditLog {
                                                log: Log(&events, &mut causes),
                                                state: &credit,
                                            })
                                            .report(On(Faults(&mut stray)))
                                            .prepare_in(wire, hash, driver, grant)
                                            .expect("H2 storage");

                                        let router = H2TaskApp::try_h2(
                                            brand,
                                            &server.state,
                                            fiber,
                                            pending,
                                            prepared.binding(driver.driver_ref()),
                                        )
                                        .expect("H2 application");
                                        let listener = prepared
                                            .build(router, &watch, driver, domains)
                                            .expect("H2 listener");

                                        PROPAGATE
                                            .run(session, listener, Duration::from_secs(2), |app| {
                                                app.run(()).map(|_| ())
                                            })
                                            .expect("runtime")
                                            .expect("drive");
                                    }
                                })
                            },
                            &mut reports,
                        )
                        .map_err(|error| error.failure())
                        .expect("native lifecycle");
                    reports.assert_empty();
                    assert!(stray.is_empty(), "{stray:?}");
                    assert_eq!(server.state.stream.polls.get(), 0);
                    assert_eq!(server.state.stream.drops.get(), 1);
                    assert_eq!(server.state.duplex_drops.get(), 1);
                    assert!(server.state.body.take().is_none());
                    let guard = server.state.guard.as_ref().expect("guard");
                    assert_eq!(guard.checks.get(), 1);
                    assert_eq!(guard.handlers.get(), 0);
                    assert_eq!(
                        server.state.header.get(),
                        Some(*b"retained-after-pseudo-fields")
                    );
                    if !mixed {
                        let events = events.into_inner();
                        let mut rejected = 0;
                        for stream in events.iter().filter_map(|&(kind, stream)| {
                            (kind == "exchange-rejected").then_some(stream)
                        }) {
                            rejected += 1;
                            assert!(
                                events
                                    .iter()
                                    .filter_map(|&(kind, id)| {
                                        (id == stream
                                            && matches!(
                                                kind,
                                                "response-committed"
                                                    | "terminal"
                                                    | "exchange-retired"
                                            ))
                                        .then_some(kind)
                                    })
                                    .eq(["terminal", "exchange-retired"])
                            );
                        }
                        assert_eq!(rejected, 6);
                        assert!(
                            credit.into_inner().audit.expect("final audit").is_zero(
                                audit::Capability::RESPONSE_STAGING_OWNER_BYTES
                                    .union(audit::Capability::TRANSPORT_RESPONSE_OWNER_BYTES),
                            )
                        );
                    }
                    assert_eq!(
                        causes,
                        ["HeaderEncode(List { used: 0, name: 7, value: 3, limit: 1 })"; 6]
                    );
                    Ok::<_, Infallible>(())
                },
                |address| {
                    let (mut socket, mut client) =
                        Peer::try_connect(address, Duration::from_secs(3)).expect("peer");
                    let mut peer = Peer::new(&mut socket, &mut client);
                    peer.try_flush().expect("preface");
                    let mut setting = Vec::new();
                    Settings::new(frame::Ack::Required, &[0, 6, 0, 0, 0, 1])
                        .expect("header limit")
                        .encode(&mut setting)
                        .expect("setting frame");
                    peer.socket
                        .write_all(&setting)
                        .expect("restrict response headers");
                    for path in [
                        Some(b"/quick".as_slice()),
                        Some(b"/stream"),
                        Some(b"/unbounded"),
                        Some(b"/missing"),
                        Some(b"/guarded/body"),
                        None,
                    ] {
                        let stream = match path {
                            Some(path) => Request::new(path)
                                .try_start(peer.client, Boundary::End)
                                .expect("request"),
                            None => peer
                                .client
                                .egress()
                                .request(CONNECT, Boundary::More)
                                .expect("CONNECT"),
                        };
                        peer.try_flush().expect("flush");
                        assert_eq!(
                            peer.try_reset(stream).expect("response reset"),
                            numbers::ErrorCode::EnhanceYourCalm
                        );
                    }
                    setting.clear();
                    Settings::new(frame::Ack::Required, &[0, 6, 0, 1, 0, 0])
                        .expect("restore header limit")
                        .encode(&mut setting)
                        .expect("setting frame");
                    peer.socket
                        .write_all(&setting)
                        .expect("restore response headers");
                    let next = Request::new(b"/quick")
                        .try_start(peer.client, Boundary::End)
                        .expect("follow-up");
                    peer.try_flush().expect("flush follow-up");
                    assert_eq!(
                        peer.try_response(next).expect("surviving connection").1,
                        b"quick"
                    );
                },
            )
            .expect("pair");
    }
}

#[test]
fn preserves_preface_cause() {
    Pair::bind()
        .expect("H2 harness")
        .run(
            |context, listener| {
                let events = Cell::new(Vec::new());
                let mut causes = Vec::new();
                Server::new(CONFIG, 2, State::default())
                    .try_run(context, listener, Observed::new(Log(&events, &mut causes)))
                    .expect("H2 setup");
                assert_eq!(
                    causes,
                    ["BadPreface { offset: 0, expected: 80, actual: 88 }"],
                );
                Ok::<_, Infallible>(())
            },
            |address| {
                let mut socket =
                    Peer::try_open(address, Duration::from_secs(3)).expect("H2 peer connection");
                socket
                    .write_all(b"XRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
                    .expect("invalid preface");
                socket.read_to_end(&mut Vec::new()).expect("H2 close");
            },
        )
        .expect("H2 diagnostic runtime");
}

#[test]
fn keeps_queued_rejection() {
    use sark_h2::stream::Id;
    let harness = Pair::bind().expect("H2 harness");
    let (mut socket, mut client) =
        Peer::try_connect(harness.addr(), Duration::from_secs(3)).expect("H2 peer connection");
    let stream = Request::new(b"/blocked")
        .try_start(&mut client, Boundary::More)
        .expect("start H2 request");
    Peer::new(&mut socket, &mut client)
        .try_faults(stream)
        .expect("queue rejected trailers and fatal headers");
    harness
        .run(
            |context, listener| {
                let events = Cell::new(Vec::new());
                let mut causes = Vec::new();
                Server::new(CONFIG, 2, State::default())
                    .try_run(context, listener, Observed::new(Log(&events, &mut causes)))
                    .expect("H2 setup");
                let mut expected = [
                    format!(
                        "{:?}",
                        Rejected {
                            admit: Admission::Admitted,
                            sealed: Validation::Malformed,
                            finished: Validation::Malformed,
                        }
                    ),
                    format!(
                        "{:?}",
                        conn::Error::ParseError(numbers::ParseError::Stream {
                            kind: numbers::Type::Headers,
                            actual: Id::CONNECTION,
                        })
                    ),
                ];
                causes.sort_unstable();
                expected.sort_unstable();
                assert_eq!(causes, expected);
                Ok::<_, Infallible>(())
            },
            |_| {
                socket.read_to_end(&mut Vec::new()).expect("H2 close");
            },
        )
        .expect("H2 diagnostic runtime");
}

#[test]
fn json_fails_before_data() {
    let harness = Pair::bind().expect("H2 harness");
    let (mut socket, mut client) =
        Peer::try_connect(harness.addr(), Duration::from_secs(3)).expect("H2 peer connection");
    let stream = Request::new(b"/large")
        .try_start(&mut client, Boundary::More)
        .expect("start JSON request");
    let mut peer = Peer::new(&mut socket, &mut client);
    for _ in 1..2 * schedule::LIMIT {
        peer.try_send(stream, b"!", Boundary::More)
            .expect("queue JSON DATA");
    }
    peer.try_send(stream, b"!", Boundary::End)
        .expect("JSON FIN");
    peer.try_flush().expect("flush queued JSON DATA");
    harness
        .run(
            |context, listener| {
                let events = Cell::new(Vec::new());
                let credit = Cell::new(Credit::default());
                let mut causes = Vec::new();
                Server::new(CONFIG, 2, State::default())
                    .try_run(
                        context,
                        listener,
                        Observed::new(CreditLog {
                            log: Log(&events, &mut causes),
                            state: &credit,
                        }),
                    )
                    .expect("H2 setup");
                let credit = credit.into_inner();
                assert_eq!(causes, ["Parse(Invalid)"]);
                assert_eq!(credit.reserved, (1, 1));
                assert_eq!(credit.released, credit.reserved);
                assert_eq!(credit.closing, Some((0, 0)));
                assert!(!credit.invalid);
                Ok::<_, Infallible>(())
            },
            |_| {
                assert_eq!(
                    peer.try_reset(stream).expect("JSON request reset"),
                    numbers::ErrorCode::ProtocolError,
                );
                let followup = Request::new(b"/quick")
                    .try_start(peer.client, Boundary::End)
                    .expect("start follow-up request");
                peer.try_flush().expect("flush follow-up");
                let (_, bodies) = peer
                    .try_statuses(&[followup], b"200")
                    .expect("follow-up response after JSON reset");
                assert_eq!(bodies, [b"quick".as_slice()]);
            },
        )
        .expect("H2 JSON cleanup runtime");
}

#[test]
fn refuses_admitted_resp() {
    use o3::depot::array;
    use sark_core::{
        http::field::{Entry, Pseudo, Value},
        literal,
    };
    use sark_h2::conn::event::Event;

    Pair::bind()
        .expect("listener")
        .run(
            |context, listener| {
                let meter = Tracker::begin();
                {
                    let server = Server::new(CONFIG, 1, State::default());
                    let plan = server
                        .try_plan(listener.local_addr())
                        .expect("plan")
                        .with_bound(listener);
                    let layout = Needs::from_tree(&plan)
                        .and_then(|needs| needs.exact::<timing::Throughput>())
                        .expect("resources");
                    let mut reports = Plan::reports(layout);
                    let mut calls = array::Vec::<u32, 2>::default();
                    Executor(context, layout)
                        .try_run(&mut reports, |session, domains, root| {
                            Seed::scope(&mut (), |seed, ()| {
                                let brand = seed.token();
                                let driver = session.driver();
                                let watch = listener::Watch::new();
                                let hash =
                                    HashState::new(driver, listener::Domain::for_listener(0));
                                let (pending, prepared) = plan
                                    .tasks(1)
                                    .report(On(Faults(&mut calls)))
                                    .prepare_in(
                                        wire::Identity,
                                        hash,
                                        driver,
                                        root.split().1.split().1.rank::<0>(),
                                    )
                                    .expect("H2 storage");
                                let router = H2TaskApp::try_h2(
                                    brand,
                                    &server.state,
                                    sark_fiber::Config::new(1),
                                    pending,
                                    prepared.binding(driver.driver_ref()),
                                )
                                .expect("H2 application");
                                let listener = prepared
                                    .build(router, &watch, driver, domains)
                                    .expect("H2 listener");
                                PROPAGATE
                                    .run(session, listener, Duration::from_secs(3), |app| {
                                        app.run(()).map(|_| ())
                                    })
                                    .expect("runtime")
                                    .expect("drive");
                            })
                        })
                        .expect("native lifecycle");
                    reports.assert_empty();
                    assert_eq!(calls.as_slice(), &[1, 5]);
                    assert_eq!(REFUSALS.take(), (4, 2, 2));
                }
                let activity = meter.finish();
                assert_eq!(activity.allocations, activity.deallocations);
                assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
                Ok::<_, Infallible>(())
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("peer");
                let mut peer = Peer::new(&mut socket, &mut client);
                for mode in [b"0".as_slice(), b"control", b"1", b"control"] {
                    let mut fields = Request::new(b"/refuse")
                        .try_named(mode)
                        .expect("request fields");
                    fields[0] = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET")));
                    let stream = peer
                        .client
                        .egress()
                        .request(fields, Boundary::End)
                        .expect("request");
                    peer.try_flush().expect("flush");
                    if mode != b"control" {
                        let mut input = [0; 16 << 10];
                        loop {
                            match peer.try_next(&mut input).expect("event") {
                                Event::StreamReset {
                                    stream_id: id,
                                    error,
                                    ..
                                } if id == stream => {
                                    assert_eq!(error, numbers::ErrorCode::InternalError);
                                    break;
                                }
                                Event::Head { stream_id: id, .. }
                                | Event::Data { stream_id: id, .. }
                                | Event::Trailers { stream_id: id, .. }
                                    if id == stream =>
                                {
                                    panic!("response before reset")
                                }
                                Event::GoAway { .. } => panic!("connection shutdown"),
                                _ => {}
                            }
                        }
                    } else {
                        let (_, bodies) = peer
                            .try_statuses(&[stream], b"200")
                            .expect("control response");
                        assert_eq!(bodies.len(), 1);
                        assert_eq!(bodies[0].as_slice(), &REFUSE_BODY[..]);
                    }
                }
            },
        )
        .expect("pair");
}
