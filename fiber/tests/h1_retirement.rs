use sark_fiber::server::Serve as _;
use std::convert::Infallible;
pub mod common;

use dope::core::io::{Reclaimed, Report as _};

use std::{
    cell::Cell,
    io::{Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    time::Duration,
};

use common::{
    client,
    h1::stacks::{self, Count, Probe, Step},
    route::{
        body::length::ClOverflowDispatch,
        chunked::peer::Peer,
        keep::{
            KeepAliveDispatch,
            events::{Log, MALFORMED_CHUNK, PENDING, Reservation, diagnose_h1},
        },
    },
    server::{self, Plan},
};
use dope::core::driver::route::KeyTag;
use dope::core::executor::{Build as _, session::Session};
use dope::core::io::socket::Listener;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing::interval::Interval;
use dope::runtime::random::HashState;
use dope_test::{
    fibers,
    harness::{peer, server::Pair, signals::LocalGate},
};
use o3::base::{cell::region::Token, time::Positive};
use sark_core::{
    body,
    deadline::{self, config},
    life::{mode, session::Config},
};
use sark_h1::server::run;

#[test]
fn retires_body() {
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let address = listener.local_addr();
    let plan = Plan::new(address, Duration::from_secs(10)).build();
    let mut reports = Plan::try_reports(&plan).expect("retirement plan");
    let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("resources");
    let events = Cell::new(Vec::new());
    let audits = Cell::new(None);
    let balance = Cell::new(None);
    let ready = LocalGate::new();
    let closed = LocalGate::new();
    let built = ().try_build(layout);
    let exec = match built {
        Ok(exec) => exec,
        Err(ref cause) => {
            assert!(built.is_ok(), "driver creation: {:?}", cause.kind());
            return;
        }
    };
    let result = exec.run(
        (),
        (),
        |(), _, session| {
            let (install, deadline) = plan.into_install(wire::Identity);
            let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
            let prepared = install
                .prepare(hash, &mut session.driver())
                .expect("listener preparation");
            let binding = prepared.binding(session.driver().driver_ref());
            let router = KeepAliveDispatch::try_new(
                &(),
                sark_fiber::Config::new(server::MAX_CONNECTIONS),
                mode::Observed::new(Reservation::new(
                    Log(&events, &audits),
                    ready.handle(),
                    closed.handle(),
                    &balance,
                )),
                binding,
                deadline,
                &clock,
            )
            .expect("observed app");
            let watch = listener::Watch::new();
            let listener = prepared
                .build(router, &watch, &mut session.driver())
                .expect("listener build");
            let date =
                Interval::<KeyTag<1>>::every_second(&mut session.driver()).expect("Date interval");
            let root = run::Root::new(listener, &clock, date);
            Session::run_for(session, root, Duration::from_secs(3), |app| {
                let mut socket = TcpStream::connect(address).expect("connect");
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .expect("timeout");
                socket.write_all(&PENDING.concat()).expect("first chunk");
                fibers::TEST
                    .try_wait(app, &ready.handle(), 1)
                    .expect("body admission");
                let recorded = events.take();
                let released = recorded.contains(&"pre-admission-released");
                events.set(recorded);
                assert!(!released);
                socket
                    .write_all(MALFORMED_CHUNK)
                    .expect("invalid next chunk");
                fibers::TEST
                    .try_wait(app, &closed.handle(), 1)
                    .expect("session close");
                let mut response = String::new();
                socket
                    .read_to_string(&mut response)
                    .expect("closed response");
                assert!(response.starts_with("HTTP/1.1 400 "));
            })
            .expect("runtime");
            assert!(watch.error().is_none(), "listener accept");
        },
        &mut reports,
    );
    result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("server teardown");
    for event in reports.into_events().expect("native reclamation") {
        client::Shutdown.report(event);
    }
    assert_eq!(audits.get(), None);
    assert_eq!(balance.get(), None);
    let events = events.into_inner();
    for expected in [
        "pre-admission-released",
        "request-owner-scope-closed",
        "terminal",
        "exchange-retired",
    ] {
        assert_eq!(
            events.iter().filter(|event| **event == expected).count(),
            1,
            "{expected}: {events:?}"
        );
    }
}

#[test]
fn retires_idle_generation() {
    let age =
        (Positive::try_new(Duration::from_millis(100))).expect("the fixture window is positive");
    let drain =
        (Positive::try_new(Duration::from_millis(250))).expect("the fixture window is positive");
    let (harness, plan) = Plan::isolated().expect("isolated listener");
    let server = plan.session(Config::new(age, drain));

    harness
        .run(
            |context, listener| {
                let mut reports = Plan::try_reports(&server).expect("retirement plan");
                ClOverflowDispatch::serve(
                    server.with_bound(listener),
                    context,
                    (),
                    sark_fiber::Config::new(server::MAX_CONNECTIONS),
                    &mut reports,
                )
                .as_ref()
                .map_err(|error| error.cause())
                .expect("server execution");
                for event in reports.into_events().expect("native reclamation") {
                    client::Shutdown.report(event);
                }
                Ok::<(), Infallible>(())
            },
            |bind| {
                let request = b"GET /ping HTTP/1.1\r\nHost: lifetime\r\n\r\n";
                let address = peer::Peer::at(bind);
                let socket = address
                    .try_read(Duration::from_secs(2))
                    .expect("first H1 generation");
                let mut first = Peer::new(socket);
                assert_eq!(
                    first.try_exchange(request).expect("lifetime response"),
                    (200, b"pong".to_vec())
                );
                drop(first.buffered);
                let mut eof = [0_u8; 1];
                assert_eq!(
                    first.socket.read(&mut eof).expect("read server-driven EOF"),
                    0
                );

                let socket = address
                    .try_read(Duration::from_secs(2))
                    .expect("second H1 generation");
                let mut second = Peer::new(socket);
                assert_eq!(
                    second.try_exchange(request).expect("lifetime response"),
                    (200, b"pong".to_vec())
                );
            },
        )
        .expect("server-driven H1 lifetime proof");
}

#[test]
fn completes_in_order() {
    let pair = Pair::bind().expect("listener");
    let address = pair.addr();
    let mut events = Vec::new();
    pair.run(
        |context, listener| {
            let log = Cell::new(Vec::new());
            let audits = Cell::new(None);
            let state = stacks::State {
                challenge: b"completion".to_vec(), admitted: Cell::new(false),
                invalid: Cell::new(false), sleep: Cell::new(None),
            };
            let plan = Plan::new(address, Duration::from_secs(10)).build();
            assert!(state.try_run(
                plan,
                context,
                listener,
                Probe(&log, &audits, diagnose_h1),
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("observed H1 server").1.events().expect("native reclamation").iter().all(|event| matches!(event, Reclaimed::Shutdown)));
            assert!(!state.invalid.get());
            assert_eq!(state.sleep.get(), None);
            assert_eq!(audits.get(), None);
            events = log.into_inner();
            Ok::<(), Infallible>(())
        },
        |address| {
            let mut socket = TcpStream::connect(address).expect("connect");
            socket.set_read_timeout(Some(Duration::from_secs(3))).expect("timeout");
            socket.write_all(b"GET /complete HTTP/1.1\r\nHost: proof\r\nX-Proof-Challenge: completion\r\nConnection: close\r\n\r\n").expect("request");
            let mut response = Vec::new();
            socket.read_to_end(&mut response).expect("response");
            assert!(response.windows(6).any(|part| part == b"200 OK"));
            assert!(response.ends_with(b"completion"));
        },
    ).expect("pair");
    assert_eq!(
        events,
        [
            Step::Opened,
            Step::Established,
            Step::Exchange,
            Step::Admitted,
            Step::Input,
            Step::Response,
            Step::Completed,
            Step::Retired,
            Step::Closed
        ],
    );
}

#[test]
fn deadline_after_eof() {
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let address = listener.local_addr();
    let deadline = config::Config::try_new(deadline::Phase::Handler, Duration::from_millis(500))
        .expect("handler deadline");
    let plan = Plan::new(address, Duration::from_secs(10))
        .build()
        .policy(deadline);
    let mut reports = Plan::try_reports(&plan).expect("retirement plan");
    let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("resources");
    let events = Cell::new(Vec::new());
    let audits = Cell::new(None);
    let state = stacks::State {
        challenge: b"cancellation".to_vec(),
        admitted: Cell::new(false),
        invalid: Cell::new(false),
        sleep: Cell::new(None),
    };
    let built = ().try_build(layout);
    let exec = match built {
        Ok(exec) => exec,
        Err(ref cause) => {
            assert!(built.is_ok(), "driver creation: {:?}", cause.kind());
            return;
        }
    };
    let result = exec.run(
        (), (),
        |(), _, session| {
            Token::scope(|brand| {
                let (install, deadline) = plan.into_install(wire::Identity);
                let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, &mut session.driver())
                    .expect("listener preparation");
                let binding = prepared.binding(session.driver().driver_ref());
                let router = stacks::Routes::try_new(
                    brand,
                    &state,
                    sark_fiber::Config::new(server::MAX_CONNECTIONS),
                    mode::Observed::new(Probe(&events, &audits, diagnose_h1)),
                    binding,
                    deadline,
                    &clock,
                )
                .expect("observed app");
                let watch = listener::Watch::new();
                let listener = prepared
                    .build(router, &watch, &mut session.driver())
                    .expect("listener build");
                let date = Interval::<KeyTag<1>>::every_second(
                    &mut session.driver(),
                )
                .expect("Date interval");
                let root = run::Root::new(listener, &clock, date);
                Session::run_for(session, root, Duration::from_secs(3), |app| {
                        let mut socket = TcpStream::connect(address).expect("connect");
                        socket.write_all(b"GET /cancel HTTP/1.1\r\nHost: proof\r\nX-Proof-Challenge: cancellation\r\n\r\n").expect("request");
                        let waiting = fibers::TEST.try_wait(app, &Count { events: &events, step: Step::Pending }, 1);
                        assert!(!state.invalid.get());
                        assert_eq!(state.sleep.get(), None);
                        waiting.expect("pending task");
                        assert!(state.admitted.get());
                        socket.shutdown(Shutdown::Write).expect("finish request input");
                        fibers::TEST.try_wait(app, &Count { events: &events, step: Step::Cancelled }, 1).expect("cancelled task");
                        fibers::TEST.try_wait(app, &Count { events: &events, step: Step::Closed }, 1).expect("closed session");
                        let recorded = events.take();
                        let retired = recorded.contains(&Step::Retired);
                        events.set(recorded);
                        assert!(retired);

            }).expect("runtime");
                assert!(watch.error().is_none(), "listener accept");
            })
        },
        &mut reports,
    );
    result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("server teardown");
    for event in reports.into_events().expect("native reclamation") {
        client::Shutdown.report(event);
    }
    assert!(!state.invalid.get());
    assert_eq!(state.sleep.get(), None);
    assert_eq!(audits.get(), None);
    let events = events.into_inner();
    assert!(events.contains(&Step::Pending));
    let events: Vec<_> = events
        .iter()
        .copied()
        .filter(|step| *step != Step::Pending)
        .collect();
    assert_eq!(
        events,
        [
            Step::Opened,
            Step::Established,
            Step::Exchange,
            Step::Admitted,
            Step::Input,
            Step::Deadline(deadline::Phase::Handler),
            Step::Cancelled,
            Step::Retired,
            Step::Closed
        ]
    );
}

#[test]
fn resume_failure() {
    let mut events = Vec::new();
    let pair = Pair::bind().expect("listener");
    let bind = pair.addr();
    pair.run(
        |context, listener| {
                let log = Cell::new(Vec::new());
                let audits = Cell::new(None);
                let state = stacks::State {
                    challenge: Vec::new(),
                    admitted: Cell::new(false),
                    invalid: Cell::new(false),
                    sleep: Cell::new(None),
                };
                let plan = Plan::new(bind, Duration::from_secs(10)).build();
                assert!(state.try_run(
                    plan,
                    context,
                    listener,
                    Log(&log, &audits),
                )
                .as_ref()
                .map_err(|error| error.cause())
                .expect("observed H1 server").1.events().expect("native reclamation").iter().all(|event| matches!(event, Reclaimed::Shutdown)));
                assert!(!state.invalid.get());
                assert_eq!(state.sleep.get(), None);
                assert_eq!(audits.get(), None);
                events = log.into_inner();
                Ok::<(), Infallible>(())
        },
        |bind| {
            let mut socket = TcpStream::connect(bind).expect("connect");
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .expect("timeout");
            let mut body = br#"{"items":[{"#.to_vec();
            body.resize(body.len() + 2 * body::DEFAULT_BUILD_STEP_BUDGET.get(), b' ');
            body.extend_from_slice(br#""value":"ok","tags":false}]}"#);
            let head = format!(
                "POST /invalid-json HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n",
                body.len(),
            );
            socket.write_all(head.as_bytes()).expect("request head");
            let mut interim = [0; 25];
            socket.read_exact(&mut interim).expect("100 Continue");
            assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
            socket.write_all(&body).expect("request body");
            let mut response = Vec::new();
            socket
                .read_to_end(&mut response)
                .expect("rejected response");
            assert!(response.starts_with(b"HTTP/1.1 400 "));
        },
    )
    .expect("server pair");

    let input = events
        .iter()
        .position(|event| *event == "input-finished")
        .expect("complete body");
    assert!(events[..input].contains(&"pre-admission-reserved"));
    let released = events
        .iter()
        .rposition(|event| *event == "pre-admission-released")
        .expect("released body credit");
    assert!(input < released);
    assert_eq!(
        &events[released + 1..],
        [
            "request-owner-scope-closed",
            "terminal",
            "exchange-retired",
            "session-closed",
        ],
    );
}
