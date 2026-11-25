pub mod common;

use std::{
    io::{Read, Write},
    net::{Shutdown, TcpStream},
    thread,
    time::{Duration, Instant},
};

use common::{
    retained,
    route::{
        chunked::{apps::ChunkedDispatch, peer::Peer},
        glue::{hello::HelloDispatch, timer::Chain},
    },
    server::{self, MAX_CONNECTIONS, Plan, peer::Receive as _, try_serve},
};
use dope::core;
use dope::core::BranchError;
use dope::core::driver::route::{FrameworkTag, Tag, kind};
use dope::core::driver::settings::errors::Claim;
use dope::core::driver::storage::With;
use dope::manifold::network::wire;
use dope::manifold::network::wire::domain;
use dope::runtime::executor::session;
use dope::runtime::topology;
use dope_test::{
    harness::{peer::Error as PeerError, server::Pair},
    reclaim,
};
use sark_fiber::{
    Throughput,
    driver::{self, settings::Config},
};
use sark_h1::server::{date, run::prepare::Error};

#[test]
fn waits_after_eof() {
    retained::run::<Chain, _>(Plan::isolated(), MAX_CONNECTIONS, |bind| {
        let mut stream = TcpStream::connect(bind).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("bound response wait");
        let start = Instant::now();
        stream
            .write_all(b"GET /chain HTTP/1.1\r\nHost: x\r\n\r\n")
            .expect("write complete request");
        stream
            .shutdown(Shutdown::Write)
            .expect("finish request input");
        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .expect("read response through close");
        let elapsed = start.elapsed();

        assert!(elapsed >= Duration::from_millis(90), "elapsed: {elapsed:?}",);
        assert!(response.contains("200 OK"), "response: {response}");
        assert!(response.ends_with("two slept"), "response: {response}");
    });
}

const HEAD_TIMEOUT: Duration = Duration::from_millis(500);

#[test]
fn input_deadline_spans_body() {
    let pair = Pair::bind().expect("body deadline listener");
    let plan = Plan::new(pair.addr(), HEAD_TIMEOUT).build();
    retained::run::<ChunkedDispatch, _>((pair, plan), MAX_CONNECTIONS, |address| {
        for (head, dribble) in [
            (
                &b"POST /expect HTTP/1.1\r\nHost: local\r\nContent-Length: 4096\r\n\r\n"[..],
                &b""[..],
            ),
            (
                &b"POST /expect HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n"[..],
                &b"1\r\nx\r\n"[..],
            ),
            (
                &b"POST /discard HTTP/1.1\r\nHost: local\r\nContent-Length: 4096\r\n\r\n"[..],
                &b"x"[..],
            ),
        ] {
            let socket = Peer::try_connect(address).expect("body peer").socket;
            socket
                .read_wait(Some(Duration::from_millis(50)))
                .expect("dribble interval");
            socket.write_all(head).expect("admit body");
            let started = Instant::now();
            loop {
                assert!(
                    started.elapsed() < Duration::from_secs(3),
                    "input window renewed"
                );
                match socket.read(&mut [0; 512]) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(PeerError::Syscall(error)) if error.is_reset() => break,
                    Err(PeerError::TimedOut) => {
                        if !dribble.is_empty() {
                            match socket.write_all(dribble) {
                                Ok(()) => {}
                                Err(PeerError::Syscall(error))
                                    if error.is_pipe() || error.is_reset() =>
                                {
                                    break;
                                }
                                Err(error) => panic!("body dribble: {error:?}"),
                            }
                        }
                    }
                    Err(error) => panic!("body deadline: {error:?}"),
                }
            }
            assert!(
                started.elapsed() >= HEAD_TIMEOUT / 2,
                "body rejected before its deadline"
            );
        }

        for (head, response, early) in [
            (
                &b"POST /expect HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\n\r\na"[..],
                &b"ab"[..],
                false,
            ),
            (
                &b"POST /discard HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\n\r\na"[..],
                &b"2"[..],
                true,
            ),
        ] {
            let mut peer = Peer::try_connect(address).expect("completed body peer");
            peer.socket.write_all(head).expect("partial body");
            if !early {
                thread::sleep(Duration::from_millis(100));
                peer.socket.write_all(b"b").expect("complete body");
            }
            assert_eq!(
                peer.try_response().expect("body response"),
                (200, response.to_vec()),
            );
            if early {
                peer.socket
                    .write_all(b"b")
                    .expect("complete native discard");
            }
            thread::sleep(HEAD_TIMEOUT + Duration::from_millis(100));
            assert_eq!(
                peer.try_exchange(b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\n")
                    .expect("completed input cleared the lease"),
                (200, b"pong".to_vec()),
            );
        }
    });
}

#[test]
fn head_deadline_distinguishes_stalled_and_complete_requests() {
    let harness = Pair::bind().expect("reserve test address");
    let plan = Plan::new(harness.addr(), HEAD_TIMEOUT).build();
    harness
        .run(
            |context, listener| try_serve::<HelloDispatch, _>(plan, context, listener, (), MAX_CONNECTIONS),
            |bind| {
                let mut stalled = TcpStream::connect(bind).expect("stalled peer");
                stalled.set_read_timeout(Some(Duration::from_secs(5))).expect("read deadline");
                stalled.write_all(b"GET /hello HTTP/1.1\r\nHost: x\r\n").expect("partial head");
                let (reply, elapsed) = stalled.try_to_close().expect("partial head retirement");
                assert!((Duration::from_millis(300)..Duration::from_secs(4)).contains(&elapsed), "stalled head closed at {elapsed:?}");
                let text = String::from_utf8_lossy(&reply);
                assert!(reply.is_empty() || text.contains("408"), "{text:?}");
                drop(stalled);

                for parts in [
                    &[b"GET /hello HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".as_slice()][..],
                    &[b"GET /hel".as_slice(), b"lo HTTP/1.1\r\n", b"Host: x\r\nConnection: close\r\n\r\n"],
                ] {
                    let mut peer = TcpStream::connect(bind).expect("complete head peer");
                    peer.set_read_timeout(Some(Duration::from_secs(2))).expect("read deadline");
                    for (index, part) in parts.iter().enumerate() {
                        if index != 0 {
                            thread::sleep(Duration::from_millis(150));
                        }
                        peer.write_all(part).expect("request head");
                    }
                    let (reply, _) = peer.try_to_close().expect("completed head response");
                    let text = std::str::from_utf8(&reply).expect("UTF-8 response");
                    let (head, body) = text.split_once("\r\n\r\n").expect("response boundary");
                    assert!(head.starts_with("HTTP/1.1 200 ") && !text.contains("408"), "{text:?}");
                    assert_eq!(body, "hello");
                }
            },
        )
        .expect("deadline listener shutdown");
}

#[test]
fn timer_floor_covers_all() {
    use driver::settings::Schedule;

    let harness = Pair::bind().expect("reserve test address");
    let bind = harness.addr();
    harness
        .run(
            |context, listener| {
                let server = server::Plan::new(bind, HEAD_TIMEOUT).build();
                let baseline = Config::for_profile::<Throughput>();
                let baseline = baseline.set_schedule(Schedule::fixed::<1024, 0>());
                let plan = server.with_bound(listener);
                let clock = date::Clock::new()
                    .map_err(|error| core::BranchError::First(Error::Date(error)))?;
                let storage = With::new((), clock);
                let prepared = topology::Plan::new(storage, plan)
                    .with_install(baseline)
                    .map_err(core::BranchError::Second)?;
                assert!(prepared.layout().schedule().timers().count().get() > MAX_CONNECTIONS,);
                {
                    let mut reports = reclaim::Reports::new(
                        prepared.layout(),
                        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
                    );
                    let mut finish = session::Completion::new();
                    prepared.enter_with(
                        context,
                        |scope| {
                            scope.lend(|plan, stage| {
                                let app = HelloDispatch::new(
                                    &(),
                                    sark_fiber::Config::new(MAX_CONNECTIONS),
                                );
                                plan.install(
                                    stage,
                                    domain::Local::new(wire::Identity),
                                    app,
                                    |root, _wait, stage| {
                                        let result = stage
                                            .run_quiesce(&mut finish, root, Duration::from_secs(2))
                                            .map_err(topology::Failure::Run)?;
                                        result.map_err(|error| {
                                            topology::Failure::Run(session::Error::Drive(error))
                                        })
                                    },
                                )
                                .map_err(topology::Failure::Install)?
                            })
                        },
                        server::reporting(&mut reports),
                        |result| {
                            let result = result.map_err(topology::RunError::from);
                            result
                                .as_ref()
                                .map_err(|error| error.cause())
                                .expect("topology")
                                .as_ref()
                                .map_err(|error| error.cause())
                                .expect("worker");
                        },
                    );
                    server::reclaimed(&reports);
                    Ok::<_, BranchError<Error, Claim>>(())
                }
            },
            |bind| {
                let mut tracked = TcpStream::connect(bind).expect("connect tracked");
                tracked
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("set timeout");
                tracked
                    .write_all(b"GET /hello HTTP/1.1\r\nHost: tracked\r\n")
                    .expect("write tracked head");
                thread::sleep(Duration::from_millis(50));

                let mut second = TcpStream::connect(bind).expect("connect second");
                second
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("set timeout");
                second
                    .write_all(b"GET /hello HTTP/1.1\r\nHost: second\r\n")
                    .expect("write second head");

                let (reply_b, elapsed) = second.try_to_close().expect("second head retirement");
                assert!(
                    elapsed >= Duration::from_millis(300),
                    "second connection closed before its deadline: {elapsed:?}"
                );
                assert!(
                    elapsed < Duration::from_secs(2),
                    "second connection was not deadline-tracked: {elapsed:?}"
                );
                let (reply_a, _) = tracked.try_to_close().expect("tracked head retirement");
                for reply in [reply_a, reply_b] {
                    let text = String::from_utf8_lossy(&reply);
                    assert!(
                        reply.is_empty() || text.contains("408"),
                        "expected close or 408, got: {text:?}"
                    );
                }
            },
        )
        .expect("timer_floor_covers_all server shutdown");
}
