use dope_fiber::session::Drive;
use std::{convert::Infallible, fmt::Debug, thread, time::Duration};

use common::client::{
    Shutdown, gzip,
    runtime::{origins, peer, pools},
};
use dope_fiber::task::time::budget::Elapsed;
use dope_test::harness::peer::AcceptScript;
use peer::Response as _;
use sark_client::{
    Error, Failure, Safety,
    config::{Config, Stage},
    conn,
    exchange::timeout::Phase,
    process::{self, Process},
    reply::decode::Policy,
};
use sark_http::{method::Method, payload::compress::inflate};

pub mod common;

#[test]
fn processing_bound() -> Result<(), peer::Run> {
    let body = gzip::DECODED;
    let wire = "HTTP/1.1 200 OK".response(
        &[
            ("Content-Encoding", "gzip"),
            ("Content-Length", &body.len().to_string()),
            ("Connection", "close"),
            ("X-Origin", "fixture"),
        ],
        body,
    );
    peer::Reply::Wire(&[], &wire).run(|addr| {
        for (work, elapsed) in [
            (true, Some(Elapsed::Limit)),
            (false, Some(Elapsed::Limit)),
            (false, Some(Elapsed::Budget)),
            (false, None),
        ] {
            let mut config = Config::new(addr.to_string())
                .decode(Policy::Strict)
                .timeout(Duration::from_secs(2));
            if elapsed == Some(Elapsed::Limit) {
                config = config.limit(Stage::Decode, Duration::from_millis(200));
            }
            origins::Plan::new(config, 1, 1, 1)
                .expect("client plan")
                .enter(
                    (),
                    |app| {
                        let client = app.handle;
                        let request = client.process(
                            Method::GET,
                            "/",
                            &[],
                            &[],
                            |response, check, attempt| {
                                assert_eq!(attempt.get(), 1);
                                assert_eq!(response.contiguous(), Some(b"decoded".as_slice()));
                                if let Some(expected) = elapsed {
                                    let observed = (0..300).find_map(|_| {
                                        thread::sleep(Duration::from_millis(10));
                                        check.check().err()
                                    });
                                    assert_eq!(observed, Some(expected));
                                }
                                if work {
                                    Err(process::Error::Work(response))
                                } else {
                                    Ok(response)
                                }
                            },
                        );
                        let result = app.app.drive((), request).expect("drive process");
                        let mut held = match (result, work, elapsed) {
                            (Ok(Err(value)), true, _) | (Ok(Ok(value)), false, None) => Some(value),
                            (Err(failure), false, Some(bound)) => {
                                assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                                assert_eq!(failure.attempt(), 1);
                                assert!(matches!(failure.cause(), Error::Timeout(cause)
                                    if cause.phase() == Phase::Decode && cause.elapsed() == bound));
                                None
                            }
                            _ => unreachable!("process"),
                        };
                        for _ in 0..2 {
                            let next = app
                                .app
                                .drive((), client.get("/reuse"))
                                .expect("drive reuse")
                                .expect("reused response");
                            assert_eq!(next.contiguous(), Some(b"decoded".as_slice()));
                            if let Some(response) = held.take() {
                                assert_eq!(response.contiguous(), Some(b"decoded".as_slice()));
                                let origin = response.headers().get("x-origin");
                                assert_eq!(origin, Some(b"fixture".as_slice()));
                            }
                        }
                    },
                    &mut Shutdown,
                )
                .expect("HTTP client execution");
        }
    })
}

fn check_retry<'app, 'd: 'app, M: Debug>(
    app: &mut impl Drive<'d>,
    client: impl Process<'app, 'd, Error = Failure<Infallible, M>>,
    elapsed: bool,
) {
    let mut seen = 0;
    let request = client.observed(
        Method::GET,
        "/retry",
        &[],
        &[],
        |failure| {
            seen += 1;
            assert_eq!(failure.attempt(), seen);
            assert_eq!(failure.safety(), Safety::PossiblyCommitted);
            assert!(matches!(
                failure.cause(),
                Error::Transport(conn::Error::Classified(conn::Kind::RemoteEof))
            ));
        },
        |response, _, attempt| {
            assert_eq!(attempt.get(), 3);
            if elapsed {
                return Err(process::Error::Elapsed(Elapsed::Limit));
            }
            Ok::<_, process::Error<Infallible>>((response, attempt))
        },
    );
    let result = app.drive((), request).expect("drive retry");
    assert_eq!(seen, 2);
    if elapsed {
        let failure = result.err().expect("expired recovered processing");
        assert_eq!(failure.attempt(), 3);
        assert_eq!(failure.safety(), Safety::PossiblyCommitted);
        assert!(matches!(failure.cause(), Error::Timeout(cause)
            if cause.phase() == Phase::Decode && cause.elapsed() == Elapsed::Limit));
    } else {
        let (response, attempt) = result
            .expect("recovered request")
            .expect("processed response");
        assert_eq!(attempt.get(), 3);
        assert_eq!(response.contiguous(), Some(b"ok".as_slice()));
    }
}

#[test]
fn recovers_process_attempt() {
    for (fixed, elapsed) in [(true, false), (false, false), (false, true)] {
        let mut failures = 2;
        AcceptScript::with(
            move |acceptor| {
                peer::Conn::serve::<false, _>(acceptor, move |stream, request| {
                    assert_eq!(request.method(), "GET");
                    assert_eq!(request.target(), "/retry");
                    if failures != 0 {
                        failures -= 1;
                        return peer::Conn::shutdown(stream);
                    }
                    stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                })
            },
            |server| {
                let config = Config::new(server.addr().to_string()).timeout(Duration::from_secs(3));
                if fixed {
                    pools::Plan::new(server.addr(), config, 1, 1)
                        .expect("fixed client plan")
                        .enter(
                            (),
                            |mut app| {
                                app.wait().expect("fixed client readiness");
                                check_retry(app.app, app.handle, elapsed);
                            },
                            &mut Shutdown,
                        )
                } else {
                    origins::Plan::new(config, 1, 1, 1)
                        .expect("client plan")
                        .enter(
                            (),
                            |app| check_retry(app.app, app.handle, elapsed),
                            &mut Shutdown,
                        )
                }
                .expect("HTTP client execution");
                server
                    .stop()
                    .expect("peer thread")
                    .expect("stop retry peer");
            },
        )
        .expect("spawn retry peer");
    }
}

#[test]
fn pending_process_cancels() {
    let short = Duration::from_millis(200);
    let long = Duration::from_secs(2);
    for (prefix, total, head, phase, elapsed) in [
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: ".as_slice(),
            long,
            short,
            Phase::Head,
            Elapsed::Limit,
        ),
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nx".as_slice(),
            short,
            long,
            Phase::Body,
            Elapsed::Budget,
        ),
    ] {
        AcceptScript::with(
            move |acceptor| -> Result<(), peer::Error> {
                let socket = acceptor.accept()?;
                let mut first = peer::Conn::new(&socket);
                let request = first.try_request()?.expect("pending request");
                assert_eq!(request.method(), "POST");
                assert_eq!(request.target(), "/cancel");
                first.write_all(prefix)?;
                first.closed()?;
                let socket = acceptor.accept()?;
                let mut next = peer::Conn::new(&socket);
                assert_eq!(
                    next.try_request()?.expect("replacement request").target(),
                    "/reuse"
                );
                next.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                )?;
                Ok(())
            },
            |server| {
                let config = Config::new(server.addr().to_string())
                    .timeout(total)
                    .limit(Stage::Head, head);
                origins::Plan::new(config, 1, 1, 1)
                    .expect("client plan")
                    .enter(
                        (),
                        |app| {
                            let handle = app.handle;
                            let mut called = false;
                            let mut retries = 0;
                            let Err(failure) = app
                                .app
                                .drive(
                                    (),
                                    handle.observed(
                                        Method::POST,
                                        "/cancel",
                                        &[],
                                        &[],
                                        |_| retries += 1,
                                        |_, _, _| {
                                            called = true;
                                            Ok::<_, process::Error<Infallible>>(())
                                        },
                                    ),
                                )
                                .expect("drive pending process")
                            else {
                                unreachable!("timeout");
                            };
                            assert!(!called);
                            assert_eq!(retries, 0);
                            assert_eq!(failure.attempt(), 1);
                            assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                            assert!(matches!(failure.cause(), Error::Timeout(cause)
                                if cause.phase() == phase && cause.elapsed() == elapsed));
                            let next = app
                                .app
                                .drive((), handle.get("/reuse"))
                                .expect("drive replacement")
                                .expect("replacement response");
                            assert_eq!(next.contiguous(), Some(b"ok".as_slice()));
                        },
                        &mut Shutdown,
                    )
                    .expect("HTTP client execution");
                server
                    .finish()
                    .expect("peer thread")
                    .expect("cancelled peer");
            },
        )
        .expect("spawn peer");
    }
}

#[test]
fn manual_completion_checks() {
    let total = Duration::from_millis(200);
    let offset = Duration::from_millis(1);
    let body = gzip::DECODED;
    let mut wire = "HTTP/1.1 200 OK".response(
        &[
            ("Content-Encoding", "gzip"),
            ("Content-Length", &body.len().to_string()),
            ("Connection", "close"),
        ],
        body,
    );
    let checksum = wire.len() - 8;
    for corrupt in [false, true] {
        AcceptScript::with(
            |acceptor| {
                let mut count = 0;
                let result = peer::Conn::serve::<false, _>(acceptor, |stream, request| {
                    count += 1;
                    if count == 1 {
                        assert_eq!(request.target(), "/decode");
                        thread::sleep(total + offset);
                        wire[checksum] ^= u8::from(corrupt);
                        let sent = stream.write_all(&wire);
                        wire[checksum] ^= u8::from(corrupt);
                        sent
                    } else {
                        assert_eq!(count, 2);
                        assert_eq!(request.target(), "/reuse");
                        stream.write_all(&wire)
                    }
                });
                assert_eq!(count, 2);
                result
            },
            |server| {
                let config = Config::new(server.addr().to_string())
                    .decode(Policy::Strict)
                    .timeout(total);
                origins::Plan::new(config, 1, 1, 1)
                    .expect("client plan")
                    .enter_at(
                        (),
                        offset,
                        |app, (start, _)| {
                            let handle = app.handle;
                            let failure = app.app.drive(start, handle.get("/decode"))
                                .expect("drive cached response")
                                .err().expect("expired decode or completed checksum error");
                            assert_eq!(failure.attempt(), 1);
                            assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                            if corrupt {
                                assert!(matches!(failure.cause(), Error::Decompression(inflate::DecodeError::Stream(cause))
                                    if cause.written() == b"decoded".len()
                                        && matches!(cause.error(), inflate::Error::Checksum { expected, actual }
                                            if expected == actual ^ 1)));
                            } else {
                                assert!(matches!(failure.cause(), Error::Timeout(cause)
                                    if cause.phase() == Phase::Decode && cause.elapsed() == Elapsed::Budget));
                            }
                            let failure = app.app.drive(start, handle.get("/expired"))
                                .expect("drive expired dispatch")
                                .err().expect("expired dispatch must not submit");
                            assert_eq!(failure.attempt(), 1);
                            assert_eq!(failure.safety(), Safety::BeforeSubmit);
                            assert!(matches!(failure.cause(), Error::Timeout(cause)
                                if cause.phase() == Phase::Dispatch && cause.elapsed() == Elapsed::Budget));
                            let fresh = start.try_add(start.into_raw().elapsed())
                                .expect("fresh manual sample");
                            let response = app.app.drive(fresh, handle.get("/reuse"))
                                .expect("drive reuse").expect("reused response");
                            assert_eq!(response.contiguous(), Some(b"decoded".as_slice()));
                        },
                        &mut Shutdown,
                    )
                    .expect("HTTP client execution");
                server.stop().expect("peer thread").expect("stop peer");
            },
        ).expect("spawn peer");
    }
}
