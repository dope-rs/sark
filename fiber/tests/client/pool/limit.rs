use crate::common::{Probe as _, Yield};
use dope_fiber::session::Drive as _;
use std::{
    os::fd::AsFd as _,
    time::{Duration, Instant},
};

use common::client::{
    Shutdown,
    pool::{
        SATURATION_INFLIGHT, SATURATION_LAST_RESPONSE, SATURATION_MAX_CONNECTIONS, SATURATION_PATH,
        SATURATION_WAVES,
    },
    runtime::{
        peer::{self, Conn},
        pools,
    },
};
use dope::core::{
    Backend, Errno,
    dope_sys::io::poll::{self, Poll as _},
};
use dope_test::{
    harness::{
        GUARD,
        peer::{AcceptScript, Error},
    },
    turn,
};
use sark_client::Client as _;
use sark_client::{Ready, config::Config};

use crate::common;

#[test]
fn fresh_reply_full() {
    use common::client::runtime::origins;
    use dope_fiber::reply::recv::attach;
    use sark_client::{Error, Safety, protocol::response};

    AcceptScript::with(
        |acceptor| -> Result<(), peer::Error> {
            {
                let first = acceptor.accept()?;
                let mut conn = Conn::new(&first);
                let request = conn.try_request()?.ok_or(peer::Error::UnexpectedEof)?;
                assert_eq!((request.method(), request.target()), ("GET", "/first"));
                conn.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")?;
            }
            let next = acceptor.accept_in(Some(GUARD))?;
            next.read_wait(Some(GUARD))?;
            Conn::new(&next).closed()?;
            let reused = acceptor.accept_in(Some(GUARD))?;
            reused.read_wait(Some(GUARD))?;
            let mut conn = Conn::new(&reused);
            let request = conn.try_request()?.ok_or(peer::Error::UnexpectedEof)?;
            assert_eq!((request.method(), request.target()), ("GET", "/reuse"));
            conn.write_all(SATURATION_LAST_RESPONSE)?;
            conn.closed()
        },
        |server| {
            let config = Config::new(server.addr().to_string()).inflight(1);
            origins::Plan::new(config, 1, 1, 1)
                .expect("one response slot")
                .enter_at(
                    (),
                    Duration::ZERO,
                    |app, at| {
                        let client = app.handle;
                        let mut first = app
                            .app
                            .drive(at, client.stream_get("/first"))
                            .expect("first dispatch")
                            .expect("first stream");
                        let event = app.app.drive(at, &mut first).expect("first response");
                        assert!(matches!(event, Some(Ok(response::Event::Head(head)))
                            if head.status().as_u16() == 204));
                        let failure = app
                            .app
                            .drive(at, client.stream_get("/denied"))
                            .expect("replacement dispatch")
                            .err()
                            .expect("occupied reply slot");
                        assert_eq!(failure.attempt(), 1);
                        assert_eq!(failure.safety(), Safety::BeforeSubmit);
                        assert!(matches!(failure.cause(), Error::Reply(attach::Error::Full { len, capacity })
                            if len.get() == 1 && capacity.get() == 1));
                        assert!(app.app.drive(at, &mut first).expect("first completion").is_none());
                        let reply = app
                            .app
                            .drive(at, client.get("/reuse"))
                            .expect("reuse dispatch")
                            .expect("released reply slot");
                        assert_eq!(reply.status().as_u16(), 200);
                    },
                    &mut Shutdown,
                )
                .expect("dynamic client");
            server.finish().expect("peer thread").expect("reply slot reuse");
        },
    )
    .expect("spawn saturation peer");
}

#[test]
fn saturates_each_lane() {
    for lanes in 1..=SATURATION_MAX_CONNECTIONS {
        AcceptScript::with(
            move |acceptor| -> Result<(), peer::Error> {
                let mut streams = Vec::with_capacity(lanes);
                for _ in 0..lanes {
                    streams.push(acceptor.accept()?);
                }
                let mut conns = streams.iter().map(Conn::new).collect::<Vec<_>>();
                for _ in 0..SATURATION_WAVES {
                    for conn in &mut conns {
                        conn.try_fill()?;
                    }
                    for conn in &mut conns {
                        assert!(
                            !conn.try_probe()?,
                            "connection exceeded its per-connection inflight cap"
                        );
                    }
                    for conn in &mut conns {
                        conn.try_release()?;
                    }
                }

                let mut entries =
                    [poll::Entry::readable(streams[0].as_fd()); SATURATION_MAX_CONNECTIONS];
                for (entry, stream) in entries.iter_mut().zip(&streams) {
                    *entry = poll::Entry::readable(stream.as_fd());
                }
                for entry in &mut entries[lanes..] {
                    entry.retire();
                }
                let started = Instant::now();
                let owner = loop {
                    let left = GUARD.saturating_sub(started.elapsed());
                    if left.is_zero() {
                        return Err(Error::TimedOut.into());
                    }
                    let millis = (left.as_millis()
                        + u128::from(!left.subsec_nanos().is_multiple_of(1_000_000)))
                    .min(i32::MAX as u128) as i32;
                    match Backend::wait::<_, Errno>(&mut entries, millis) {
                        Ok(events) => {
                            if events.count() == 0 {
                                return Err(Error::TimedOut.into());
                            }
                            assert_eq!(events.count(), 1, "one released lane admits the tail");
                            break events
                                .entries()
                                .iter()
                                .position(|entry| entry.is_ready())
                                .expect("ready tail lane");
                        }
                        Err(error) if error.is_intr() => {}
                        Err(error) => return Err(Error::Syscall(error).into()),
                    }
                };
                let conn = &mut conns[owner];
                conn.try_request()?
                    .ok_or(peer::Error::UnexpectedEof)?
                    .try_line()?;
                conn.write_all(SATURATION_LAST_RESPONSE)?;
                for conn in &mut conns {
                    conn.closed()?;
                }
                Ok(())
            },
            |server| {
                let expected = SATURATION_WAVES * lanes * SATURATION_INFLIGHT + 1;
                pools::Plan::new(
                    server.addr(),
                    Config::try_new("127.0.0.1")
                        .expect("HTTP host allocation")
                        .timeout(Duration::from_secs(10))
                        .request_pool(expected as u32, 4096)
                        .queue_bytes(64)
                        .inflight(SATURATION_INFLIGHT),
                    lanes,
                    expected,
                )
                .expect("fixed saturation client topology must fit configured capacities")
                .enter(
                    (),
                    |mut app| {
                        let client = app.handle;
                        app.wait().expect("saturation client readiness");
                        let started = Instant::now();
                        while client.connections() != lanes {
                            assert!(
                                started.elapsed() < GUARD,
                                "all client lanes must become active"
                            );
                            app.app
                                .drive((), Yield::new())
                                .expect("lane readiness driver");
                        }

                        let batch = lanes * SATURATION_INFLIGHT;
                        for _ in 0..SATURATION_WAVES {
                            let streams = app
                                .app
                                .drive(
                                    (),
                                    turn::TEST.poll_once(dope_fiber::fiber!('_ => async move {
                                        let mut streams = Vec::with_capacity(batch);
                                        for _ in 0..batch {
                                            streams.push(
                                                client.stream_get(SATURATION_PATH)
                                                    .await
                                                    .expect("saturation response stream"),
                                            );
                                        }
                                        let overflow = turn::TEST
                                            .poll_once(client.stream_get("/cancel-overflow"))
                                            .await;
                                        assert!(
                                            overflow.is_none(),
                                            "saturated response lane must keep overflow pending"
                                        );
                                        dope_fiber::task::Ready::new(streams).await
                                    })),
                                )
                                .expect("saturation admission driver")
                                .expect("batch and overflow must complete before driving I/O");
                            for mut stream in streams {
                                assert_eq!(
                                    app.drain(&mut stream).expect("saturation response"),
                                    (0, Some(200), 2)
                                );
                            }
                        }

                        let mut tail = app
                            .app
                            .drive((), turn::TEST.poll_once(client.stream_get(SATURATION_PATH)))
                            .expect("tail admission driver")
                            .expect("released response lane must admit immediately")
                            .expect("tail response stream");
                        assert_eq!(
                            app.drain(&mut tail).expect("saturation tail response"),
                            (0, Some(200), 2)
                        );
                    },
                    &mut Shutdown,
                )
                .expect("HTTP client execution");

                server
                    .finish()
                    .expect("saturation peer thread")
                    .expect("saturation server");
            },
        )
        .expect("spawn saturation peer");
    }
}
