pub mod common;

use std::{
    num::NonZero,
    thread,
    time::{Duration, Instant},
};

use common::Probe as _;
use common::client::{
    Shutdown, Sockets,
    config::{Config as _, FLAVORS},
    pool::{BURST, SATURATION_LAST_RESPONSE, SATURATION_RESPONSE, WINDOW},
    runtime::{
        calls,
        cases::{Flavor, stream::Scenario},
        peer::{self, Conn},
        pools,
    },
};
use dope_fiber::{session::Drive as _, task::Join};
use dope_test::{alloc::Tracker, harness::peer::AcceptScript, turn};
use o3::buffer::raw::Chunks as _;
use sark_client::config::Config;
use sark_http::method::Method;

#[global_allocator]
static ALLOC: Tracker = Tracker::new();

#[test]
fn admits_after_head() {
    for (flavor, close) in [
        (Flavor::Fixed, false),
        (Flavor::OnDemand, false),
        (Flavor::Fixed, true),
    ] {
        AcceptScript::with(
            |acceptor| -> Result<(), peer::Error> {
                let first_io = acceptor.accept()?;
                let mut first = Conn::new(&first_io);
                let request = first.try_request()?.expect("first request");
                assert_eq!(request.target(), "/first");
                let other;
                let mut next;
                let (second, closing) = if close {
                    first.write_all(
                        b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\n",
                    )?;
                    other = acceptor.accept()?;
                    next = Conn::new(&other);
                    (&mut next, Some(&mut first))
                } else {
                    first.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n")?;
                    (&mut first, None)
                };
                let request = second.try_request()?.expect("second request");
                assert_eq!(request.target(), "/second");
                if let Some(first) = closing {
                    assert!(matches!(first.try_read(&mut [0])?, None | Some(0)));
                    first.write_all(b"done")?;
                } else {
                    second.write_all(b"done")?;
                }
                second.write_all(SATURATION_LAST_RESPONSE)?;
                Ok(())
            },
            |server| {
                let addr = server.addr();
                let config = flavor
                    .try_config(addr)
                    .expect("HTTP host allocation")
                    .timeout(Duration::from_secs(3));
                let (gap, config, capacity) = if close {
                    (Duration::ZERO, config, 2)
                } else {
                    (
                        Duration::from_millis(300),
                        config.idle_timeout(Duration::from_millis(100)).inflight(2),
                        1,
                    )
                };
                let status = Scenario::Interleave {
                    first: "/first",
                    second: "/second",
                    gap,
                }
                .run(
                    flavor,
                    addr,
                    config,
                    NonZero::new(capacity).expect("client capacity"),
                )
                .expect("HTTP client execution");
                assert_eq!(status, 200);
                server
                    .finish()
                    .expect("peer thread")
                    .expect("active response peer");
            },
        )
        .expect("spawn active response peer");
    }
}

#[test]
fn drop_seals_same_poll() {
    for flavor in FLAVORS {
        AcceptScript::with(
            |acceptor| -> Result<_, peer::Error> {
                let first_io = acceptor.accept()?;
                let mut wire = Vec::new();
                first_io.read_to_end(&mut wire)?;
                assert!(
                    !wire
                        .windows(b"POST /replacement ".len())
                        .any(|window| window == b"POST /replacement "),
                    "same-poll replacement leaked onto the closing generation",
                );

                let next_io = acceptor.accept()?;
                let mut next = Conn::new(&next_io);
                let request = next.try_request()?.expect("read replacement request");
                assert_eq!(request.method(), "POST");
                assert_eq!(request.target(), "/replacement");
                assert_eq!(request.body(), b"exactly");
                next.write_all(SATURATION_LAST_RESPONSE)?;
                Ok(())
            },
            |server| {
                let addr = server.addr();

                let status = Scenario::Cancel {
                    first: "/abandoned",
                    method: Method::POST,
                    second: "/replacement",
                    body: b"exactly",
                }
                .run(
                    flavor,
                    addr,
                    flavor
                        .try_config(addr)
                        .expect("HTTP host allocation")
                        .timeout(Duration::from_secs(2))
                        .request_pool(2, 2048),
                    NonZero::new(1).expect("client capacity"),
                )
                .expect("HTTP client execution");
                assert_eq!(status, 200);
                server
                    .finish()
                    .expect("peer thread")
                    .expect("stream-drop peer");
            },
        )
        .expect("spawn stream-drop peer")
    }
}

#[test]
fn burst_socket_per_request() {
    AcceptScript::with(
        |acceptor| -> Result<_, peer::Error> {
            let deadline = Instant::now() + WINDOW;
            let mut conns = Vec::new();
            while conns.len() < BURST && Instant::now() < deadline {
                match acceptor.try_accept()? {
                    Some(conn) => conns.push(conn),
                    None => thread::sleep(Duration::from_millis(1)),
                }
            }
            for accepted in &conns {
                let mut conn = Conn::new(accepted);
                if conn.try_request()?.is_some() {
                    conn.write_all(SATURATION_RESPONSE)?;
                }
            }
            Ok(conns.len())
        },
        |server| {
            let addr = server.addr();
            let plan = pools::Plan::new(
                addr,
                Config::try_new("127.0.0.1")
                    .expect("HTTP host allocation")
                    .timeout(Duration::from_secs(2)),
                BURST,
                4,
            )
            .expect("burst plan");
            let codes = plan
                .enter(
                    (),
                    |mut app| {
                        let client = app.handle;
                        app.wait().expect("connector admits its endpoint");
                        let burst = Join::new(
                            Join::new(client.get("/1"), client.get("/2")),
                            Join::new(client.get("/3"), client.get("/4")),
                        );
                        let ((a, b), (c, d)) = app.app.drive((), burst).expect("burst drive");
                        [a, b, c, d].map(|result| result.expect("burst response").status().as_u16())
                    },
                    &mut Shutdown,
                )
                .expect("HTTP client execution");
            assert_eq!(codes, [200; BURST]);
            assert_eq!(
                server.finish().expect("peer thread").expect("burst peer"),
                BURST,
                "a concurrent burst must own one socket per in-flight request"
            );
        },
    )
    .expect("spawn burst peer")
}

#[test]
fn queued_body_yields() {
    AcceptScript::with(
        |acceptor| {
            let conn_io = acceptor.accept()?;
            let mut conn = Conn::new(&conn_io);
            conn.pipeline()
        },
        |server| {
            pools::Plan::new(server.addr(), Config::new(server.addr().to_string()), 1, 2)
                .expect("fixed plan")
                .enter(
                    (),
                    |mut app| {
                        app.wait().expect("connection");
                        let client = app.handle;
                        let queued = turn::TEST
                            .try_run(
                                app.app,
                                calls::Queued::new(client.get("/first"), client.get("/second")),
                            )
                            .expect("queued collection");
                        let (turns, first, second) = queued
                            .map_err(|first| first.map(|response| response.status()))
                            .expect("first collection must remain pending");
                        assert_eq!(first.expect("first response").len(), calls::BODY);
                        assert_eq!(second.expect("second response").status().as_u16(), 204);
                        assert!(
                            turns >= calls::CHUNKS,
                            "resident events bypassed the continuation budget: {turns}"
                        );
                    },
                    &mut Sockets,
                )
                .expect("HTTP client execution");
            server
                .finish()
                .expect("peer thread")
                .expect("pipeline shutdown");
        },
    )
    .expect("pipeline peer");
}
