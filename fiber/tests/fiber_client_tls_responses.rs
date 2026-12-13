use dope_fiber::session::Drive as _;
use o3::buffer::raw::Chunks as _;
pub mod common;

use std::{net::TcpListener, time::Duration};

use common::client::{
    Shutdown,
    response::head::PIPELINED_RESPONSES,
    runtime::{server::Server, tls::Plan},
    tls::{Keys, XML},
};
use dope::{core::dope_sys::thread, runtime::process};
use dope_test::harness::server::Pair;
use sark_client::Client as _;
use sark_client::protocol::response::Event;
use sark_client::{Ready, config};
use sark_http::{method::Method, payload::response::status};

#[test]
fn payload_has_no_prefix() {
    let harness = Pair::bind().expect("bind TLS harness");
    let result = harness.check(
        Keys::try_serve,
        |addr| {
            Plan::new(
                addr,
                config::Config::try_new("test.local").expect("HTTP host allocation"),
                1,
                1,
                1,
            )
            .expect("TLS stream client topology")
            .enter(
                |mut app| {
                    let client = app.handle;
                    app.wait().expect("TLS client readiness");
                    let mut stream = app
                        .app
                        .drive((), client.stream_get("/xml"))
                        .expect("TLS stream driver")
                        .ok()
                        .expect("TLS response stream");
                    let mut rest = XML;
                    while let Some(event) =
                        app.app.drive((), &mut stream).expect("TLS event driver")
                    {
                        match event.ok().expect("TLS response event") {
                            Event::Head(head) => assert_eq!(head.status(), status::Code::OK),
                            Event::Data(data) => {
                                let part = data.as_slice();
                                assert!(!part.starts_with(b"HTTP/1.1"));
                                rest = rest.strip_prefix(part).expect("XML payload");
                            }
                            Event::Informational(_) | Event::Trailers(_) => unreachable!("event"),
                        }
                    }
                    assert!(rest.is_empty());
                    let response = app
                        .app
                        .drive((), client.get("/xml"))
                        .expect("TLS buffered driver")
                        .ok()
                        .expect("TLS buffered response");
                    assert_eq!(response.contiguous(), Some(XML));
                },
                &mut Shutdown,
            )
            .expect("run TLS stream client topology");
        },
        |result| result.expect("TLS server execution"),
    );
    result.as_ref().expect("TLS client/server harness");
}

#[test]
fn lanes_reuse_connection() {
    for lanes in 3..=5 {
        let harness = Pair::bind().expect("bind TLS harness");
        let result = harness.check(
            Keys::try_serve,
            move |addr| {
                Plan::new(
                    addr,
                    config::Config::try_new("test.local")
                        .expect("HTTP host allocation")
                        .timeout(Duration::from_secs(2))
                        .inflight(1),
                    lanes,
                    8,
                    1,
                )
                .expect("chunked TLS client topology")
                .enter(
                    |mut app| {
                        let client = app.handle;
                        app.wait().expect("TLS client readiness");
                        let result = app
                            .app
                            .drive(
                                (),
                                dope_fiber::fiber!('_ => async move {
                                    for _ in 0..4 {
                                        let response = client.get("/chunk").await?;
                                        assert_eq!(response.status(), status::Code::OK);
                                        assert_eq!(response.contiguous(), Some(b"ok".as_slice()));
                                        assert_eq!(client.connections(), 1);
                                    }
                                    Ok::<_, sark_client::Failure<_>>(())
                                }),
                            )
                            .expect("sequential chunked TLS driver");
                        assert!(result.is_ok(), "sequential chunked TLS responses");
                    },
                    &mut Shutdown,
                )
                .expect("run chunked TLS client topology");
            },
            |result| result.expect("TLS server execution"),
        );
        result
            .as_ref()
            .expect("TLS persistent chunked client/server harness");
    }
}

#[test]
fn reuses_connection() {
    const BODY_LEN: usize = 504_651;
    const MARKETS_PATHS: [&str; 4] = [
        "/v1/descriptions/ko/markets.xml",
        "/v1/descriptions/ja/markets.xml",
        "/v1/descriptions/zh/markets.xml",
        "/v1/descriptions/en/markets.xml",
    ];
    for lanes in 3..=5 {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind raw TLS server");
        let addr = listener.local_addr().expect("raw TLS server address");
        let server = move || {
            Server { listener }.try_run(
                [()],
                |mut peer, ()| {
                    peer.try_ready()?;
                    let body = [b'x'; 0xc000];
                    let full = format!("{:08X}\r\n", body.len());
                    let tail = format!("{:08X}\r\n", BODY_LEN % body.len());
                    for path in MARKETS_PATHS {
                        peer.try_request("GET", path)?;
                        peer.try_write(b"HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\nConnection: keep-alive\r\n\r\n")?;
                        let mut left = BODY_LEN;
                        while left != 0 {
                            let len = left.min(body.len());
                            let size = if len == body.len() { &full } else { &tail };
                            peer.try_write(size.as_bytes())?;
                            peer.try_write(&body[..len])?;
                            peer.try_write(b"\r\n")?;
                            left -= len;
                        }
                        peer.try_write(b"00000000\r\n\r\n")?;
                    }
                    peer.try_closed()
                },
            )
        };
        let served = thread::Join::scope(server, process::STACK, |join| {
            let config = config::Config::try_new("test.local")
                .expect("HTTP host allocation")
                .timeout(Duration::from_secs(5))
                .inflight(1);
            Plan::new(addr, config, lanes, 8, 1)
                .expect("multi-lane TLS client topology")
                .enter(
                    |mut app| {
                        let client = app.handle;
                        app.wait().expect("TLS client readiness");
                        let task = dope_fiber::fiber!('_ => async move {
                            for path in MARKETS_PATHS {
                                let response = client.get(path).await?;
                                assert_eq!(response.status(), status::Code::OK);
                                assert_eq!(response.len(), BODY_LEN);
                                for part in response.chunks() {
                                    assert!(part.iter().all(|byte| *byte == b'x'));
                                }
                                assert_eq!(client.connections(), 1);
                            }
                            Ok::<_, sark_client::Failure<_>>(())
                        });
                        let result = app.app.drive((), task).expect("multi-lane TLS driver");
                        assert!(result.is_ok(), "multi-lane TLS responses");
                    },
                    &mut Shutdown,
                )
                .expect("run multi-lane TLS client topology");
            join.finish()
        })
        .expect("raw TLS server thread");
        served.expect("TLS server execution");
    }
}

#[test]
fn keeps_pipeline_order() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind raw TLS server");
    let addr = listener.local_addr().expect("raw TLS server address");
    let server = move || {
        Server { listener }.try_run([()], |mut peer, ()| {
            peer.try_ready()?;
            peer.try_request("HEAD", "/head")?;
            peer.try_request("GET", "/get")?;
            peer.try_write(PIPELINED_RESPONSES)?;
            peer.try_closed()
        })
    };
    let served =
        thread::Join::scope(server, process::STACK, |join| {
            Plan::new(
            addr,
            config::Config::try_new("test.local")
                .expect("HTTP host allocation")
                .timeout(Duration::from_secs(5))
                .request_pool(2, 4096)
                .queue_bytes(4096)
                .inflight(2),
            1,
            4,
            1,
        )
        .expect("pipelined TLS client topology")
        .enter(
            |mut app| {
                let client = app.handle;
                app.wait().expect("TLS client readiness");
                let task = dope_fiber::fiber!('_ => async move {
                    let mut head = client.stream_with(Method::HEAD, "/head", &[], &[]).await?;
                    let mut get = client.stream_get("/get").await?;
                    for (stream, code, notices, body) in [
                        (&mut head, 200, 1, b"".as_slice()),
                        (&mut get, 201, 0, b"ok".as_slice()),
                    ] {
                        let mut status = None;
                        let mut hints = 0;
                        let mut rest = body;
                        while let Some(event) = (&mut *stream).await {
                            match event? {
                                Event::Head(head) => status = Some(head.status().as_u16()),
                                Event::Informational(head) if notices != 0 => {
                                    hints += usize::from(head.status().as_u16() == 103);
                                }
                                Event::Data(data) if !body.is_empty() => {
                                    rest = rest.strip_prefix(data.as_slice()).expect("GET payload");
                                }
                                _ => unreachable!("event"),
                            }
                        }
                        assert_eq!(hints, notices);
                        assert_eq!(status, Some(code));
                        assert!(rest.is_empty());
                    }
                    Ok::<_, sark_client::Failure<_>>(())
                });
                let result = app.app.drive((), task).expect("pipelined TLS response driver");
                assert!(result.is_ok(), "pipelined TLS responses");
            },
            &mut Shutdown,
        )
        .expect("run pipelined TLS client topology");
            join.finish()
        })
        .expect("raw TLS server thread");
    served.expect("TLS server execution");
}
