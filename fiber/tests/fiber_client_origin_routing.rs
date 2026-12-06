pub mod common;

use std::{io, net::TcpListener, str, time::Duration};

use common::client::Shutdown;
use common::client::{
    routes::*,
    runtime::{
        origins,
        peer::{self, Response as _},
    },
};
use dope_test::harness::peer::{AcceptScript, Stream};
use o3::buffer::raw::Chunks as _;
use sark_client::{Request as _, config::Config};
use sark_http::method::Method;

#[test]
fn rejects_secret_replay() {
    let target = TcpListener::bind("127.0.0.1:0").expect("bind redirect target");
    let location = format!(
        "http://{}/final",
        target.local_addr().expect("target address")
    );
    AcceptScript::with(
        move |acceptor| {
            peer::Conn::serve::<false, _>(
                acceptor,
                move |stream: &Stream<'_>, request: peer::Request<'_>| {
                    assert_eq!(request.target(), "/start");
                    assert_eq!(request.body(), SECRET_BODY);
                    assert!(String::from_utf8_lossy(request.wire()).contains("X-Api-Key: secret"));
                    stream.write_all(
                        &"HTTP/1.1 307 Temporary Redirect".response(
                            &[("Location", &location), ("Content-Length", "0")],
                            &[],
                        ),
                    )
                },
            )
        },
        |redirect| {
            origins::Plan::new(Config::new(redirect.addr().to_string()), 2, 1, 2)
                .expect("dynamic client plan")
                .enter((),
                    |app| {
                        let failure = app.app
                            .drive(app.handle.send_with(Method::POST, "/start", &SECRETS, SECRET_BODY))
                            .expect("drive HTTP request")
                            .err()
                            .expect("cross-origin redirect must fail");
                        assert!(matches!(failure.cause(), sark_client::Error::Request(sark_client::RequestError::CrossOrigin)));
                    },
                    &mut Shutdown,
                )
                .expect("HTTP client execution");
            target.set_nonblocking(true).expect("observe redirect target");
            std::assert_matches!(target.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock);
            redirect.stop().expect("peer thread").expect("stop redirect origin");
        },
    )
    .expect("spawn redirect origin");
}

#[test]
fn rejects_before_dial() {
    let origin = TcpListener::bind("127.0.0.1:0").expect("bind configured origin");
    let target = TcpListener::bind("127.0.0.1:0").expect("bind absolute target");
    let path = format!(
        "http://{}/direct",
        target.local_addr().expect("target address")
    );
    let addr = origin.local_addr().expect("configured origin address");
    origins::Plan::new(
        Config::new(addr.to_string()).timeout(Duration::from_secs(1)),
        2,
        1,
        2,
    )
    .expect("dynamic client plan")
    .enter(
        (),
        |app| {
            for (headers, body) in [(&SECRETS[2..], &[][..]), (&[][..], SECRET_BODY)] {
                let failure = app
                    .app
                    .drive(app.handle.send_with(Method::POST, &path, headers, body))
                    .expect("drive HTTP request")
                    .err()
                    .expect("cross-origin request must fail");
                assert!(matches!(
                    failure.cause(),
                    sark_client::Error::Request(sark_client::RequestError::CrossOrigin)
                ));
            }
        },
        &mut Shutdown,
    )
    .expect("HTTP client execution");
    for listener in [origin, target] {
        listener.set_nonblocking(true).expect("observe peer");
        std::assert_matches!(listener.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock);
    }
}

#[test]
fn alias_reuses_origin() {
    let base = TcpListener::bind("127.0.0.1:0").expect("bind configured origin");
    AcceptScript::with(
        |acceptor| {
            peer::Conn::serve::<true, _>(acceptor, |stream, request| {
                if request.target() == "/start" {
                    let host = request
                        .wire()
                        .split(|byte| *byte == b'\n')
                        .find_map(|line| line.strip_prefix(b"Host: "))
                        .expect("host field");
                    let host = str::from_utf8(host).expect("host text").trim();
                    stream.write_all(&format!("http://%31{}/final", &host[1..]).location())
                } else {
                    assert_eq!(request.target(), "/final");
                    stream.write_all(ARRIVED)
                }
            })
        },
        |server| {
            let path = format!("http://{}/start", server.addr());
            origins::Plan::new(
                Config::new(base.local_addr().expect("configured address").to_string()),
                2,
                1,
                1,
            )
            .expect("one dynamic origin")
            .enter(
                (),
                |app| {
                    let response = app
                        .app
                        .drive(app.handle.send(Method::GET, &path, &[]))
                        .expect("drive HTTP request")
                        .expect("same-origin redirect response");
                    assert!(response.chunks().flatten().eq(b"arrived"));
                },
                &mut Shutdown,
            )
            .expect("HTTP client execution");
            server.stop().expect("peer thread").expect("stop origin");
        },
    )
    .expect("spawn origin");
}

#[test]
fn routes_each_origin() {
    AcceptScript::with(
        move |acceptor| {
            peer::Conn::serve::<false, _>(
                acceptor,
                |stream: &Stream<'_>, request: peer::Request<'_>| {
                    std::assert_matches!(request.target(), "/first" | "/again");
                    stream.write_all(FIRST)
                },
            )
        },
        |first| {
            AcceptScript::with(
                move |acceptor| {
                    peer::Conn::serve::<false, _>(
                        acceptor,
                        |stream: &Stream<'_>, request: peer::Request<'_>| {
                            assert_eq!(request.target(), "/second");
                            stream.write_all(SECOND)
                        },
                    )
                },
                |second| {
                    let paths = [
                        format!("http://{}/first", first.addr()),
                        format!("http://{}/second", second.addr()),
                        format!("http://{}/again", first.addr()),
                    ];
                    origins::Plan::new(Config::new(first.addr().to_string()), 2, 1, 2)
                        .expect("dynamic client plan")
                        .enter(
                            (),
                            |app| {
                                for (path, expected) in paths.iter().zip([b"A", b"B", b"A"]) {
                                    let response = app
                                        .app
                                        .drive(app.handle.send(Method::GET, path, &[]))
                                        .expect("drive HTTP request")
                                        .expect("HTTP response");
                                    assert!(response.chunks().flatten().eq(expected));
                                }
                                let full = app
                                    .app
                                    .drive(app.handle.get("http://third.invalid/"))
                                    .expect("drive origin admission")
                                    .err()
                                    .expect("third origin exceeds capacity");
                                assert!(matches!(
                                    full.cause(),
                                    sark_client::Error::Origin(sark_client::OriginError::Capacity)
                                ));
                            },
                            &mut Shutdown,
                        )
                        .expect("HTTP client execution");
                    first
                        .stop()
                        .expect("peer thread")
                        .expect("stop first origin");
                    second
                        .stop()
                        .expect("peer thread")
                        .expect("stop second origin");
                },
            )
            .expect("spawn second origin");
        },
    )
    .expect("spawn first origin");
}
