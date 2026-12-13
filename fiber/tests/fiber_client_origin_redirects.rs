pub mod common;

use std::str;

use o3::buffer::raw::Chunks as _;

use common::client::{
    config::FLAVORS,
    routes::*,
    runtime::{cases::Request, peer},
};
use dope::{core::dope_sys::thread, runtime::process};
use dope_test::harness::{GUARD, peer::TcpAcceptor};
use sark_client::config::Config;
use sark_client::{Error, Safety, protocol::redirect};
use sark_http::{method::Known, payload::response::status};

const TO_B: &[u8] =
    b"HTTP/1.1 302 Found\r\nLocation: /b\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
const KEEP_OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
const MISSING: &[u8] =
    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";

#[test]
fn follows_origin_redirects() -> Result<(), peer::Run> {
    let routes: &[(&str, &[u8])] = &[
        ("/dir/start", b"HTTP/1.1 302 Found\r\nLocation: next\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n"),
        ("/dir/next", b"HTTP/1.1 301 Moved Permanently\r\nLocation: /item?step=1\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n"),
        ("/item?step=1", b"HTTP/1.1 302 Found\r\nLocation: ?step=2\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n"),
        ("/item?step=2", KEEP_OK),
        ("/a", TO_B),
        ("/b", b"HTTP/1.1 302 Found\r\nLocation: /a\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n"),
    ];
    peer::Reply::Get(routes, MISSING).run(|addr| {
        for flavor in FLAVORS {
            flavor
                .get(addr, "/dir/start")
                .run(|result| {
                    let response = result.expect("redirect response");
                    assert_eq!(response.status(), status::Code::OK);
                    assert!(response.chunks().flatten().eq(b"ok"));
                })
                .expect("drive request fixture");
            flavor
                .get(addr, "/a")
                .run(|outcome| {
                    let failure = outcome.err().expect("redirect loop must be rejected");
                    assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                    assert!(matches!(
                        failure.cause(),
                        Error::Redirect(redirect::Error::Loop)
                    ));
                })
                .expect("drive request fixture");
        }
    })
}

#[test]
fn preserves_method_policy() {
    let headers = [
        ("cOnTeNt-EnCoDiNg", "gzip"),
        ("Content-Language", "en"),
        ("Content-Location", "/resource"),
        ("Content-Type", "application/octet-stream"),
        ("Digest", "sha-256=original"),
        ("Last-Modified", "Wed, 28 Oct 2026 12:00:00 GMT"),
        ("Content-Digest", "sha-256=:original:"),
        ("Repr-Digest", "sha-256=:original:"),
        ("Content-Range", "bytes 0-6/7"),
        ("X-Metadata", "retained"),
    ];
    let found: &[u8] = b"HTTP/1.1 302 Redirect\r\nLocation: /final\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
    let keep: &[u8] = b"HTTP/1.1 307 Redirect\r\nLocation: /final\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
    let after: &[u8] = b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /after\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
    let terminal = [("/start", "GET", false, TERMINAL)];
    let rewrite = [
        ("/start", "POST", true, found),
        ("/final", "GET", false, after),
        ("/after", "GET", false, OK),
    ];
    let post = [("/start", "POST", true, keep), ("/final", "POST", true, OK)];
    let get = [("/start", "GET", true, keep), ("/final", "GET", true, OK)];
    for flavor in FLAVORS {
        for (initial, steps) in [
            (None, &terminal[..]),
            (Some(Known::Post), &rewrite[..]),
            (Some(Known::Post), &post[..]),
            (Some(Known::Get), &get[..]),
        ] {
            let mut acceptor =
                TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("policy listener");
            let addr = acceptor.local_addr().expect("listener address");
            let (served, ()) = thread::Join::scope(
                move || {
                    let (request, code) = match initial {
                        None => (flavor.get(addr, "/start"), status::Code::NOT_MODIFIED),
                        Some(method) => (
                            Request::new(
                                flavor,
                                addr,
                                Config::new(addr.to_string()),
                                method.into(),
                                "/start",
                                &headers,
                                b"payload",
                            ),
                            status::Code::OK,
                        ),
                    };
                    request
                        .run(|result| assert_eq!(result.expect("response").status(), code))
                        .expect("drive request fixture");
                },
                process::STACK,
                |join| {
                    let result = (|| {
                        let mut steps = steps.iter();
                        loop {
                            let socket = acceptor.accept_in(Some(GUARD))?;
                            socket.read_wait(Some(GUARD))?;
                            socket.write_wait(Some(GUARD))?;
                            socket.set_nodelay(true)?;
                            let mut conn = peer::Conn::new(&socket);
                            while let Some(request) = conn.try_request()? {
                                let &(path, method, retain, reply) =
                                    steps.next().expect("expected hop");
                                assert_eq!(request.target(), path);
                                assert_eq!(request.method(), method);
                                assert_eq!(
                                    request.body(),
                                    if retain { &b"payload"[..] } else { &[] }
                                );
                                if initial.is_some() {
                                    let wire =
                                        str::from_utf8(request.wire()).expect("ASCII request");
                                    let names = wire.split("\r\n").skip(1).filter_map(|line| {
                                        line.split_once(": ").map(|(key, _)| key)
                                    });
                                    let mut seen = headers.map(|(name, _)| (name, false));
                                    for key in names {
                                        if let Some((_, found)) =
                                            seen.iter_mut().find(|(name, _)| *name == key)
                                        {
                                            *found = true;
                                        }
                                    }
                                    for (name, found) in seen {
                                        assert_eq!(
                                            found,
                                            retain || name == "X-Metadata",
                                            "redirect content policy for {name}",
                                        );
                                    }
                                }
                                conn.write_all(reply)?;
                                if steps.len() == 0 {
                                    return conn.closed();
                                }
                            }
                            assert!(initial.is_some(), "terminal request");
                        }
                    })();
                    (result, join.finish())
                },
            )
            .expect("client worker");
            served.expect("redirect policy must finish");
            peer::Conn::empty(&mut acceptor).expect("no extra redirect requests");
        }
    }
}
