use common::server::MAX_CONNECTIONS;
use sark_fiber::server::Serve as _;
use std::convert::Infallible;
pub mod common;

use std::net::{Shutdown, TcpStream};

use common::{
    route::{select::SelectiveDispatch, skip::SkipDispatch},
    server::{Plan, peer::Endpoint as _},
};

const FULL_HEAD_PREFIX: &[u8] =
    b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\nContent-Length: 2\r\nServer: sark\r\nDate: ";

#[test]
fn resumes_partial_pipeline() {
    use std::{
        io::{Read, Write},
        time::Duration,
    };

    const REQUEST: &[u8] = b"GET /full HTTP/1.1\r\nHost: x\r\nConnection: other\r\n\r\n";
    const LEAN: &[u8] = b"GET /lean HTTP/1.0\r\nHost: x\r\nConnection: keep-alive\r\n\r\n";
    const LEAN_RESPONSE: &[u8] = b"HTTP/1.0 200 OK\r\ncontent-type: text/plain\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
    const CLOSE: &[u8] = b"GET /full HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            SkipDispatch::serve(
                plan.with_bound(listener),
                context,
                (),
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("server execution");
            reports.events().expect("retirement");
            Ok::<(), Infallible>(())
        },
        |addr| {
            let mut peer = TcpStream::connect(addr).expect("connect");
            peer.set_read_timeout(Some(Duration::from_secs(3)))
                .expect("timeout");
            let split = CLOSE.len() - 1;
            let mut input = REQUEST.repeat(33);
            input.extend_from_slice(&LEAN.repeat(2));
            input.extend_from_slice(&CLOSE[..split]);
            peer.write_all(&input)
                .expect("write pipeline and partial request");
            let mut replies = [0; 33 * 117];
            peer.read_exact(&mut replies)
                .expect("all complete replies across the turn limit");
            for reply in replies.chunks_exact(117) {
                assert!(reply.starts_with(FULL_HEAD_PREFIX) && reply.ends_with(b"\r\n\r\nok"));
            }
            let mut lean = [0; 2 * LEAN_RESPONSE.len()];
            peer.read_exact(&mut lean)
                .expect("different route and undated batch");
            assert_eq!(lean, LEAN_RESPONSE.repeat(2).as_slice());
            let mut tail = CLOSE[split..].to_vec();
            tail.extend_from_slice(REQUEST);
            peer.write_all(&tail).expect("finish close request");
            let mut last = String::new();
            peer.read_to_string(&mut last).expect("read to EOF");
            assert_eq!(last.matches("HTTP/1.1 ").count(), 1);
            assert!(last.contains("Connection: close\r\n") && last.ends_with("\r\n\r\nok"));
        },
    )
    .expect("H1 test server");
}

#[test]
fn selects_requested_fields() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            SelectiveDispatch::serve(
                plan.with_bound(listener),
                context,
                (),
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("server execution");
            reports.events().expect("retirement");
            Ok::<(), Infallible>(())
        },
        |addr| {
            TcpStream::connect(addr)
                .expect("connect early-close peer")
                .shutdown(Shutdown::Both)
                .expect("close early peer");
            assert_eq!(
                addr.try_exchange(b"/minimal?ignored=yes")
                    .expect("minimal response")
                    .get(9..12),
                Some(b"200".as_slice()),
            );
            assert!(
                addr.try_exchange(b"/items/new?tag=rust")
                    .expect("literal response")
                    .ends_with(b"minimal"),
                "the strict literal route must win over its parameter fallback",
            );
            for (path, body) in [
                (b"/items/4".as_slice(), b"routed".as_slice()),
                (b"/items/4?tag=rust", b"routed"),
                (b"/items/42suffix", b"minimal"),
                (b"/items/42suffix?tag=rust", b"minimal"),
                (b"/items/42suffix.", b"routed"),
                (b"/items/42suffix.gz", b"full"),
                (b"/items/42suffix.gx?tag=rust", b"routed"),
            ] {
                assert!(
                    addr.try_exchange(path)
                        .expect("prefix response")
                        .ends_with(body),
                    "wrong route for {path:?}",
                );
            }
            for (path, status) in [
                (b"/items/4/".as_slice(), b"404"),
                (b"/items/4/2suffix", b"404"),
                (b"/items/42?tag=rust", b"418"),
                (b"/public/items/42?tag=rust", b"418"),
                (b"/number/1", b"200"),
                (b"/number/x", b"400"),
            ] {
                assert_eq!(
                    addr.try_exchange(path).expect("route response").get(9..12),
                    Some(status.as_slice()),
                );
            }

            let unused = b"/minimal?ignored=\x01";
            assert_eq!(
                addr.try_exchange(unused)
                    .expect("invalid selective response")
                    .get(9..12),
                Some(b"400".as_slice()),
                "selective extraction must not bypass protocol-level target validation",
            );

            let full_bad = b"/full?ignored=\x01";
            assert_eq!(
                addr.try_exchange(full_bad)
                    .expect("invalid full response")
                    .get(9..12),
                Some(b"400".as_slice()),
            );
        },
    )
    .expect("H1 test server");
}

#[test]
fn skip_shapes_headers() {
    use common::server::peer::request_to_eof;
    use o3::buffer::{storage, write::SpareExt as _};
    use sark_http::{
        h1::{
            framing::ResponseBody,
            head::{Limit, response},
        },
        payload::{compress::inflate, response::Method},
    };
    use std::{iter, time::Duration};

    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            SkipDispatch::serve(
                plan.with_bound(listener),
                context,
                (),
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("server execution");
            reports.events().expect("retirement");
            Ok::<(), Infallible>(())
        },
        |bind| {
        let lean = String::from_utf8(bind.try_get("/lean").expect("lean response")).expect("utf8");
        assert!(lean.starts_with("HTTP/1.1 200 "), "lean status: {lean:?}");
        assert!(
            lean.contains("Content-Length: 2\r\n"),
            "lean content-length: {lean:?}"
        );
        assert!(
            lean.ends_with("\r\n\r\nok"),
            "lean body must arrive: {lean:?}"
        );
        assert!(!lean.contains("Server:"), "lean must omit Server: {lean:?}");
        assert!(!lean.contains("Date:"), "lean must omit Date: {lean:?}");
        assert!(
            lean.contains("content-type: text/plain\r\n"),
            "lean keeps content-type: {lean:?}"
        );

        let pipeline = b"GET /full HTTP/1.1\r\nHost: x\r\n\r\n\
            GET /full HTTP/1.1\r\nHost: x\r\nAccept-Encoding: identity;q=0, gzip\r\nConnection: close\r\n\r\n";
        let wire = request_to_eof(bind, pipeline, Duration::from_secs(2))
            .expect("both responses and EOF");
        let (full, gzip) = wire.split_at(117);
        let date = full
            .strip_prefix(FULL_HEAD_PREFIX)
            .and_then(|tail| tail.strip_suffix(b"\r\n\r\nok"))
            .expect("complete identity response");
        assert!(!date.starts_with(b"Mon, 01 Jan 2000"), "live Date");

        let head = response::Parts::scan(gzip, Method::Other, Limit::RESPONSE)
            .expect("gzip head")
            .expect("complete head")
            .admit()
            .expect("gzip framing");
        let body = &gzip[head.wire_len().get() as usize..];
        assert_eq!(head.status().as_u16(), 200);
        assert_eq!(head.coding(), response::Coding::Gzip);
        assert!(head.body() == ResponseBody::Fixed(body.len()));
        assert!(!head.control().is_reusable());
        let mut decoded = storage::Owned::try_with(2).expect("decoded body");
        let mut spare = decoded.spare();
        spare.fill(0);
        inflate::Gzip::default()
            .decode(iter::once(body), spare)
            .expect("valid gzip body");
        assert_eq!(decoded.as_ref(), b"ok");

        let no_srv = String::from_utf8(bind.try_get("/no-server").expect("no-server response"))
            .expect("utf8");
        assert!(
            !no_srv.contains("Server:"),
            "no-server must omit Server: {no_srv:?}"
        );
        assert!(
            no_srv.contains("Date: "),
            "no-server keeps Date: {no_srv:?}"
        );
        assert!(
            !no_srv.contains("Mon, 01 Jan 2000"),
            "no-server must emit the live Date: {no_srv:?}"
        );
        assert!(
            no_srv.ends_with("\r\n\r\nok"),
            "no-server body must arrive: {no_srv:?}"
        );

        let no_date =
            String::from_utf8(bind.try_get("/no-date").expect("no-date response")).expect("utf8");
        assert!(
            no_date.contains("Server: sark\r\n"),
            "no-date keeps Server: {no_date:?}"
        );
        assert!(
            !no_date.contains("Date:"),
            "no-date must omit Date: {no_date:?}"
        );
        assert!(
            no_date.ends_with("\r\n\r\nok"),
            "no-date body must arrive: {no_date:?}"
        );
    }
    ).expect("H1 test server");
}
