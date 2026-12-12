use common::server::MAX_CONNECTIONS;
use std::convert::Infallible;
pub mod common;

use std::net::{Shutdown, TcpStream};

use common::{
    route::{select::SelectiveDispatch, skip::SkipDispatch},
    server::{Plan, peer::Endpoint as _},
};

#[test]
fn declared_room() {
    use common::route::{baseline::Full, skip::Lean};
    use o3::buffer::write::{Sink as _, raw::Slice};
    use sark_h1::wire::response::Context;
    use sark_http::{
        h1::head::line::Version,
        payload::response::declared::Spec as _,
    };

    const DATE: &[u8; 29] = b"Mon, 07 Dec 2026 00:00:00 GMT";
    const WIRE: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\nContent-Length: 2\r\nDate: Mon, 07 Dec 2026 00:00:00 GMT\r\n\r\nok";
    let response = Context::new(Version::Eleven);
    for room in [WIRE.len() - 1, WIRE.len()] {
        let mut bytes = [0xa5; WIRE.len() + 1];
        let mut out = Slice::new(&mut bytes[..1 + room]);
        out.write_slice(b"!").expect("preceding response");
        let added = response.declared::<Full, _>(Lean::HEAD, DATE, out.reborrow());
        if room == WIRE.len() {
            assert_eq!(added, Some(2));
            assert_eq!(out.into_mut().split_at(1), (b"!".as_slice(), WIRE));
        } else {
            assert_eq!(added, None);
            assert_eq!(out.into_mut(), b"!");
            assert!(bytes[1..].iter().all(|byte| *byte == 0xa5));
        }
    }
}

#[test]
fn resumes_partial_pipeline() {
    use common::client::runtime::sockets::{Plain, Receive as _};
    use std::str;

    const REQUEST: &[u8] = b"GET /full HTTP/1.1\r\nHost: x\r\nConnection: other\r\n\r\n";
    const LEAN: &[u8] = b"GET /lean HTTP/1.0\r\nHost: x\r\nConnection: keep-alive\r\n\r\n";
    const CLOSE: &[u8] = b"GET /full HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    const FULL_COUNT: usize = 33;
    const LEAN_COUNT: usize = 2;
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let reports = Plan::try_plain::<SkipDispatch, _>(
                plan.with_bound(listener),
                context,
                (),
                sark_fiber::Config::new(MAX_CONNECTIONS),
            )
            .expect("server execution");
            reports.events().expect("retirement");
            Ok::<(), Infallible>(())
        },
        |addr| {
            let mut peer = Plain::connect(addr).expect("connect");
            let split = CLOSE.len() - 1;
            let mut input = REQUEST.repeat(FULL_COUNT);
            input.extend_from_slice(&LEAN.repeat(LEAN_COUNT));
            input.extend_from_slice(&CLOSE[..split]);
            peer.write(&input)
                .expect("write pipeline and partial request");
            for index in 0..FULL_COUNT + LEAN_COUNT {
                let full = index < FULL_COUNT;
                let reply = peer.response().expect("complete pipelined response");
                let head = str::from_utf8(reply.head()).expect("ASCII response head");
                assert!(head.starts_with(if full { "HTTP/1.1 " } else { "HTTP/1.0 " }));
                assert_eq!(reply.parts(), (200, b"ok".as_slice()));
                assert!(head.contains("\r\ncontent-type: text/plain\r\n"));
                assert!(!head.contains("\r\nvary: "));
                assert!(!head.contains("\r\nServer: "));
                assert_eq!(head.contains("\r\nDate: "), full);
                assert_eq!(head.contains("\r\nConnection: keep-alive\r\n"), !full);
            }
            let mut tail = CLOSE[split..].to_vec();
            tail.extend_from_slice(REQUEST);
            peer.write(&tail).expect("finish close request");
            {
                let last = peer.response().expect("close response");
                let head = str::from_utf8(last.head()).expect("ASCII response head");
                assert!(
                    head.starts_with("HTTP/1.1 ") && head.contains("\r\nConnection: close\r\n")
                );
                assert_eq!(last.parts(), (200, b"ok".as_slice()));
            }
            assert!(peer.buffer().is_empty());
            assert_eq!(peer.receive().expect("read to EOF"), 0);
        },
    )
    .expect("H1 test server");
}

#[test]
fn selects_requested_fields() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let reports = Plan::try_plain::<SelectiveDispatch, _>(
                plan.with_bound(listener),
                context,
                (),
                sark_fiber::Config::new(MAX_CONNECTIONS),
            )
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
    use sark_http::{
        field::date::Stamp,
        h1::{
            codec::decode::response::Decoder,
            framing::ResponseBody,
        },
        payload::response::Method,
    };
    use std::time::Duration;

    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let reports = Plan::try_plain::<SkipDispatch, _>(
                plan.with_bound(listener),
                context,
                (),
                sark_fiber::Config::new(MAX_CONNECTIONS),
            ).expect("server execution");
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
        let wire = bind.try_eof(pipeline, Duration::from_secs(2))
            .expect("both responses and EOF");
        let full = Decoder::new(Method::Other).collect(&wire)
            .expect("valid identity head").expect("complete identity head");
        assert_eq!(full.status.as_u16(), 200);
        assert!(full.payload == ResponseBody::Fixed(2));
        assert_eq!(
            full.fields.get("content-type").expect("content-type").as_bytes(),
            b"text/plain"
        );
        assert!(full.fields.get("vary").is_none(), "tiny body never varies");
        assert!(full.fields.get("server").is_none(), "no built-in Server");
        let date = full.fields.get("date").expect("identity Date").as_bytes();
        assert_eq!(date.len(), Stamp::LEN);
        assert!(!date.starts_with(b"Mon, 01 Jan 2000"), "live Date");
        let rest = wire[full.header_len.get() as usize..]
            .strip_prefix(b"ok").expect("first identity body");
        let plain = Decoder::new(Method::Other).collect(rest)
            .expect("valid second head").expect("complete second head");
        assert!(plain.payload == ResponseBody::Fixed(2));
        assert!(plain.fields.get("content-encoding").is_none(), "below the gzip minimum");
        assert_eq!(&rest[plain.header_len.get() as usize..], b"ok");

        let no_date =
            String::from_utf8(bind.try_get("/no-date").expect("no-date response")).expect("utf8");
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
