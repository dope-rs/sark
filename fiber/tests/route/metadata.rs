use crate::common;
use std::convert::Infallible;

use std::net::{Shutdown, TcpStream};

use common::{
    route::{select::SelectiveDispatch, skip::SkipDispatch},
    server::{Plan, peer::Endpoint as _},
};

#[test]
fn declared_room() {
    use common::route::{baseline::Full, skip::Lean};
    use o3::buffer::write::{Sink as _, raw::Slice};
    use sark_core::http::{h1::head::line::Version, payload::response::declared::Spec as _};
    use sark_h1::wire::response::Context;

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
        |context, listener| Plan::serve::<SkipDispatch>(plan, context, listener),
        |addr| {
            let mut peer = Plain::connect(addr).expect("connect");
            let split = CLOSE.len() - 1;
            let mut input =
                Vec::with_capacity(REQUEST.len() * FULL_COUNT + LEAN.len() * LEAN_COUNT + split);
            for (request, count) in [(REQUEST, FULL_COUNT), (LEAN, LEAN_COUNT)] {
                for _ in 0..count {
                    input.extend_from_slice(request);
                }
            }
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
            input.clear();
            input.extend_from_slice(&CLOSE[split..]);
            input.extend_from_slice(REQUEST);
            peer.write(&input).expect("finish close request");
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
        |context, listener| Plan::serve::<SelectiveDispatch>(plan, context, listener),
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
            for (path, body) in [
                (b"/items/new?tag=rust".as_slice(), b"minimal".as_slice()),
                (b"/items/4", b"routed"),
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
                (b"/minimal?ignored=\x01", b"400"),
                (b"/full?ignored=\x01", b"400"),
            ] {
                assert_eq!(
                    addr.try_exchange(path).expect("route response").get(9..12),
                    Some(status.as_slice()),
                    "{path:?}"
                );
            }
        },
    )
    .expect("H1 test server");
}

#[test]
fn skip_shapes_headers() {
    use sark_core::http::{
        field::date::Stamp,
        h1::{
            framing::ResponseBody,
            head::{Limit, response::State},
        },
        payload::response::Method,
    };
    use std::time::Duration;

    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| Plan::serve::<SkipDispatch>(plan, context, listener),
        |bind| {
        for path in ["/lean","/no-date"] {
            let wire = bind.try_get(path).expect("response");
            let reply = str::from_utf8(&wire).expect("ASCII");
            assert!(!reply.contains("Date:"));
            assert!(reply.ends_with("\r\n\r\nok"));
            if path == "/lean" {
                assert!(reply.starts_with("HTTP/1.1 200 "));
                assert!(reply.contains("Content-Length: 2\r\n"));
                assert!(!reply.contains("Server:"));
                assert!(reply.contains("content-type: text/plain\r\n"));
            }
        }

        let pipeline = b"GET /full HTTP/1.1\r\nHost: x\r\n\r\n\
            GET /full HTTP/1.1\r\nHost: x\r\nAccept-Encoding: identity;q=0, gzip\r\nConnection: close\r\n\r\n";
        let wire = bind.try_eof(pipeline, Duration::from_secs(2))
            .expect("both responses and EOF");
        let mut rest = wire.as_slice();
        for first in [true, false] {
            let mut head = State::new(rest, Method::Other, Limit::RESPONSE);
            let mut fields = head.progress();
            let mut date = None;
            let mut kind = None;
            while let Some(field) = fields.read::<Infallible>().expect("valid response field") {
                let name = field.name();
                if first {
                    assert!(!name.eq_ignore_ascii_case(b"vary"), "tiny body never varies");
                    assert!(!name.eq_ignore_ascii_case(b"server"), "no built-in Server");
                    if name.eq_ignore_ascii_case(b"content-type") {
                        kind = Some(field.value());
                    } else if name.eq_ignore_ascii_case(b"date") {
                        date = Some(field.value());
                    }
                } else {
                    assert!(!name.eq_ignore_ascii_case(b"content-encoding"), "below the gzip minimum");
                }
            }
            let admitted = fields.parts().expect("complete head").admit().expect("response framing");
            assert_eq!(admitted.status().as_u16(), 200);
            assert!(admitted.body() == ResponseBody::Fixed(2));
            if first {
                assert_eq!(kind, Some(b"text/plain".as_slice()));
                let date = date.expect("identity Date");
                assert_eq!(date.len(), Stamp::LEN);
                assert!(!date.starts_with(b"Mon, 01 Jan 2000"), "live Date");
            }
            rest = rest[admitted.wire_len().get() as usize..]
                .strip_prefix(b"ok").expect("identity body");
        }
        assert!(rest.is_empty());
    }
    ).expect("H1 test server");
}
