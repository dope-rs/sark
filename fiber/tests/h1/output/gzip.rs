use std::{cell::Cell, convert::Infallible, num::NonZero, str};

use crate::common::server::{self, peer::Endpoint as _};
use dope::manifold::network::listener::conn::write::HEADER_CAPACITY;
use sark_core::http::payload::compress::Gzip;

#[test]
fn frames_compressed() {
    let (harness, plan) = server::Plan::isolated().expect("isolated listener");
    let mut errors = Vec::new();
    harness.run(|context, listener| {
        errors = server::Plan::try_observe::<&str>(plan, context, listener, &Cell::default())
            .expect("prepare listener");
        Ok::<_, Infallible>(())
    }, |bind| {
        for (path, shape, len, encoding, accepts, status, zipped, fields) in [
            ("encoding", 0, 512, 0, "identity", 200, false, 1),
            ("encoding", 2, 512, 0, "identity", 200, false, 1),
            ("encoding", 3, 512, 0, "identity", 200, false, 2),
            ("encoding-gzip", 0, 512, 0, "gzip", 200, true, 1),
            ("encoding-gzip", 0, 512, 0, "identity", 200, false, 1),
            ("encoding-gzip", 0, 512, 3, "gzip", 200, true, 1),
            ("encoding-gzip", 0, 512, 3, "identity", 200, false, 1),
            ("encoding-gzip", 2, 512, 0, "gzip", 200, true, 1),
            ("encoding-gzip", 3, 512, 0, "gzip", 200, true, 2),
            ("encoding-gzip", 2, 32 * 1024, 0, "gzip", 200, true, 1),
            ("encoding-gzip", 3, 32 * 1024, 0, "gzip", 200, true, 2),
            ("encoding-gzip", 6, 5, 0, "gzip", 200, false, 1),
            ("encoding-gzip", 6, 300 * 1024, 0, "gzip", 200, false, 1),
            ("encoding-gzip", 2, 7, 1, "gzip", 200, false, 1),
            ("encoding-gzip", 2, 300 * 1024, 0, "gzip", 200, false, 1),
            ("encoding-gzip", 3, 300 * 1024, 0, "gzip", 200, false, 2),
            ("encoding", 3, 512, 1, "identity;q=0,gzip", 200, false, 2),
            ("encoding", 3, 512, 2, "identity;q=0,gzip", 406, false, 2),
            ("encoding-required", 3, 512, 1, "identity;q=0,gzip", 500, false, 2),
            ("encoding-required", 3, 512, 2, "identity;q=0,gzip", 200, true, 2),
            ("encoding", 0, 24_739, 0, "identity;q=0,gzip;q=0", 406, false, 1),
            ("encoding", 4, 1, 0, "identity;q=0,gzip;q=0", 500, false, 0),
            ("encoding", 4, 0, 0, "identity", 500, false, 1),
            ("encoding-gzip", 4, 0, 0, "gzip", 500, false, 1),
            ("encoding", 5, 0, 0, "identity", 500, false, 1),
            ("encoding-required", 0, 512, 4, "gzip", 500, false, 1),
        ] {
            let calls = usize::from((2..=5).contains(&shape));
            let request = format!(
                "GET /{path}?shape={shape}&len={len}&encoding={encoding}&calls={calls}&fields={fields} HTTP/1.1\r\nHost: fixture\r\nAccept-Encoding: {accepts}\r\nConnection: close\r\n\r\n"
            );
            let reply = bind.try_request(&[request.as_bytes()]).expect("encoded response");
            let end = reply.windows(4).position(|part| part == b"\r\n\r\n").expect("response head") + 4;
            let head = str::from_utf8(&reply[..end]).expect("response fields");
            let body = &reply[end..];
            assert!(head.starts_with(&format!("HTTP/1.1 {status} ")), "{request}\n{head}");
            if status == 200 {
                let declared = head.lines().find_map(|line| {
                    line.strip_prefix("Content-Length: ").map(|len| len.parse::<usize>().expect("length"))
                }).expect("content length");
                assert_eq!(declared, body.len());
                if encoding == 0 {
                    let value = if fields == 1 { "measure" } else { "emitted" };
                    assert!(head.contains(&format!("x-drift: {value}\r\n")));
                }
                assert_eq!(head.contains("content-encoding: gzip\r\n"), zipped);
                assert_eq!(head.contains("cache-control: public, max-age=60\r\n"), encoding == 3);
                if path == "encoding-gzip" || path == "encoding-required" {
                    assert_eq!(head.matches("vary: Accept-Encoding\r\n").count(), 1);
                }
                if zipped {
                    assert!(body.starts_with(&[0x1f, 0x8b]));
                } else {
                    assert_eq!(body.len(), len);
                    assert!(body.iter().all(|byte| *byte == b'x'));
                }
            }
        }
        for _ in 0..=Gzip::SLOTS.get() {
            let reply = bind.try_request(&[
                b"GET /encoding-required?shape=3&len=0&calls=1&fields=2 HTTP/1.1\r\nHost: fixture\r\nAccept-Encoding: gzip\r\nConnection: close\r\n\r\n",
            ]).expect("empty required member");
            assert!(reply.starts_with(b"HTTP/1.1 200 "));
            assert!(reply.windows(2).any(|part| part == [0x1f, 0x8b]));
        }
        for shape in 0..=3 {
            for (method, status) in [("HEAD", 200), ("GET", 204), ("GET", 304), ("GET", 205)] {
                let request = format!(
                    "{method} /encoding-gzip?shape={shape}&status={status}&calls=0&fields=1 HTTP/1.1\r\nHost: fixture\r\nAccept-Encoding: gzip\r\nConnection: close\r\n\r\n"
                );
                let reply = bind.try_request(&[request.as_bytes()]).expect("omitted response");
                let reply = str::from_utf8(&reply).expect("omitted fields");
                let (head, body) = reply.split_once("\r\n\r\n").expect("omitted head");
                assert!(head.starts_with(&format!("HTTP/1.1 {status} ")));
                assert!(body.is_empty());
                assert_eq!(head.contains("Content-Length: 0"), status == 205);
                assert!(!head.contains("Transfer-Encoding:"));
                assert!(!head.contains("content-encoding:"));
                assert!(head.contains("vary: Accept-Encoding"));
            }
        }
        let reply = bind.try_request(&[
            b"GET /encoding?status=103&calls=0&fields=0 HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n",
        ]).expect("informational rejection");
        assert!(reply.starts_with(b"HTTP/1.1 500 "));
    }).expect("encoded response session");
    use sark_core::http::{
        h1::head::request::Coding,
        payload::response::{exact, status::Code},
    };
    use sark_h1::wire::{Failure, output::Error, response};
    let padded = 131 + b"vary: Accept-Encoding\r\n".len();
    let overflow = Error::Overflow {
        base: padded - 20 + usize::MAX.ilog10() as usize + 1,
        added: usize::MAX,
    };
    let expected = [
        Error::NotAcceptable(Coding::GzipOnly),
        Error::Encoding { actual: 2 },
        Error::NotAcceptable(Coding::Refused),
        Error::Size(exact::Overflow {
            current: usize::MAX,
            added: NonZero::<usize>::MIN,
        }),
        overflow,
        overflow,
        Error::Wire(response::Error::PlanOverflow {
            current: padded,
            added: usize::MAX,
        }),
        Error::Wire(response::Error::WriteCapacity {
            required: HEADER_CAPACITY + 1,
            actual: HEADER_CAPACITY,
        }),
        Error::Informational(Code::EARLY_HINTS),
    ]
    .map(|cause| format!("{:?}", Failure::Output(cause)));
    assert_eq!(errors, expected);
}
