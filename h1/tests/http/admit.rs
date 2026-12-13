use crate::common::http::{
    framing::{EXPECT_VERSIONS, NO_AUTHORITY},
    head::{
        CONNECT_RESPONSES,
        budget::{LIMIT, REQUEST, RESPONSE},
    },
    version,
};
use core::{convert::Infallible, num::NonZero};
use sark_core::http::{
    h1::{
        self,
        field::expect::{self, Decision},
        framing::{self, RequestBody, ResponseBody},
        head::{
            Boundary, Limit, ParseError, Semantic,
            line::Version,
            request::{self, scan},
            response,
        },
        target,
    },
    payload::response::{Method, status::Code},
};
use sark_h1::http::codec::decode::response::Decoder;

#[test]
fn authority() {
    use target::Error::{EmptyAuthority, MissingHost};
    let absolute = b"GET http:///path HTTP/1.1\r\nHost: example.com\r\n\r\n";
    for (wire, error) in [
        (NO_AUTHORITY, EmptyAuthority),
        (b"GET / HTTP/1.1\r\nHost:\r\n\r\n", EmptyAuthority),
        (absolute, EmptyAuthority),
        (b"GET / HTTP/1.1\r\n\r\n", MissingHost),
    ] {
        let cause = Semantic::Admission(framing::RequestError::Authority(error));
        let result = request::Parts::scan(wire, Limit::DEFAULT);
        assert_eq!(result.err(), Some(ParseError::Semantic(cause)));
    }
    let target = target::Target::parse(b"GET", b"/").expect("target");
    let admit = request::Fields::default()
        .admit_target(target, Version::Ten, target::Policy::AllowEmpty)
        .expect("optional authority");
    assert!(matches!(admit.authority(), target::Source::Empty));
}

#[test]
fn scan_errors() {
    let post = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nExpect: fancy\r\n\r\nx";
    for (wire, limit, cause) in [
        (
            NO_AUTHORITY,
            Limit::DEFAULT,
            framing::RequestError::Authority(target::Error::EmptyAuthority),
        ),
        (
            post,
            Limit::DEFAULT.with_bytes(post.len()),
            framing::RequestError::Expectation(expect::Error::Unsupported),
        ),
    ] {
        let mut state = scan::State::new(wire, limit);
        let error = loop {
            match state.read::<Infallible>() {
                Ok(Some(_)) => {}
                Ok(None) => panic!("expected rejection"),
                Err(error) => break error,
            }
        };
        assert_eq!(error, ParseError::Semantic(Semantic::Admission(cause)));
        assert!(core::ptr::eq(state.as_ref(), wire));
    }
}

#[test]
fn head_lends_fields() {
    let upgrade = b"GET /socket HTTP/1.1\r\nHost: origin.example\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nContent-Length: 0\r\n\r\nframe";
    let query = b"GET /chat?q=1 HTTP/1.1\r\nHost: example.test\r\nX-A:  value \t\r\n\r\nbody";
    let offered: &[(&[u8], &[u8])] = &[
        (b"Host", b"origin.example"),
        (b"Connection", b"Upgrade"),
        (b"Upgrade", b"websocket"),
        (b"Content-Length", b"0"),
    ];
    let trimmed: &[(&[u8], &[u8])] = &[(b"Host", b"example.test"), (b"X-A", b"value")];
    for (wire, limit, target, suffix, expected, switch) in [
        (
            upgrade.as_slice(),
            upgrade.len(),
            b"/socket".as_slice(),
            b"frame".as_slice(),
            offered,
            true,
        ),
        (query, 1024, b"/chat?q=1", b"body", trimmed, false),
    ] {
        let mut parser = scan::State::new(wire, Limit::DEFAULT.with_bytes(limit));
        let mut fields = Vec::new();
        while let Some(field) = parser.field::<Infallible>().expect("request field") {
            fields.push(field);
        }
        let scan::Progress::Complete(head) = parser.finish() else {
            panic!("complete request must parse");
        };
        let (method, path) = head.line();
        assert_eq!(method, b"GET");
        assert_eq!(path, target);
        assert_eq!(path.as_ptr(), wire[4..].as_ptr());
        assert_eq!(head.version(), Version::Eleven);
        assert_eq!(head.admission().body(), RequestBody::Empty);
        assert_eq!(head.connection().is_upgrade(), switch);
        assert_eq!(&wire[head.wire_len().get() as usize..], suffix);
        assert_eq!(fields.len(), expected.len());
        for (field, &(name, value)) in fields.iter().zip(expected) {
            assert_eq!((field.name(), field.value()), (name, value));
            assert_eq!(field.value_span().get(wire), Some(value));
        }
    }
}

#[test]
fn unfinished_heads() {
    let conflict =
        b"GET / HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n";
    for (wire, expected) in [
        (b"GET / HTTP/1.1\r\nHost: x\r\n".as_slice(), Some(false)),
        (b"GET / HTTP/1.1\r\nConnection: Upgrade\r\n\r\n", None),
        (b"GET / HTTP/1.1\r\nHost: one\r\nHost: two\r\n\r\n", None),
        (conflict, None),
        (
            b"GET / HTTP/1.1\r\nHost: x\r\nX-Bad: safe\0shadow\r\n\r\n",
            None,
        ),
    ] {
        let scan = request::Parts::scan(wire, Limit::DEFAULT.with_bytes(wire.len()));
        assert_eq!(scan.ok().map(|head| head.is_some()), expected, "{wire:?}");
    }
}

#[test]
fn expectation_version() {
    for &(request, expected) in EXPECT_VERSIONS {
        let head = request::Parts::scan(request, Limit::DEFAULT.with_bytes(request.len()))
            .expect("request head")
            .expect("complete head");
        assert_eq!(
            matches!(head.admission().expectation(), Decision::Continue),
            expected,
        );
    }
}

#[test]
fn bound_ends_at_head() {
    let request = b"GET / HTTP/1.1\r\nHost: origin.example\r\n\r\nframe";
    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
    let req_end = request.len() - b"frame".len();
    let res_end = response.len() - b"hello".len();
    for (short, expected) in [(0, Some(true)), (1, None)] {
        let limit = Limit::DEFAULT.with_bytes(req_end - short);
        let req = request::Parts::scan(request, limit);
        let res = Decoder::new(Method::Other).scan(response, res_end - short);
        assert_eq!(req.ok().map(|head| head.is_some()), expected);
        assert_eq!(res.ok().map(|head| head.is_some()), expected);
    }
}

#[test]
fn lends_fields() {
    let wire = b"HTTP/1.1 200 Any reason\r\nX-First: one\r\nContent-Length: 0\r\n\r\nnext";
    let mut source = response::State::new(wire.as_slice(), Method::Other, Limit::RESPONSE);
    let mut parser = source.progress();
    let mut fields = Vec::new();
    while let Some(field) = parser.read::<Infallible>().expect("response field") {
        fields.push((field.name(), field.value()));
    }
    let head = parser
        .parts()
        .expect("complete head")
        .admit()
        .expect("framing");
    assert_eq!(head.version(), Version::Eleven);
    assert!(head.status() == Code::OK);
    assert!(matches!(head.body(), ResponseBody::Fixed(0)));
    assert_eq!(&wire[head.wire_len().get() as usize..], b"next");
    assert_eq!(
        fields,
        [
            (b"X-First".as_slice(), b"one".as_slice()),
            (b"Content-Length".as_slice(), b"0".as_slice()),
        ]
    );
}

#[test]
fn shares_framing() {
    let response = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 1\r\n\r\n";
    let decoder = Decoder::new(Method::Other);
    assert!(decoder.scan(response, response.len()).is_err());
    assert!(decoder.collect(response).is_err());
}

#[test]
fn rejects_malformed() {
    let decoder = Decoder::new(Method::Other);
    for bad in [
        b"HTTP/1.1 101 Switching Protocols\r\nX-Probe: safe\0shadow\r\n\r\n".as_slice(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive, bad token\r\n\r\n",
        b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: web socket\r\n\r\n",
    ] {
        assert!(decoder.scan(bad, bad.len()).is_err(), "{bad:?}");
    }

    let obs_text = b"HTTP/1.1 101 opaque\r\nX-Probe: \xff\r\n\r\n";
    assert!(matches!(
        decoder.scan(obs_text, obs_text.len()),
        Ok(Some(_))
    ));
}

#[test]
fn emits_control() {
    let h11 = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nKeep-Alive: timeout=30\r\nKeep-Alive: timeout=5, max=10\r\nKeep-Alive: timeout=invalid, timeout=18446744073709551616\r\n\r\n";
    let max =
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nKeep-Alive: timeout=18446744073709551615\r\n\r\n";
    let h10 = b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n";
    let keep = b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
    let eof = b"HTTP/1.1 200 OK\r\nConnection: keep-alive\r\n\r\n";
    for (wire, reuse, timeout) in [
        (h11.as_slice(), true, Some(5)),
        (max, true, Some(u64::MAX)),
        (h10, false, None),
        (keep, true, None),
        (eof, false, None),
    ] {
        let head = Decoder::new(Method::Other)
            .scan(wire, wire.len())
            .expect("valid response")
            .expect("complete head");
        assert_eq!(head.control.is_reusable(), reuse);
        assert_eq!(head.control.timeout(), timeout);
    }
}

#[test]
fn oversized_fields() {
    for split in 0..=LIMIT {
        let mut request =
            scan::State::new(REQUEST[..split].to_vec(), Limit::DEFAULT.with_bytes(LIMIT));
        let mut response = response::State::new(
            RESPONSE[..split].to_vec(),
            Method::Other,
            Limit::RESPONSE.with_bytes(LIMIT),
        );
        let mut emitted = [0, 0];
        for full in [false, true] {
            if full {
                request.try_extend(&REQUEST[split..]).expect("append");
                response.try_extend(&RESPONSE[split..]).expect("append");
            }
            let mut progress = response.progress();
            for (i, wire) in [REQUEST, RESPONSE].into_iter().enumerate() {
                loop {
                    let next = if i == 0 {
                        request.read::<()>()
                    } else {
                        progress.read::<()>()
                    };
                    match next {
                        Ok(Some(_)) => emitted[i] += 1,
                        Ok(None) if !full => break,
                        Err(ParseError::Boundary(Boundary::TooLarge {
                            actual,
                            limit: LIMIT,
                        })) if full && actual == wire.len() => break,
                        _ => panic!("unexpected head progress for {wire:?} at {split}"),
                    }
                }
            }
            if !full {
                assert!(progress.parts().is_none());
            }
        }
        assert_eq!(emitted, [1, 1]);
    }
}

#[test]
fn ends_head_205() {
    let response = response::State::new(version::HEAD_205, Method::Head, Limit::RESPONSE)
        .scan()
        .expect("valid response head")
        .expect("complete response head")
        .admit()
        .expect("bodyless HEAD response");
    assert!(response.body() == framing::ResponseBody::None);
    assert!(response.control().is_reusable());
}

#[test]
fn connect_ignores_framing() {
    for wire in CONNECT_RESPONSES {
        for split in [10, wire.len() - 6] {
            let mut source =
                response::State::new(wire[..split].to_vec(), Method::Connect, Limit::RESPONSE);
            let parts = source.scan().expect("partial CONNECT head");
            assert!(parts.is_none());
            source
                .try_extend(&wire[split..])
                .expect("append exact suffix");
            let parts = source
                .scan()
                .expect("ignored CONNECT framing")
                .expect("complete head");
            assert_eq!(parts.wire_len().get() as usize, wire.len() - 3);
            assert!(matches!(
                parts.admit(),
                Err(framing::Error::SuccessfulConnectIsTransition)
            ));
            assert!(
                framing::Outcome::admit(
                    Method::Connect,
                    h1::switch::Intent::Connect,
                    parts.status().as_u16(),
                    parts.framing,
                    parts.connection,
                    None,
                ) == Ok(framing::Outcome::Switch(h1::switch::Kind::Connect))
            );
        }
    }
    assert!(
        response::State::new(CONNECT_RESPONSES[1], Method::Other, Limit::RESPONSE)
            .scan()
            .is_err()
    );
}

#[test]
fn rejects_http10_transfer() {
    assert!(matches!(
        response::State::new(version::RESPONSE_TE_10, Method::Other, Limit::RESPONSE).scan(),
        Err(ParseError::Semantic(Semantic::Framing(
            framing::Error::Http10TransferEncoding
        )))
    ));
    assert!(matches!(
        request::Parts::scan(version::REQUEST_TE_10, Limit::DEFAULT,),
        Err(ParseError::Semantic(Semantic::Admission(
            framing::RequestError::Framing(framing::Error::Http10TransferEncoding)
        )))
    ));
}

#[test]
fn splits_request_admission() {
    let host = (b"Host".as_slice(), b"x".as_slice());
    let expect = (b"Expect".as_slice(), b"100-continue".as_slice());
    let length = b"Content-Length".as_slice();
    for (wire, expected, method, body, decision, suffix) in [
        (
            b"GET / HTTP/1.1\r\nHost: x\r\n\r\nframe".as_slice(),
            [host].as_slice(),
            b"GET".as_slice(),
            RequestBody::Empty,
            Decision::None,
            b"frame".as_slice(),
        ),
        (
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\nhello",
            &[host, (length, b"5"), expect],
            b"POST",
            RequestBody::Fixed(NonZero::new(5).expect("nonzero")),
            Decision::Continue,
            b"hello",
        ),
        (
            b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            &[host, (b"Transfer-Encoding", b"chunked")],
            b"POST",
            RequestBody::Chunked,
            Decision::None,
            b"0\r\n\r\n",
        ),
        (
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nExpect: 100-continue\r\n\r\n",
            &[host, (length, b"0"), expect],
            b"POST",
            RequestBody::Empty,
            Decision::None,
            b"",
        ),
        (
            b"POST / HTTP/1.0\r\nHost: x\r\nContent-Length: 1\r\nExpect: 100-continue\r\n\r\na",
            &[host, (length, b"1"), expect],
            b"POST",
            RequestBody::Fixed(NonZero::<usize>::MIN),
            Decision::None,
            b"a",
        ),
    ] {
        let head_len = wire.len() - suffix.len();
        let limit = Limit::DEFAULT.with_bytes(wire.len());
        for split in 0..=wire.len() {
            let mut state = scan::State::new(Vec::with_capacity(wire.len()), limit);
            let mut fields = expected.iter().copied();
            for chunk in [&wire[..split], &wire[split..]] {
                state.try_extend(chunk).expect("append");
                while let Some(field) = state.read::<Infallible>().expect("field") {
                    assert_eq!(
                        Some((field.name(), field.value())),
                        fields.next(),
                        "field at split {split}"
                    );
                }
            }
            let scan::Progress::Complete(head) = state.finish() else {
                panic!("head incomplete at split {split}");
            };
            assert_eq!(fields.next(), None, "missing field at split {split}");
            let head = head.as_ref();
            let admit = head.admission();
            let len = head.wire_len().get() as usize;
            assert_eq!(head.line(), (method, b"/".as_slice()), "split {split}");
            assert_eq!(len, head_len, "split {split}");
            assert_eq!(&head.bytes()[len..], suffix, "split {split}");
            assert_eq!(
                (admit.body(), admit.expectation()),
                (body, decision),
                "split {split}"
            );
        }
    }
}
