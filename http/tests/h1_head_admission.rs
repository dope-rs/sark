pub mod common;

use common::{
    framing::{EXPECT_VERSIONS, NO_AUTHORITY},
    head::budget::{LIMIT, REQUEST, RESPONSE},
    wire::version,
};
use sark_http::{
    h1::{
        self,
        codec::decode::response::Decoder,
        field::expect::Decision,
        framing::{self, ResponseBody},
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

#[test]
fn authority() {
    let cause = ParseError::Semantic(Semantic::Admission(framing::RequestError::Authority(
        target::Error::EmptyAuthority,
    )));
    for wire in [
        NO_AUTHORITY,
        b"GET http:///path HTTP/1.1\r\nHost: example.com\r\n\r\n",
    ] {
        assert!(matches!(request::Parts::scan(wire, Limit::DEFAULT), Err(error) if error == cause));
    }
    let mut state = scan::State::new(NO_AUTHORITY, Limit::DEFAULT);
    let error = loop {
        match state.read::<core::convert::Infallible>() {
            Ok(Some(_)) => {}
            Ok(None) => panic!("authority is required"),
            Err(error) => break error,
        }
    };
    assert_eq!(error, cause);
    assert!(core::ptr::eq(state.as_ref(), NO_AUTHORITY));
    let target = target::Target::parse(b"GET", b"/").expect("target");
    let admit = request::Fields::default()
        .admit_target(target, Version::Ten, target::Policy::AllowEmpty)
        .expect("optional authority");
    assert!(matches!(admit.authority(), target::Source::Empty));
}

#[test]
fn head_lends_fields() {
    let wire = b"GET /socket HTTP/1.1\r\nHost: origin.example\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nContent-Length: 0\r\n\r\nframe";
    let mut parser = scan::State::new(wire.as_slice(), Limit::DEFAULT.with_bytes(wire.len()));
    let mut fields = Vec::new();
    while let Some(field) = parser
        .read_borrowed::<core::convert::Infallible>()
        .expect("request field")
    {
        fields.push((field.name(), field.value()));
    }
    let scan::Progress::Complete(head) = parser.finish() else {
        panic!("complete request must parse");
    };
    let (method, target) = head.line();
    assert_eq!(method, b"GET");
    assert_eq!(target, b"/socket");
    assert_eq!(head.version(), Version::Eleven);
    assert!(head.admission().body() == h1::framing::RequestBody::Empty);
    assert!(head.connection().is_upgrade());
    assert_eq!(&wire[head.wire_len().get() as usize..], b"frame");
    assert_eq!(target.as_ptr(), wire[4..].as_ptr());
    assert_eq!(
        fields,
        [
            (b"Host".as_slice(), b"origin.example".as_slice()),
            (b"Connection".as_slice(), b"Upgrade".as_slice()),
            (b"Upgrade".as_slice(), b"websocket".as_slice()),
            (b"Content-Length".as_slice(), b"0".as_slice()),
        ]
    );
}

#[test]
fn bad_head_is_rejected() {
    for request in [
        b"GET / HTTP/1.1\r\nConnection: Upgrade\r\n\r\n".as_slice(),
        b"GET / HTTP/1.1\r\nHost: one\r\nHost: two\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: x\r\nX-Bad: safe\0shadow\r\n\r\n",
    ] {
        assert!(request::Parts::scan(request, Limit::DEFAULT.with_bytes(request.len())).is_err());
    }
}

#[test]
fn partial_is_incomplete() {
    let request = b"GET / HTTP/1.1\r\nHost: x\r\n";
    assert!(matches!(
        request::Parts::scan(request, Limit::DEFAULT.with_bytes(request.len())),
        Ok(None)
    ));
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
    let head_len = (request
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|offset| offset + 4))
    .expect("request fixture must contain a complete head");

    assert!(matches!(
        request::Parts::scan(request, Limit::DEFAULT.with_bytes(head_len)),
        Ok(Some(_))
    ));
    assert!(request::Parts::scan(request, Limit::DEFAULT.with_bytes(head_len - 1)).is_err());
}

#[test]
fn lends_fields() {
    let wire = b"HTTP/1.1 200 Any reason\r\nX-First: one\r\nContent-Length: 0\r\n\r\nnext";
    let mut source = response::State::new(wire.as_slice(), Method::Other, Limit::RESPONSE);
    let mut parser = source.progress();
    let mut fields = Vec::new();
    while let Some(field) = parser
        .read::<core::convert::Infallible>()
        .expect("response field")
    {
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

    assert!(
        Decoder::new(Method::Other)
            .scan(response, response.len())
            .is_err()
    );
    assert!(Decoder::new(Method::Other).collect(response).is_err());
}

#[test]
fn rejects_malformed() {
    let nul = b"HTTP/1.1 101 Switching Protocols\r\nX-Probe: safe\0shadow\r\n\r\n";
    assert!(Decoder::new(Method::Other).scan(nul, nul.len()).is_err());

    let obs_text = b"HTTP/1.1 101 opaque\r\nX-Probe: \xff\r\n\r\n";
    assert!(matches!(
        Decoder::new(Method::Other).scan(obs_text, obs_text.len()),
        Ok(Some(_))
    ));
}

#[test]
fn emits_control() {
    let h11 = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nKeep-Alive: timeout=30\r\nKeep-Alive: timeout=5, max=10\r\nKeep-Alive: timeout=invalid, timeout=18446744073709551616\r\n\r\n";
    {
        let head = (Decoder::new(Method::Other).scan(h11, h11.len()))
            .expect("response must decode")
            .expect("test input must contain a complete head");
        assert!(head.control.is_reusable());
        assert_eq!(head.control.timeout(), Some(5));
    };

    let max =
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nKeep-Alive: timeout=18446744073709551615\r\n\r\n";
    {
        let head = (Decoder::new(Method::Other).scan(max, max.len()))
            .expect("response must decode")
            .expect("test input must contain a complete head");
        assert_eq!(head.control.timeout(), Some(u64::MAX));
    };

    let h10 = b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n";
    {
        let head = (Decoder::new(Method::Other).scan(h10, h10.len()))
            .expect("response must decode")
            .expect("test input must contain a complete head");
        assert!(!head.control.is_reusable());
    };

    let keep = b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
    {
        let head = (Decoder::new(Method::Other).scan(keep, keep.len()))
            .expect("response must decode")
            .expect("test input must contain a complete head");
        assert!(head.control.is_reusable());
    };

    let eof = b"HTTP/1.1 200 OK\r\nConnection: keep-alive\r\n\r\n";
    {
        let head = (Decoder::new(Method::Other).scan(eof, eof.len()))
            .expect("response must decode")
            .expect("test input must contain a complete head");
        assert!(!head.control.is_reusable());
    };
}

#[test]
fn rejects_bad_connection() {
    let bad = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive, bad token\r\n\r\n";
    assert!(Decoder::new(Method::Other).scan(bad, bad.len()).is_err());
}

#[test]
fn rejects_bad_upgrade() {
    let bad =
        b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: web socket\r\n\r\n";
    assert!(Decoder::new(Method::Other).scan(bad, bad.len()).is_err());
}

#[test]
fn bounds_head() {
    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
    let head_len = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|offset| offset + 4)
        .expect("complete response head");

    assert!(matches!(
        Decoder::new(Method::Other).scan(response, head_len),
        Ok(Some(_))
    ));
    assert!(
        Decoder::new(Method::Other)
            .scan(response, head_len - 1)
            .is_err()
    );
}

#[test]
fn request_bounds() {
    for split in 0..=LIMIT {
        let mut state =
            scan::State::new(REQUEST[..split].to_vec(), Limit::DEFAULT.with_bytes(LIMIT));
        let mut emitted = 0;
        while state.read::<()>().expect("prefix").is_some() {
            emitted += 1;
        }
        state.try_extend(&REQUEST[split..]).expect("append");
        let error = loop {
            match state.read::<()>() {
                Ok(Some(_)) => emitted += 1,
                Ok(None) => panic!("head exceeds bound"),
                Err(error) => break error,
            }
        };
        assert!(matches!(error,
            ParseError::Boundary(Boundary::TooLarge { actual, limit })
                if actual == REQUEST.len() && limit == LIMIT));
        assert_eq!(emitted, 1);
    }
}

#[test]
fn response_bounds() {
    for split in 0..=LIMIT {
        let mut source = response::State::new(
            RESPONSE[..split].to_vec(),
            Method::Other,
            Limit::RESPONSE.with_bytes(LIMIT),
        );
        let mut emitted = 0;
        {
            let mut progress = source.progress();
            while progress.read::<()>().expect("prefix").is_some() {
                emitted += 1;
            }
            assert!(progress.parts().is_none());
        }
        source.try_extend(&RESPONSE[split..]).expect("append");
        let mut progress = source.progress();
        let error = loop {
            match progress.read::<()>() {
                Ok(Some(_)) => emitted += 1,
                Ok(None) => panic!("head exceeds bound"),
                Err(error) => break error,
            }
        };
        assert!(matches!(error,
            ParseError::Boundary(Boundary::TooLarge { actual, limit })
                if actual == RESPONSE.len() && limit == LIMIT));
        assert_eq!(emitted, 1);
    }
}

#[test]
fn ends_head_205() {
    let response = response::Parts::scan(version::HEAD_205, Method::Head, Limit::RESPONSE)
        .expect("valid response head")
        .expect("complete response head")
        .admit()
        .expect("bodyless HEAD response");
    assert!(response.body() == framing::ResponseBody::None);
    assert!(response.control().is_reusable());
}

#[test]
fn connect_ignores_framing_before_admission() {
    for wire in common::head::CONNECT_RESPONSES {
        for split in [10, wire.len() - 6] {
            let mut source =
                response::State::new(wire[..split].to_vec(), Method::Connect, Limit::RESPONSE);
            let parts = source.progress().scan().expect("partial CONNECT head");
            assert!(parts.is_none());
            source
                .try_extend(&wire[split..])
                .expect("append exact suffix");
            let parts = source
                .progress()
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
        response::Parts::scan(
            common::head::CONNECT_RESPONSES[1],
            Method::Other,
            Limit::RESPONSE
        )
        .is_err()
    );
}

#[test]
fn rejects_http10_transfer() {
    assert!(matches!(
        response::Parts::scan(version::RESPONSE_TE_10, Method::Other, Limit::RESPONSE),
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
