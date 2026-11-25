pub mod common;

use std::{cell::Cell, mem::MaybeUninit, num::NonZero};

use dope::core::driver::{self, schedule::ready::task::owner, settings};
use dope_test::scope::{Driver, Run};
use o3::mem::slot;

use common::{
    atomic::{Setup, content::Body},
    conn::{build::Fields as _, next_event, payload::Write as _},
    field::entry,
    message::{
        Frame as _,
        promise::{Authority, Push as _},
    },
};
use dope_quic::wire::{stream::Id, varint::VarInt};
use sark_core::manifold::{stream::Boundary, task::response::Destination as _};
use sark_h3::{
    conn::{
        Connection, Error,
        event::{Event, Frame, Phase, Rejection, Role, Site, Violation},
        io::{Receive, Send},
    },
    frame::{Payload, TYPE_DATA, TYPE_PUSH_PROMISE},
    manifold::encoder::{Done, Encoder},
    stream::Target,
};
use sark_http::{
    field::{literal, metadata::block::ContentError},
    payload::{
        fixed,
        response::{
            Body as _, Method,
            dispatch::{self, Transaction as _},
            status::Code,
        },
    },
};

#[test]
fn suppress_content() {
    Driver::new(settings::Config::default()).run(
        (),
        Run::new(|_, mut session| {
            let driver = session.driver();
            let binding = driver::Binding::new(
                driver.driver_ref().timer(), owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let sequence = sark_http::request::Seq::new(binding.sequence());
            for (method, status, kinds) in [
                (Method::Head, Code::OK, 0..5),
                (Method::Other, Code::NO_CONTENT, 0..5),
                (Method::Other, Code::NOT_MODIFIED, 0..5),
                (Method::Other, Code::RESET_CONTENT, 0..5),
                (Method::Other, Code::OK, 5..6),
            ] {
                for kind in kinds {
                    let mut conn = Connection::with_role(Role::Server).expect("server");
                    let calls = Cell::new(0);
                    let encoder = Encoder::new(&mut conn, Target::new(Id::ZERO), method);
                    let result = match kind {
                        0 => encoder.ready(None).fixed(status, (), b"body".to_vec()).map(Done::finish),
                        1 => encoder.ready(None).statics(status, (), fixed::Body::new(b"body")).map(Done::finish),
                        2 => encoder.ready(None).encoded::<true>(status, (), Body(&calls)).map(Done::finish),
                        3 => encoder.ready(None).encoded::<false>(status, (), Body(&calls)).map(Done::finish),
                        _ => {
                            let mut stream = MaybeUninit::uninit();
                            let (result, source) = encoder.consume::<(), _, sark_core::route::Reject>(
                                sequence.try_next().expect("request id"),
                                Ok(dispatch::Stream::new((kind == 4).then_some(Body(&calls))).with_status(status)),
                                slot::Vacant::new(&mut stream),
                            );
                            assert!(source.is_none());
                            result
                        }
                    };
                    result.expect("commit");
                    assert_eq!(calls.get(), 0, "suppressed body is never measured or encoded");
                    let write = conn.events().poll_write().expect("write").expect("headers");
                    assert_eq!(write.boundary(), Boundary::End);
                    let wire = write.into_bytes();
                    let (frame, used) = Payload::parse(&wire, usize::MAX).expect("response frame");
                    assert!(matches!(frame, Payload::Headers(_)));
                    assert_eq!(used, wire.len());
                    assert!(conn.events().poll_write().expect("drained").is_none());
                }
            }
        }),
        drop,
        |result| {
            result.as_ref().map_err(|error| error.cause()).expect("driver retirement");
        },
    );
}

#[test]
fn stream_finish_follows_data() {
    let mut conn = Connection::with_role(Role::Server).expect("server");
    conn.reply()
        .send(Id::ZERO, b"body".to_vec(), Boundary::More)
        .expect("data");
    conn.reply().finish(Id::ZERO).expect("finish");
    let data = conn.events().poll_write().expect("write").expect("data");
    assert_eq!(data.boundary(), Boundary::More);
    assert_eq!(data.into_bytes(), b"\x00\x04body");
    let end = conn.events().poll_write().expect("write").expect("finish");
    assert_eq!(end.boundary(), Boundary::End);
    assert!(end.into_bytes().is_empty());
    assert!(conn.events().poll_write().expect("drained").is_none());
}

#[test]
fn finish_preserves_budget_error() {
    Driver::new(settings::Config::default()).run(
        (),
        Run::new(|_, mut session| {
            let driver = session.driver();
            let binding = driver::Binding::new(
                driver.driver_ref().timer(), owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let sequence = sark_http::request::Seq::new(binding.sequence());
            for method in [Method::Other, Method::Head] {
                let mut conn = Setup::new(8, 2, usize::MAX).try_build().expect("server");
                let encoder = Encoder::new(&mut conn, Target::new(Id::ZERO), method);
                let result = match method {
                    Method::Head => {
                        let mut stream = MaybeUninit::uninit();
                        let (result, source) = encoder.consume::<(), _, sark_core::route::Reject>(
                            sequence.try_next().expect("request id"),
                            Ok(dispatch::Stream::new(Some(b"body"))),
                            slot::Vacant::new(&mut stream),
                        );
                        assert!(source.is_none());
                        result
                    }
                    _ => encoder.ready(None)
                        .statics(Code::OK, (), fixed::Body::new(b"body"))
                        .map(Done::finish),
                };
                assert!(matches!(result, Err(Error::BudgetWire {
                    retained: 0, additional, limit: 2,
                }) if additional > 2));
                assert!(conn.events().poll_write().expect("empty queue").is_none());
            }
        }),
        drop,
        |result| {
            result.as_ref().map_err(|error| error.cause()).expect("driver retirement");
        },
    );
}

#[test]
fn reject_informational() {
    Driver::new(settings::Config::default()).run(
        (),
        Run::new(|_, mut session| {
            let driver = session.driver();
            let binding = driver::Binding::new(
                driver.driver_ref().timer(), owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let sequence = sark_http::request::Seq::new(binding.sequence());
            for kind in 0..5 {
                let mut conn = Connection::with_role(Role::Server).expect("server");
                let calls = Cell::new(0);
                let encoder = Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other);
                let result = match kind {
                    0 => encoder.ready(None).fixed(Code::EARLY_HINTS, (), b"body".to_vec()).map(Done::finish),
                    1 => encoder.ready(None).statics(Code::EARLY_HINTS, (), fixed::Body::new(b"body")).map(Done::finish),
                    2 => encoder.ready(None).encoded::<true>(Code::EARLY_HINTS, (), Body(&calls)).map(Done::finish),
                    3 => encoder.ready(None).encoded::<false>(Code::EARLY_HINTS, (), Body(&calls)).map(Done::finish),
                    _ => {
                        let mut stream = MaybeUninit::uninit();
                        let (result, source) = encoder.consume::<(), _, sark_core::route::Reject>(
                            sequence.try_next().expect("request id"),
                            Ok(dispatch::Stream::new(Some(Body(&calls))).with_status(Code::EARLY_HINTS)),
                            slot::Vacant::new(&mut stream),
                        );
                        assert!(source.is_none());
                        result
                    }
                };
                assert!(matches!(result, Err(Error::Informational(Code::EARLY_HINTS))));
                assert_eq!(calls.get(), 0);
                assert!(conn.events().poll_write().expect("empty").is_none());
            }
        }),
        drop,
        |result| {
            result.as_ref().map_err(|error| error.cause()).expect("driver retirement");
        },
    );
}

#[test]
fn connect_content() {
    for status in [Code::OK, Code::NO_CONTENT, Code::RESET_CONTENT] {
        let mut conn = Connection::with_role(Role::Server).expect("server");
        Receive::new(&mut conn)
            .owned(
                Id::ZERO,
                [
                    literal!(entry(b":method", b"CONNECT")),
                    literal!(entry(b":authority", b"example.test:443")),
                    literal!(entry(b"content-length", b"0")),
                ]
                .try_headers()
                .expect("request"),
                Boundary::More,
            )
            .expect("CONNECT");
        assert!(matches!(
            next_event(&mut conn).expect("request"),
            Some(Event::Headers { .. })
        ));
        Receive::new(&mut conn)
            .owned(
                Id::ZERO,
                b"client".try_frame(TYPE_DATA).expect("tunnel DATA"),
                Boundary::End,
            )
            .expect("CONNECT input is tunnel data before the response");
        assert!(matches!(
            next_event(&mut conn).expect("tunnel input"),
            Some(Event::Data { data, .. }) if data.len() == 6
        ));
        Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Connect)
            .ready(None)
            .fixed(status, (), b"tunnel".to_vec())
            .expect("commit")
            .finish();
        let head = conn.events().poll_write().expect("write").expect("headers");
        assert_eq!(head.boundary(), Boundary::More);
        let data = conn.events().poll_write().expect("write").expect("data");
        assert_eq!(data.boundary(), Boundary::End);
        let wire = data.into_bytes();
        let (data, used) = Payload::parse(&wire, usize::MAX).expect("DATA frame");
        assert!(matches!(data, Payload::Data(bytes) if bytes == b"tunnel"));
        assert_eq!(used, wire.len());
        assert!(conn.events().poll_write().expect("drained").is_none());
    }
}

#[test]
fn received_content_uses_originating_method() {
    for (method, status, length, body, expected) in [
        (&b"HEAD"[..], &b"200"[..], &b"7"[..], &b""[..], None),
        (b"GET", b"304", b"7", b"", None),
        (
            b"GET",
            b"204",
            b"0",
            b"",
            Some(ContentError::ForbiddenLength { length: 0 }),
        ),
        (b"CONNECT", b"200", b"1", b"tunnel", None),
        (b"CONNECT", b"204", b"1", b"tunnel", None),
        (b"CONNECT", b"400", b"1", b"x", None),
        (
            b"CONNECT",
            b"400",
            b"1",
            b"xx",
            Some(ContentError::Exceeded {
                remaining: 1,
                actual: 2,
            }),
        ),
    ] {
        let mut conn = Connection::with_role(Role::Client).expect("client");
        let fields = [
            entry(b":method", method).expect("method"),
            literal!(entry(b":authority", b"example.test:443")),
            literal!(entry(b":scheme", b"https")),
            literal!(entry(b":path", b"/")),
        ];
        let fields = if method == b"CONNECT" {
            &fields[..2]
        } else {
            &fields[..]
        };
        Send::new(&mut conn)
            .headers(Id::ZERO, fields, Boundary::More)
            .expect("originating request");
        let head = [
            entry(b":status", status).expect("status"),
            entry(b"content-length", length).expect("length"),
        ]
        .try_headers()
        .expect("response headers");
        let boundary = if body.is_empty() {
            Boundary::End
        } else {
            Boundary::More
        };
        Receive::new(&mut conn)
            .owned(Id::ZERO, head, boundary)
            .expect("response ingress");
        let event = next_event(&mut conn)
            .expect("response event")
            .expect("response");
        let content = match event {
            Event::Headers { message, .. } => {
                assert_eq!(message.boundary(), boundary);
                if body.is_empty() {
                    None
                } else {
                    Receive::new(&mut conn)
                        .owned(
                            Id::ZERO,
                            body.try_frame(TYPE_DATA).expect("response DATA"),
                            Boundary::End,
                        )
                        .expect("response DATA ingress");
                    next_event(&mut conn).expect("content event")
                }
            }
            event => Some(event),
        };
        match expected {
            Some(error) => assert!(matches!(content,
                Some(Event::Rejected { stream_id, error: Rejection::Content(actual) })
                    if stream_id == Id::ZERO.into() && actual == error
            )),
            None => {
                if body.is_empty() {
                    assert!(content.is_none());
                } else {
                    assert!(matches!(
                        content,
                        Some(Event::Data { data, .. })
                            if data.segments().flatten().copied().eq(body.iter().copied())
                    ));
                }
            }
        }
        assert!(
            next_event(&mut conn)
                .expect("no extra response events")
                .is_none()
        );
    }
}

#[test]
fn connect_rejects_push_promise() {
    let mut conn = Connection::with_role(Role::Client).expect("client");
    Send::new(&mut conn)
        .headers(
            Id::ZERO,
            [
                literal!(entry(b":method", b"CONNECT")),
                literal!(entry(b":authority", b"example.test:443")),
            ],
            Boundary::More,
        )
        .expect("CONNECT request");
    Receive::new(&mut conn)
        .owned(
            Id::ZERO,
            [literal!(entry(b":status", b"200"))]
                .try_headers()
                .expect("response headers"),
            Boundary::More,
        )
        .expect("CONNECT response");
    assert!(matches!(
        next_event(&mut conn).expect("response"),
        Some(Event::Headers { .. })
    ));
    let promise = VarInt::ZERO
        .try_promise(&Authority.try_request().expect("promised request"))
        .expect("PUSH_PROMISE");
    assert_eq!(
        Receive::new(&mut conn).owned(Id::ZERO, promise, Boundary::More),
        Err(Error::FrameUnexpected(Violation::Receive(Frame {
            stream_id: 0,
            kind: TYPE_PUSH_PROMISE.get(),
            role: Role::Client,
            site: Site::Request(Phase::Headers),
        }))),
    );
}
