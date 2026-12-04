pub mod common;

use common::{
    conn::{build::Fields as _, next_event, payload::Write as _},
    field::entry,
    message::{
        Frame as _,
        promise::{Authority, Push as _},
    },
};
use dope_quic::wire::{stream::Id, varint::VarInt};
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        Connection, Error,
        event::{Event, Frame, Phase, Rejection, Role, Site, Violation},
        io::{Receive, Send},
    },
    frame::{TYPE_DATA, TYPE_PUSH_PROMISE},
};
use sark_http::field::{
    literal,
    metadata::{block, block::ContentError},
};

#[test]
fn data_before_fin() {
    let mut conn = Connection::<_, _, block::Plan>::new().expect("server");
    conn.reply()
        .send(Id::ZERO, b"body".to_vec(), Boundary::More)
        .expect("data");
    conn.reply().finish(Id::ZERO).expect("finish");
    let data = conn.events().poll_write().expect("write").expect("data");
    assert_eq!(data.boundary(), Boundary::More);
    assert_eq!(
        data.try_bytes().expect("H3 wire bytes"),
        b"\x00\x04body"
    );
    let end = conn.events().poll_write().expect("write").expect("finish");
    assert_eq!(end.boundary(), Boundary::End);
    assert!(end.try_bytes().expect("H3 wire bytes").is_empty());
    assert!(conn.events().poll_write().expect("drained").is_none());
}

#[test]
fn connect_content() {
    let mut conn = Connection::<_, _, block::Plan>::new().expect("server");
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
        Some(Event::Data { data: Some(data), .. }) if data.len().get() == 6
    ));
}

#[test]
fn method_and_status_body() {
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
        let mut conn = Connection::<_, _, block::Response>::new().expect("client");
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
                        Some(Event::Data { data: Some(data), .. })
                            if (&data).into_iter().flatten().copied().eq(body.iter().copied())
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
fn connect_rejects_promise() {
    let mut conn = Connection::<_, _, block::Response>::new().expect("client");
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
        .try_promise(&Authority.try_block().expect("promised request"))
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
