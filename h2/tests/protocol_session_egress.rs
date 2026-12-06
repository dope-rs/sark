use crate::common::protocol::Session;
use common::{
    hpack::{Fields, GET},
    protocol::{
        conn::Control,
        session::{Authority, Frame},
    },
};
use sark_h2::conn::event::Event;
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::literal;

use crate::common::headers::{self, entry};

pub mod common;

use o3::buffer::storage;
use std::ops::ControlFlow;

use sark_core::manifold::{client::io, stream::Boundary};
use sark_h2::{
    conn::{Error, machine::streams::Writer},
    frame,
    frame::{
        layout::Header,
        numbers::{ErrorCode, Type},
    },
    stream,
    stream::Id,
};

#[test]
fn reset_removes_stream() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::More, frame::Block::End));
    Session::new(&mut conn).assert_event();
    assert!(
        conn.state()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .is_some()
    );

    Session::new(&mut conn).assert_feed(Control::new(1).try_reset(ErrorCode::Cancel));
    let ev = Session::new(&mut conn)
        .try_event()
        .expect("decode input")
        .expect("scenario emits the expected event");
    let (id, error) = match ev {
        Event::StreamReset {
            stream_id: id,
            error,
            ..
        } => Some((id, error)),
        _ => None,
    }
    .expect("scenario must emit StreamReset");
    assert!((id) == (Id::new(1).expect("fixture domain")));
    assert!((error) == (ErrorCode::Cancel));
    assert!(
        !conn
            .state()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .is_some()
    );
}

#[test]
fn first_local_stream() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("protocol fixture");

    let id = conn
        .egress()
        .request(headers::GET, Boundary::End)
        .expect("protocol scenario precondition");
    assert!((id) == (Id::new(1).expect("fixture domain")));
    let out = conn.protocol().output().0;
    let h = Header::parse(out).expect("protocol scenario precondition");
    assert!((h.kind) == (frame::numbers::Type::Headers));
    assert!((h.stream_id) == (Id::new(1).expect("fixture domain")));
    assert!(
        (conn
            .state()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .map(|(_, value)| value.state()))
            == (Some(stream::State::HalfClosedLocal))
    );
}

#[test]
fn next_local_stream() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("protocol fixture");

    let id1 = conn
        .egress()
        .request([literal!(entry(b":method", b"GET"))], Boundary::End)
        .expect("protocol scenario precondition");
    let id2 = conn
        .egress()
        .request([literal!(entry(b":method", b"GET"))], Boundary::End)
        .expect("protocol scenario precondition");
    assert!((id1) == (Id::new(1).expect("fixture domain")));
    assert!((id2) == (Id::new(3).expect("fixture domain")));
}

#[test]
fn response_emits_headers() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::End, frame::Block::End));
    Session::new(&mut conn).assert_event();
    conn.consume(usize::MAX);

    conn.egress()
        .respond(
            Id::new(1).expect("fixture domain"),
            [literal!(entry(b":status", b"200"))],
            Boundary::End,
        )
        .expect("protocol scenario precondition");
    let out = conn.protocol().output().0;
    let h = Header::parse(out).expect("protocol scenario precondition");
    assert!((h.kind) == (frame::numbers::Type::Headers));
    assert!((h.stream_id) == (Id::new(1).expect("fixture domain")));
    assert!(
        !conn
            .state()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .is_some()
    );
}

#[test]
fn trailers_emit_final() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    Session::new(&mut conn).assert_feed(
        Frame::new(
            1,
            &Fields::new(&GET).try_encode().expect("protocol fixture"),
        )
        .try_headers(Boundary::End, frame::Block::End),
    );
    let event = Session::new(&mut conn).try_event().expect("decode input");
    assert!(event.is_some(), "scenario emits the expected event");
    let Some(Event::Head { stream_id: key, .. }) = event else {
        panic!("expected request headers");
    };
    conn.egress()
        .respond(
            Id::new(1).expect("fixture domain"),
            [literal!(entry(b":status", b"200"))],
            Boundary::More,
        )
        .expect("protocol scenario precondition");
    conn.consume(usize::MAX);

    let mut payload = storage::Shared::try_copy(&[b'x'; 16_384]).expect("response owner");
    assert!(matches!(
        Writer::try_parts(conn.egress(), key, b"head", &mut payload, 0, Boundary::More),
        Ok(ControlFlow::Continue(bytes)) if bytes == 16_384
    ));
    assert_eq!(payload.len(), 16_384);
    assert!(matches!(
        Writer::try_parts(conn.egress(), key, &[], &mut payload, 16_380, Boundary::More),
        Ok(ControlFlow::Continue(bytes)) if bytes == 4
    ));
    assert!(payload.is_empty());
    for expected in [16_380, 4] {
        let mut prefix = [0; 32];
        let write = conn.take_write(&mut prefix).expect("retained DATA");
        let io::Output::Split {
            prefix_len: used,
            body,
        } = write
        else {
            panic!("expected retained DATA");
        };
        assert!(matches!(Header::parse(&prefix[..used]), Ok(head) if head.kind == Type::Data));
        assert_eq!(body.len().get(), expected);
    }

    conn.egress()
        .trail(
            Id::new(1).expect("fixture domain"),
            [literal!(entry(b"grpc-status", b"0"))],
        )
        .expect("protocol scenario precondition");

    let h = Header::parse(conn.protocol().output().0).expect("protocol scenario precondition");
    assert!((h.kind) == (frame::numbers::Type::Headers));
    assert!((h.stream_id) == (Id::new(1).expect("fixture domain")));
    assert!(
        !conn
            .state()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .is_some()
    );
}

#[test]
fn trailers_close_request() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("protocol fixture");

    let id = conn
        .egress()
        .request(
            [
                literal!(entry(b":method", b"POST")),
                literal!(entry(b":scheme", b"http")),
                literal!(entry(b":path", b"/svc/method")),
                literal!(entry(b":authority", b"x")),
            ],
            Boundary::More,
        )
        .expect("protocol scenario precondition");
    conn.consume(usize::MAX);

    conn.egress()
        .trail(id, [literal!(entry(b"x-client-trailer", b"v"))])
        .expect("protocol scenario precondition");

    let h = Header::parse(conn.protocol().output().0).expect("protocol scenario precondition");
    assert!((h.kind) == (frame::numbers::Type::Headers));
    assert!((h.stream_id) == (id));
    assert!(
        (conn
            .state()
            .streams()
            .get(id)
            .map(|(_, value)| value.state()))
            == (Some(stream::State::HalfClosedLocal))
    );
}

#[test]
fn rejects_bad_trailers() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("protocol fixture");
    let id = conn
        .egress()
        .request(
            [
                literal!(entry(b":method", b"POST")),
                literal!(entry(b":scheme", b"http")),
                literal!(entry(b":path", b"/")),
            ],
            Boundary::End,
        )
        .expect("protocol scenario precondition");
    conn.consume(usize::MAX);

    assert!(
        conn.egress()
            .trail(id, [literal!(entry(b"x-trailer", b"v"))])
            == Err(Error::Transition(
                id,
                stream::Error::StreamClosed {
                    state: stream::State::HalfClosedLocal,
                    event: stream::Event::Headers {
                        boundary: Boundary::End,
                    },
                    side: stream::Side::Local,
                },
            ))
    );
    assert!(conn.protocol().output().0.is_empty());
    assert!(
        (conn
            .state()
            .streams()
            .get(id)
            .map(|(_, value)| value.state()))
            == (Some(stream::State::HalfClosedLocal))
    );
}

#[test]
fn rejects_bad_response() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    Session::new(&mut conn).assert_feed(
        Frame::new(
            1,
            &Fields::new(&GET).try_encode().expect("protocol fixture"),
        )
        .try_headers(Boundary::More, frame::Block::End),
    );
    Session::new(&mut conn).assert_event();
    conn.egress()
        .respond(
            Id::new(1).expect("fixture domain"),
            [literal!(entry(b":status", b"200"))],
            Boundary::End,
        )
        .expect("protocol scenario precondition");
    conn.consume(usize::MAX);

    assert!(
        conn.egress().respond(
            Id::new(1).expect("fixture domain"),
            [literal!(entry(b":status", b"204"))],
            Boundary::More,
        ) == Err(Error::Transition(
            Id::new(1).expect("fixture domain"),
            stream::Error::StreamClosed {
                state: stream::State::HalfClosedLocal,
                event: stream::Event::Headers {
                    boundary: Boundary::More,
                },
                side: stream::Side::Local,
            },
        ))
    );
    assert!(conn.protocol().output().0.is_empty());
    assert!(
        (conn
            .state()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .map(|(_, value)| value.state()))
            == (Some(stream::State::HalfClosedLocal))
    );
}
