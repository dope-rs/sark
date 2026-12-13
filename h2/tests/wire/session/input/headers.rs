use crate::common;
use common::{
    headers::Authority,
    hpack::{Fields, GET},
    protocol::{
        Session,
        conn::Controls,
        session::{Frame, OK_RESPONSE},
    },
};
use sark_h2::conn::{Continuation, event::Event};

use sark_core::manifold::{
    client::event::{self, Classify as _},
    stream::Boundary,
};
use sark_core::{
    http::field::metadata::{
        block::{Plan, Response},
        map::record::Entry,
    },
    request,
};
use sark_h2::{
    conn::{
        Error, Protocol,
        config::{Config, Settings},
        machine::Connection,
    },
    frame,
    frame::{Ack, Block, layout::Headers, numbers::ErrorCode, payload},
    stream,
    stream::Id,
};

#[test]
fn rejects_unpromised() {
    for limit in [None, Some(0)] {
        for chain in [Block::End, Block::More] {
            let mut conn = Connection::<Response>::with_config(Config {
                local_settings: Settings {
                    max_concurrent_streams: limit,
                    ..Settings::DEFAULT
                },
                ..Config::default()
            })
            .expect("client fixture");
            Session::new(&mut conn).try_prime().expect("primed client");
            let Err(error) = conn.ingress().ingest(
                &Frame::new(2, OK_RESPONSE)
                    .try_headers(Boundary::End, chain)
                    .expect("response headers"),
            ) else {
                panic!("response requires an admitted stream")
            };
            assert_eq!(error, Error::Protocol(Protocol::Idle(Id::FIRST_SERVER)));
            assert_eq!(error.kind(), event::Error::Protocol);
            assert_eq!(error.code(), ErrorCode::ProtocolError);
            assert!(!error.is_pressure());
            assert_eq!(conn.state().streams().active_len(), 0);
            assert!(conn.next_event().is_none());
        }
    }
}

#[test]
fn accepts_promised() {
    for chain in [Block::End, Block::More] {
        let mut conn = Session::<Response, Authority>::try_connect().expect("primed client");
        Session::new(&mut conn).try_start().expect("local request");
        let block = Fields::new(&GET).try_encode().expect("promised request");
        Session::new(&mut conn)
            .try_feed(Frame::new(1, &block).try_push(2, Block::End))
            .expect("admitted promise");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::PushPromise { .. })
        ));
        Session::new(&mut conn)
            .try_feed(Frame::new(2, OK_RESPONSE).try_headers(Boundary::End, chain))
            .expect("admitted response");
        if matches!(chain, Block::More) {
            Session::new(&mut conn)
                .try_feed(Frame::new(2, &[]).try_continue(Block::End))
                .expect("completed response");
        }
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Head {
                stream_id: sid,
                boundary: Boundary::End,
                ..
            }) if sid.id() == Id::FIRST_SERVER
        ));
    }
}

#[test]
fn headers_self_dependency() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    assert_eq!(
        conn.ingress()
            .ingest(common::protocol::session::SELF_DEPENDENT_HEADERS),
        Err(Error::ParseError(frame::numbers::ParseError::Dependency {
            stream: Id::FIRST_CLIENT,
            dependency: Id::FIRST_CLIENT,
        }))
    );
}

#[test]
fn header_boundary() {
    let block = Fields::new(&GET).try_encode().expect("request");
    for (boundary, state) in [
        (Boundary::More, stream::State::Open),
        (Boundary::End, stream::State::HalfClosedRemote),
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("server");
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, &block).try_headers(boundary, Block::End));
        let Some(Event::Head {
            stream_id: id,
            head,
            boundary: end,
            ..
        }) = Session::new(&mut conn).try_event().expect("request")
        else {
            panic!("headers")
        };
        assert_eq!(id, Id::FIRST_CLIENT);
        assert_eq!(end, boundary);
        assert!(head.fields().iter().any(|h| h.name == b":method"));
        assert_eq!(
            conn.state()
                .streams()
                .get(Id::FIRST_CLIENT)
                .expect("stream")
                .1
                .state(),
            state
        );
    }
}

#[test]
fn continuation_assembles() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    let fields = [
        GET[0],
        GET[1],
        Entry::new(b":path", b"/asset?x=1"),
        Entry::new(b":authority", b"example.test"),
        Entry::new(b"host", b"example.test"),
    ];
    let block = Fields::new(&fields).try_encode().expect("protocol fixture");
    let split_a = &block[..2];
    let split_b = &block[2..4];
    let split_c = &block[4..];

    Session::new(&mut conn)
        .assert_feed(Frame::new(1, split_a).try_headers(Boundary::More, Block::More));
    assert!(conn.next_event().is_none());
    Session::new(&mut conn).assert_feed(Frame::new(1, split_b).try_continue(Block::More));
    assert!(conn.next_event().is_none());
    Session::new(&mut conn).assert_feed(Frame::new(1, split_c).try_continue(Block::End));
    let Some(Event::Head {
        stream_id: id,
        head,
        ..
    }) = Session::new(&mut conn).try_event().expect("decode input")
    else {
        panic!("expected headers")
    };
    assert_eq!(id, Id::FIRST_CLIENT);
    assert!(head.fields().iter().any(|field| field.name == b":method"));
    let bytes = head.fields().as_bytes().as_ptr();
    let bound = request::Bound::try_from(head).expect("bound native head");
    let (owner, layout) = bound.into_parts();
    assert_eq!(owner.as_bytes().as_ptr(), bytes);
    let layout = layout.require().expect("authority");
    let bytes = owner.as_bytes();
    assert_eq!(layout.target().get(bytes), Some(b"/asset?x=1".as_slice()));
    assert_eq!(
        layout.authority().expect("authority").get(bytes),
        Some(b"example.test".as_slice())
    );
    assert_eq!(layout.route_path(bytes), Some(b"/asset".as_slice()));
    let route = layout.route().expect("route");
    assert_eq!(
        bytes.get(route.end() + 1..layout.target().end()),
        Some(b"x=1".as_slice())
    );
}

#[test]
fn fused_owners_match() {
    let fields = [
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"https"),
        Entry::new(b":path", b"/segmented/cursor"),
        Entry::new(
            b"x-segmented",
            b"a-value-crossing-many-continuation-and-owner-boundaries",
        ),
    ];
    let block = Fields::new(&fields).try_encode().expect("request");
    let mut chunks = block.chunks(3);
    let mut wire = Vec::with_capacity(block.len() + chunks.len() * frame::HEADER_LEN);
    Headers::new(
        Id::FIRST_CLIENT,
        Boundary::End,
        Block::More,
        None,
        chunks.next().expect("first"),
    )
    .expect("headers")
    .encode(&mut wire)
    .expect("wire");
    let first = wire.len();
    while let Some(bytes) = chunks.next() {
        let end = if chunks.len() == 0 {
            Block::End
        } else {
            Block::More
        };
        payload::Continuation::new(Id::FIRST_CLIENT, end, bytes)
            .expect("continuation")
            .encode(&mut wire)
            .expect("wire");
    }

    for width in [wire.len(), first, first + 1] {
        let mut conn = Session::<Plan>::try_connect().expect("server");
        for bytes in wire.chunks(width) {
            let _ = conn.ingress().ingest(bytes).expect("fragment");
        }
        let Some(Event::Head { head, .. }) = Session::new(&mut conn).try_event().expect("request")
        else {
            panic!("headers")
        };
        assert!(head.fields().iter().eq(fields));
    }
}

#[test]
fn all_hpack_splits() {
    let fields = [
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"https"),
        Entry::new(b":path", b"/fragmented"),
        Entry::new(b"x-streaming", b"abcdefghijklmnopqrstuvwxyz"),
    ];
    let block = Fields::new(&fields).try_encode().expect("request");
    for split in 0..=block.len() {
        let mut conn = Session::<Plan>::try_connect().expect("server");
        let (start, end) = block.split_at(split);
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, start).try_headers(Boundary::More, Block::More));
        assert!(conn.next_event().is_none());
        Session::new(&mut conn).assert_feed(Frame::new(1, end).try_continue(Block::End));
        let Some(Event::Head { head, .. }) = Session::new(&mut conn).try_event().expect("request")
        else {
            panic!("headers")
        };
        assert!(head.fields().iter().eq(fields));
    }
}

#[test]
fn all_receive_splits() {
    let block = Fields::new(&[
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"https"),
        Entry::new(b":path", b"/owners"),
    ])
    .try_encode()
    .expect("protocol fixture");
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::More, Block::End)
        .expect("protocol fixture");

    for split in 0..=frame.len() {
        let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
        let _ = conn
            .ingress()
            .ingest(&frame[..split])
            .expect("protocol scenario precondition");
        let _ = conn
            .ingress()
            .ingest(&frame[split..])
            .expect("protocol scenario precondition");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Head { .. })
        ));
    }
}

#[test]
fn continuation_errors() {
    let block = Fields::new(&GET).try_encode().expect("request");
    let first = Frame::new(1, &block[..1])
        .try_headers(Boundary::More, Block::More)
        .expect("headers");
    for (wire, error) in [
        (
            Controls::new(Ack::Required).try_ping([0; 8]).expect("ping"),
            Continuation::Type(6),
        ),
        (
            Frame::new(1, b"x").try_data(Boundary::More).expect("data"),
            Continuation::Type(0),
        ),
        (
            Frame::new(3, &block[1..])
                .try_continue(Block::End)
                .expect("continuation"),
            Continuation::Stream {
                expected: Id::FIRST_CLIENT,
                actual: Id::new(3).expect("stream"),
            },
        ),
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("server");
        let _ = conn.ingress().ingest(&first).expect("partial headers");
        let mut rest = wire.as_slice();
        if matches!(error, Continuation::Stream { .. }) {
            let (part, last) = rest.split_at(rest.len() - 1);
            let _ = conn
                .ingress()
                .ingest(part)
                .expect("incomplete continuation");
            rest = last;
        }
        assert_eq!(conn.ingress().ingest(rest), Err(Error::Continuation(error)));
    }
}
