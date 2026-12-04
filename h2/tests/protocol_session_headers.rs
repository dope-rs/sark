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
use std::ptr;
pub mod common;

use sark_core::manifold::{
    client::event::{self, Classify as _},
    stream::Boundary,
};
use sark_h2::{
    ClientRole, ServerRole,
    conn::{
        Error, Protocol,
        config::{Config, Settings},
        machine::Connection,
    },
    frame,
    frame::{Ack, numbers::ErrorCode},
    stream,
    stream::Id,
};
use sark_http::{field::metadata::map::record::Entry, request};

#[test]
fn rejects_unpromised() {
    for limit in [None, Some(0)] {
        for chain in [frame::Block::End, frame::Block::More] {
            let mut conn = Connection::<ClientRole>::with_config(Config {
                local_settings: Settings {
                    max_concurrent_streams: limit,
                    ..Settings::DEFAULT
                },
                ..Config::default()
            })
            .expect("client fixture");
            Session::new(&mut conn).try_prime().expect("primed client");
            let error = conn
                .ingress()
                .ingest(
                    &Frame::new(2, OK_RESPONSE)
                        .try_headers(Boundary::End, chain)
                        .expect("response headers"),
                )
                .err()
                .expect("response requires an admitted stream");
            assert_eq!(error, Error::Protocol(Protocol::Idle(Id::FIRST_SERVER)));
            assert_eq!(error.kind(), event::Error::Protocol);
            assert_eq!(error.code(), ErrorCode::ProtocolError);
            assert!(!error.is_pressure());
            assert_eq!(conn.status().streams().active_len(), 0);
            assert!(conn.next().is_none());
        }
    }
}

#[test]
fn accepts_promised() {
    for chain in [frame::Block::End, frame::Block::More] {
        let mut conn = Session::<ClientRole, Authority>::try_connect().expect("primed client");
        Session::new(&mut conn).try_start().expect("local request");
        let block = Fields::new(&GET).try_encode().expect("promised request");
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, &block)
                    .try_push(2, frame::Block::End)
                    .expect("push promise"),
            )
            .expect("admitted promise");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::PushPromise { .. })
        ));
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(2, OK_RESPONSE)
                    .try_headers(Boundary::End, chain)
                    .expect("promised response"),
            )
            .expect("admitted response");
        if matches!(chain, frame::Block::More) {
            let _ = conn
                .ingress()
                .ingest(
                    &Frame::new(2, &[])
                        .try_continue(frame::Block::End)
                        .expect("response continuation"),
                )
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
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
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
fn headers_open_stream() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::More, frame::Block::End)
        .expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(&frame)
        .expect("protocol scenario precondition");

    let ev = Session::new(&mut conn)
        .try_event()
        .expect("decode input")
        .expect("scenario emits the expected event");
    let (id, headers, end) = match ev {
        Event::Head {
            stream_id: id,
            head,
            boundary,
            ..
        } => Some((id, head.into_parts().0, boundary)),
        _ => None,
    }
    .expect("scenario must emit Headers");
    assert!((id) == (Id::new(1).expect("fixture domain")));
    assert!(matches!(end, Boundary::More));
    assert!(headers.iter().any(|h| h.name == b":method"));
    assert!(
        (conn
            .status()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .map(|(_, value)| value.state()))
            == (Some(stream::State::Open))
    );
}

#[test]
fn headers_close_remote() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::End, frame::Block::End)
        .expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(&frame)
        .expect("protocol scenario precondition");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some(),
        "scenario emits the expected event"
    );
    assert!(
        (conn
            .status()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .map(|(_, value)| value.state()))
            == (Some(stream::State::HalfClosedRemote))
    );
}

#[test]
fn continuation_assembles() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");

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

    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, split_a)
                .try_headers(Boundary::More, frame::Block::More)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(conn.next().is_none());
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, split_b)
                .try_continue(frame::Block::More)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(conn.next().is_none());
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, split_c)
                .try_continue(frame::Block::End)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    let mut ev = Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("headers");
    let (id, head, end) = match unsafe { ev.get_mut() } {
        Event::Head {
            stream_id: sid,
            head,
            boundary,
        } => (*sid, unsafe { ptr::read(head) }, *boundary),
        _ => panic!("expected headers"),
    };
    unsafe { ev.finish::<false>(matches!(end, Boundary::End).then_some(id)) };
    assert_eq!(id, Id::FIRST_CLIENT);
    assert!(head.fields().iter().any(|field| field.name == b":method"));
    let bytes = head.fields().as_bytes().as_ptr();
    let (mut path, mut path_len, mut pseudo, mut host) = (None, None, None, None);
    for (field, range) in head.fields().ranges() {
        match field.name {
            b":path" => {
                path_len = Some(
                    field
                        .value
                        .iter()
                        .position(|byte| *byte == b'?')
                        .unwrap_or(field.value.len()),
                );
                path = Some(range);
            }
            b":authority" => pseudo = Some(range),
            b"host" => host = Some(range),
            _ => {}
        }
    }
    // SAFETY: the original native RetainRaw head owns every range and its completed admission.
    let bound = unsafe { request::raw::Bind::try_bind(head, path, path_len, pseudo, host) }
        .expect("bound native head");
    let (owner, layout) = bound.into_parts();
    assert_eq!(owner.as_bytes().as_ptr(), bytes);
    let layout = layout.require().expect("authority");
    let bytes = owner.as_bytes();
    assert_eq!(layout.target().get(bytes), Some(b"/asset?x=1".as_slice()));
    assert_eq!(layout.authority_in(bytes), Some(b"example.test".as_slice()));
    assert_eq!(layout.route_path(bytes), Some(b"/asset".as_slice()));
    let route = layout.route().expect("route");
    assert_eq!(
        bytes.get(route.end() + 1..layout.target().end()),
        Some(b"x=1".as_slice())
    );
}

#[test]
fn fused_owners_match() {
    let block = Fields::new(&[
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"https"),
        Entry::new(b":path", b"/segmented/cursor"),
        Entry::new(
            b"x-segmented",
            b"a-value-crossing-many-continuation-and-owner-boundaries",
        ),
    ])
    .try_encode()
    .expect("protocol fixture");
    let chunks: Vec<_> = block.chunks(3).collect();
    let mut frames = Vec::with_capacity(chunks.len());
    let chain = if chunks.len() == 1 {
        frame::Block::End
    } else {
        frame::Block::More
    };
    frames.push(
        Frame::new(1, chunks[0])
            .try_headers(Boundary::End, chain)
            .expect("protocol fixture"),
    );
    for (index, chunk) in chunks[1..].iter().enumerate() {
        let chain = if index + 2 == chunks.len() {
            frame::Block::End
        } else {
            frame::Block::More
        };
        frames.push(
            Frame::new(1, chunk)
                .try_continue(chain)
                .expect("protocol fixture"),
        );
    }

    let decode = |fused: bool| {
        let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
        if fused {
            let mut wire = Vec::new();
            for frame in &frames {
                wire.extend_from_slice(frame);
            }
            let _ = conn
                .ingress()
                .ingest(&wire)
                .expect("protocol scenario precondition");
        } else {
            for frame in &frames {
                let _ = conn
                    .ingress()
                    .ingest(frame)
                    .expect("protocol scenario precondition");
            }
        }
        let headers = match Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .expect("segmented header block must complete as Headers")
        {
            Event::Head { head, .. } => Some(head.into_parts().0),
            _ => None,
        }
        .expect("segmented header block must complete as Headers");
        headers
            .iter()
            .map(|field| (field.name.to_vec(), field.value.to_vec()))
            .collect::<Vec<_>>()
    };

    let split = decode(false);
    let fused = decode(true);
    assert_eq!(fused, split);
    assert!(fused.iter().any(|(name, value)| {
        name == b"x-segmented"
            && value == b"a-value-crossing-many-continuation-and-owner-boundaries"
    }));
}

#[test]
fn all_hpack_splits() {
    let block = Fields::new(&[
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"https"),
        Entry::new(b":path", b"/fragmented"),
        Entry::new(b"x-streaming", b"abcdefghijklmnopqrstuvwxyz"),
    ])
    .try_encode()
    .expect("protocol fixture");

    for split in 0..=block.len() {
        let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, &block[..split])
                    .try_headers(Boundary::More, frame::Block::More)
                    .expect("protocol fixture"),
            )
            .expect("protocol scenario precondition");
        assert!(conn.next().is_none());
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, &block[split..])
                    .try_continue(frame::Block::End)
                    .expect("protocol fixture"),
            )
            .expect("protocol scenario precondition");
        let headers = match Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .expect("each HPACK boundary must emit Headers")
        {
            Event::Head { head, .. } => Some(head.into_parts().0),
            _ => None,
        }
        .expect("each HPACK boundary must emit Headers");
        assert!(headers.iter().any(|field| {
            field.name == b"x-streaming" && field.value == b"abcdefghijklmnopqrstuvwxyz"
        }));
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
        .try_headers(Boundary::More, frame::Block::End)
        .expect("protocol fixture");

    for split in 0..=frame.len() {
        let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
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
fn rejects_foreign_frame() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block[..1])
                .try_headers(Boundary::More, frame::Block::More)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(matches!(
        conn.ingress().ingest(
            &Controls::new(Ack::Required)
                .try_ping([0u8; 8])
                .expect("ping fixture")
        ),
        Err(Error::Continuation(Continuation::Type(6)))
    ));
}

#[test]
fn rejects_interleaved_data() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block[..1])
                .try_headers(Boundary::More, frame::Block::More)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(matches!(
        conn.ingress().ingest(
            &Frame::new(1, b"x")
                .try_data(Boundary::More)
                .expect("protocol fixture")
        ),
        Err(Error::Continuation(Continuation::Type(0)))
    ));
}

#[test]
fn rejects_wrong_stream() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block[..1])
                .try_headers(Boundary::More, frame::Block::More)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(matches!(
        conn.ingress()
            .ingest(&Frame::new(3, &block[1..]).try_continue(frame::Block::End).expect("protocol fixture")),
        Err(Error::Continuation(Continuation::Stream {
            expected,
            actual,
        })) if expected == Id::new(1).expect("fixture domain") && actual == Id::new(3).expect("fixture domain")
    ));
}
