use common::{
    hpack::{self, Fields, bound::Literal},
    protocol::{
        Session,
        rules::{Request, Retained, Settings},
        session::{Frame, Wire},
    },
};
use sark_h2::{
    conn::{Error::Header, event::Event},
    stream::Id,
};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::lower::Error::SinkProgress;
use std::num::NonZero;
pub mod common;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        config::{Config, Validated},
        machine::Connection,
    },
    frame::{Block, numbers::ErrorCode},
};
use sark_http::field::metadata::map::record::Entry;

use crate::common::protocol::rules::Declared;

#[test]
fn rejects_invalid_name() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let [method, scheme, path, _] = hpack::GET;
    let block = Fields::new(&[method, scheme, path, Entry::new(b":foo", b"bar")])
        .try_encode()
        .expect("protocol fixture");
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::End, Block::End)
        .expect("protocol wire fixture");
    let _ = conn.ingress().ingest(&frame).expect("request ingress");
    assert!(conn.next_event().is_none());
    assert_eq!(
        Wire::new(conn.output().0)
            .try_reset()
            .expect("protocol wire fixture"),
        Some((Id::new(1).expect("stream"), ErrorCode::ProtocolError)),
    );
}

#[test]
fn rejects_missing_path() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let [method, scheme, _, host] = hpack::GET;
    let block = Fields::new(&[method, scheme, host])
        .try_encode()
        .expect("protocol fixture");
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::End, Block::End)
        .expect("protocol wire fixture");
    let _ = conn
        .ingress()
        .ingest(&frame)
        .expect("missing-path HEADERS frame fits ingress");
    let stream = Id::new(1).expect("fixture domain");
    assert!(!conn.status().streams().get(stream).is_some());
    assert!(conn.next_event().is_none());
    assert_eq!(
        Wire::new(conn.output().0)
            .try_reset()
            .expect("protocol wire fixture"),
        Some((stream, ErrorCode::ProtocolError)),
    );
}

#[test]
fn request_field_policy() {
    let valid: &[(&[u8], &[u8])] = &[(b"te", b"trailers,\t, Trailers"), (b"te", b"trailers")];
    let bad_te: &[(&[u8], &[u8])] = &[(b"te", b"gzip")];
    let bad_host: &[(&[u8], &[u8])] = &[(b"host", b"foreign.example")];
    let lengths: &[(&[u8], &[u8])] = &[(b"content-length", b"5"), (b"content-length", b"9")];
    for (extra, accepted) in [
        (&[][..], true),
        (valid, true),
        (bad_te, false),
        (bad_host, false),
        (lengths, false),
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
        let block = Request::new(extra).try_encode().expect("protocol fixture");
        let frame = Frame::new(1, &block)
            .try_headers(Boundary::End, Block::End)
            .expect("protocol wire fixture");
        let _ = conn.ingress().ingest(&frame).expect("request ingress");
        let event = Session::new(&mut conn).try_event().expect("decode input");
        let reset = Wire::new(conn.output().0)
            .try_reset()
            .expect("protocol wire fixture");
        if accepted {
            assert!(matches!(event, Some(Event::Head { .. })), "{extra:?}");
            assert_eq!(reset, None);
        } else {
            assert!(event.is_none(), "{extra:?}");
            assert_eq!(reset, Some((Id::FIRST_CLIENT, ErrorCode::ProtocolError)));
            assert!(!conn.status().streams().get(Id::FIRST_CLIENT).is_some());
        }
    }
}

#[test]
fn retains_declared_fields() {
    let mut conn: Connection<Plan, Declared> = Validated::new(Config::default())
        .expect("default H2 configuration must be valid")
        .open()
        .expect("declared-field plan accepts default configuration");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");
    let frame = Frame::new(
        1,
        &Request::new(&[(b"x-ignored", b"discard-me"), (b"x-name", b"alice")])
            .try_encode()
            .expect("protocol fixture"),
    )
    .try_headers(Boundary::End, Block::End)
    .expect("protocol wire fixture");
    let _ = conn
        .ingress()
        .ingest(&frame)
        .expect("declared-field HEADERS frame fits ingress");
    let event = Session::new(&mut conn)
        .try_event()
        .expect("decode input")
        .expect("Headers event");
    if let Event::Head { head, .. } = event {
        let (headers, selected, _) = head.into_parts();
        let selected = selected.into_inner();
        assert_eq!(selected, 14);
        let retained = Retained::new(&headers)
            .try_collect()
            .expect("protocol fixture");
        assert!(retained.iter().any(|(_, value)| *value == b"alice"));
        assert!(!retained.iter().any(|(_, value)| *value == b"discard-me"));
        assert_eq!(
            retained.iter().map(|(_, value)| value.len()).sum::<usize>(),
            selected
        );
    } else {
        assert!(matches!(event, Event::Head { .. }));
    }
}

/// Never-indexed x-name bytes exercise the declared tag's direct writer.
#[test]
fn rejects_tagged_value() {
    let mut conn: Connection<Plan, Declared> = Validated::new(Config::default())
        .expect("configuration")
        .open()
        .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    let block = Fields::new(&[
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"http"),
        Entry::new(b":path", b"/"),
        Entry::new(b":authority", b"x"),
        Entry::new(b"x-name", b"\0"),
    ])
    .encode_never();
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::End, Block::End)
        .expect("HEADERS frame");
    let _ = conn
        .ingress()
        .ingest(&frame)
        .expect("malformed request rejected");
    assert!(conn.next_event().is_none());
    assert_eq!(
        Wire::new(conn.output().0).try_reset().expect("wire"),
        Some((Id::new(1).expect("stream"), ErrorCode::ProtocolError)),
    );
    drop(conn);

    let mut conn: Connection<Plan, Declared> = Validated::new(Config {
        local_settings: {
            use sark_h2::conn::config::Settings;
            Settings {
                max_header_list_size: Some(64),
                ..Settings::DEFAULT
            }
        },
        ..Config::default()
    })
    .expect("tagged capacity")
    .open()
    .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    let mut block = vec![0x04, 58, b'/'];
    block.extend_from_slice(&[b'x'; 57]);
    let first = Frame::new(1, &block[..59])
        .try_headers(Boundary::End, Block::More)
        .expect("partial path");
    let _ = conn.ingress().ingest(&first).expect("full tagged lease");
    assert!(conn.next_event().is_none());
    let last = Frame::new(1, &block[59..])
        .try_continue(Block::End)
        .expect("last path byte");
    let error = conn
        .ingress()
        .ingest(&last)
        .expect_err("tagged capacity failure");
    let Header(SinkProgress {
        cause,
        stored,
        remaining: left,
        input,
    }) = error
    else {
        panic!("tagged storage");
    };
    assert_eq!(stored, [64; 2]);
    assert_eq!(left, 1);
    assert_eq!(input, [1, 0, 0]);
    assert_eq!(cause.into_parts(), (NonZero::<usize>::MIN, 0));
    assert!(conn.next_event().is_none());
}

#[test]
fn accepts_header_limit() {
    let max = Request::new(&[]).size();
    let mut conn: Connection<Plan> = Settings::limited(max)
        .try_connect()
        .expect("header limit fixture");
    let frame = Frame::new(
        1,
        &Request::new(&[]).try_encode().expect("protocol fixture"),
    )
    .try_headers(Boundary::End, Block::End)
    .expect("protocol wire fixture");
    let _ = conn
        .ingress()
        .ingest(&frame)
        .expect("limit-sized HEADERS frame fits ingress");
    let ev = Session::new(&mut conn)
        .try_event()
        .expect("decode input")
        .expect("Headers event");
    assert!(matches!(ev, Event::Head { .. }));
    assert!(
        Wire::new(conn.output().0)
            .try_reset()
            .expect("protocol wire fixture")
            .is_none()
    );
}

#[test]
fn rejects_header_limit() {
    let extra = [(b"x-name".as_slice(), b"retained-after-limit".as_slice())];
    let max = Request::new(&extra).size() - 1;
    let mut conn: Connection<Plan> = Settings::limited(max)
        .try_connect()
        .expect("header limit fixture");
    let mut block = Fields::new(&hpack::GET)
        .try_encode()
        .expect("request fields");
    block.extend(
        Literal::new(extra[0].0, extra[0].1)
            .try_encode(true)
            .expect("indexed field"),
    );
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::End, Block::End)
        .expect("protocol wire fixture");
    let _ = conn
        .ingress()
        .ingest(&frame)
        .expect("oversized HEADERS frame fits ingress");
    assert!(conn.next_event().is_none());
    let rst = Wire::new(conn.output().0)
        .try_reset()
        .expect("protocol wire fixture")
        .expect("RST_STREAM emitted");
    assert!(
        (rst)
            == (
                Id::new(1).expect("fixture domain"),
                ErrorCode::ProtocolError
            )
    );
    assert!(
        !conn
            .status()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .is_some()
    );
    conn.transfer().drain(usize::MAX);
    let frame = Frame::new(3, &[0x82, 0x86, 0x84, 0xbe])
        .try_headers(Boundary::End, Block::End)
        .expect("indexed request");
    let _ = conn
        .ingress()
        .ingest(&frame)
        .expect("table stays synchronized");
    let Some(Event::Head { head, .. }) = Session::new(&mut conn).try_event().expect("decode input")
    else {
        panic!("indexed head");
    };
    let (fields, _, _) = head.into_parts();
    assert!(
        fields
            .iter()
            .any(|field| field.name == extra[0].0 && field.value == extra[0].1)
    );
}
