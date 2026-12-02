use common::{
    hpack::Fields,
    protocol::{
        self, Session,
        rules::{Request, Retained, Settings},
        session::{Frame, Wire},
    },
};
use sark_h2::{conn::event::Event, stream::Id};
pub mod common;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ServerRole,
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
    let mut conn = protocol::try_connection::<ServerRole>().expect("protocol fixture");
    let [method, scheme, path, _] = common::hpack::GET;
    let block = Fields::new(&[method, scheme, path, Entry::new(b":foo", b"bar")])
        .try_encode()
        .expect("protocol fixture");
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::End, Block::End)
        .expect("protocol wire fixture");
    conn.ingress().ingest(&frame).expect("request ingress");
    assert!(conn.ingress().poll_event().is_none());
    assert_eq!(
        Wire::new(conn.output().first())
            .try_reset()
            .expect("protocol wire fixture"),
        Some((Id::new(1).expect("stream"), ErrorCode::ProtocolError)),
    );
}

#[test]
fn rejects_missing_path() {
    let mut conn = protocol::try_connection::<ServerRole>().expect("protocol fixture");
    let [method, scheme, _, authority] = common::hpack::GET;
    let block = Fields::new(&[method, scheme, authority])
        .try_encode()
        .expect("protocol fixture");
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::End, Block::End)
        .expect("protocol wire fixture");
    conn.ingress()
        .ingest(&frame)
        .expect("missing-path HEADERS frame fits ingress");
    let stream = Id::new(1).expect("fixture domain");
    assert!(!conn.status().has_stream(stream));
    assert!(conn.ingress().poll_event().is_none());
    assert_eq!(
        Wire::new(conn.output().first())
            .try_reset()
            .expect("protocol wire fixture"),
        Some((stream, ErrorCode::ProtocolError)),
    );
}

#[test]
fn accepts_request_with_or_without_te_trailers() {
    let valid: &[(&[u8], &[u8])] = &[(b"te", b"trailers,\t, Trailers"), (b"te", b"trailers")];
    let bad_te: &[(&[u8], &[u8])] = &[(b"te", b"gzip")];
    let bad_host: &[(&[u8], &[u8])] = &[(b"host", b"foreign.example")];
    let conflicting_length: &[(&[u8], &[u8])] =
        &[(b"content-length", b"5"), (b"content-length", b"9")];
    for (extra, accepted) in [
        (&[][..], true),
        (valid, true),
        (bad_te, false),
        (bad_host, false),
        (conflicting_length, false),
    ] {
        let mut conn = protocol::try_connection::<ServerRole>().expect("protocol fixture");
        let block = Request::new(extra).try_encode().expect("protocol fixture");
        let frame = Frame::new(1, &block)
            .try_headers(Boundary::End, Block::End)
            .expect("protocol wire fixture");
        conn.ingress().ingest(&frame).expect("request ingress");
        let event = conn.ingress().poll_event();
        let reset = Wire::new(conn.output().first())
            .try_reset()
            .expect("protocol wire fixture");
        if accepted {
            assert!(matches!(event, Some(Event::Head { .. })), "{extra:?}");
            assert_eq!(reset, None);
        } else {
            assert!(event.is_none(), "{extra:?}");
            assert_eq!(reset, Some((Id::FIRST_CLIENT, ErrorCode::ProtocolError)));
            assert!(!conn.status().has_stream(Id::FIRST_CLIENT));
        }
    }
}

#[test]
fn retains_declared_fields() {
    let mut conn = Connection::<ServerRole, Declared>::from_plan(
        Validated::new(Config::default()).expect("default H2 configuration must be valid"),
    )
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
    conn.ingress()
        .ingest(&frame)
        .expect("declared-field HEADERS frame fits ingress");
    let event = conn.ingress().poll_event().expect("Headers event");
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
    let mut conn = Connection::<ServerRole, Declared>::from_plan(
        Validated::new(Config::default()).expect("configuration"),
    )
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
    conn.ingress()
        .ingest(&frame)
        .expect("malformed request rejected");
    assert!(conn.ingress().poll_event().is_none());
    assert_eq!(
        Wire::new(conn.output().first()).try_reset().expect("wire"),
        Some((Id::new(1).expect("stream"), ErrorCode::ProtocolError)),
    );
    drop(conn);

    let mut conn = Connection::<ServerRole, Declared>::from_plan(
        Validated::new(Config {
            local_settings: sark_h2::conn::config::Settings {
                max_header_list_size: Some(64),
                ..sark_h2::conn::config::Settings::DEFAULT
            },
            ..Config::default()
        })
        .expect("tagged capacity"),
    )
    .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    let mut block = vec![0x04, 58, b'/'];
    block.extend_from_slice(&[b'x'; 57]);
    let first = Frame::new(1, &block[..59])
        .try_headers(Boundary::End, Block::More)
        .expect("partial path");
    conn.ingress().ingest(&first).expect("full tagged lease");
    assert!(conn.ingress().poll_event().is_none());
    let last = Frame::new(1, &block[59..])
        .try_continue(Block::End)
        .expect("last path byte");
    let error = conn
        .ingress()
        .ingest(&last)
        .expect_err("tagged capacity failure");
    let sark_h2::conn::Error::Header(sark_http::field::metadata::lower::Error::SinkProgress {
        cause,
        stored,
        remaining,
        input,
    }) = error
    else {
        panic!("tagged storage");
    };
    assert_eq!(stored, [64; 2]);
    assert_eq!(remaining, 1);
    assert_eq!(input, [1, 0, 0]);
    assert_eq!(cause.into_parts(), (std::num::NonZero::<usize>::MIN, 0));
    assert!(conn.ingress().poll_event().is_none());
}

#[test]
fn accepts_header_limit() {
    let max = Request::new(&[]).size();
    let mut conn: Connection<ServerRole> = Settings::limited(max)
        .try_connect()
        .expect("header limit fixture");
    let frame = Frame::new(
        1,
        &Request::new(&[]).try_encode().expect("protocol fixture"),
    )
    .try_headers(Boundary::End, Block::End)
    .expect("protocol wire fixture");
    conn.ingress()
        .ingest(&frame)
        .expect("limit-sized HEADERS frame fits ingress");
    let ev = conn.ingress().poll_event().expect("Headers event");
    assert!(matches!(ev, Event::Head { .. }));
    assert!(
        Wire::new(conn.output().first())
            .try_reset()
            .expect("protocol wire fixture")
            .is_none()
    );
}

#[test]
fn rejects_header_limit() {
    let extra = [(b"x-name".as_slice(), b"retained-after-limit".as_slice())];
    let max = Request::new(&extra).size() - 1;
    let mut conn: Connection<ServerRole> = Settings::limited(max)
        .try_connect()
        .expect("header limit fixture");
    let mut block = Fields::new(&common::hpack::GET)
        .try_encode()
        .expect("request fields");
    block.extend(
        common::hpack::bound::Literal::new(extra[0].0, extra[0].1)
            .try_encode(true)
            .expect("indexed field"),
    );
    let frame = Frame::new(1, &block)
        .try_headers(Boundary::End, Block::End)
        .expect("protocol wire fixture");
    conn.ingress()
        .ingest(&frame)
        .expect("oversized HEADERS frame fits ingress");
    assert!(conn.ingress().poll_event().is_none());
    let rst = Wire::new(conn.output().first())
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
            .has_stream(Id::new(1).expect("fixture domain"))
    );
    conn.transfer().drain(usize::MAX);
    let frame = Frame::new(3, &[0x82, 0x86, 0x84, 0xbe])
        .try_headers(Boundary::End, Block::End)
        .expect("indexed request");
    conn.ingress()
        .ingest(&frame)
        .expect("table stays synchronized");
    let Some(Event::Head { head, .. }) = conn.ingress().poll_event() else {
        panic!("indexed head");
    };
    let (fields, _, _) = head.into_parts();
    assert!(
        fields
            .iter()
            .any(|field| field.name == extra[0].0 && field.value == extra[0].1)
    );
}
