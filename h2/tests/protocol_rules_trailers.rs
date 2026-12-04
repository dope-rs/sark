use common::{
    hpack::Fields,
    protocol::{
        Session,
        rules::{Request, Settings},
        session::{self, Frame, Wire},
    },
};
use sark_h2::{
    ServerRole,
    conn::{config, event::Event, machine::Connection},
    frame::payload::Continuation,
    stream::Id,
};
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{frame, frame::numbers::ErrorCode};
use sark_http::field::metadata::{map::record::Entry, section::rules};

#[test]
fn accepts_trailers() {
    for len in [991, 992] {
        let plan = config::Validated::new(config::Config {
            local_settings: config::Settings {
                max_header_list_size: Some(1024),
                ..config::Settings::DEFAULT
            },
            ..config::Config::default()
        })
        .expect("header limits");
        let mut conn: Connection<ServerRole, rules::RetainRaw<26>> =
            plan.open().expect("prefixed header storage");
        Session::new(&mut conn).try_prime().expect("preface");
        let initial = Request::new(&[]).try_encode().expect("request head");
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, &initial)
                    .try_headers(Boundary::More, frame::Block::End)
                    .expect("request frame"),
            )
            .expect("request admission");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Head { .. })
        ));
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, b"x")
                    .try_data(Boundary::More)
                    .expect("request DATA frame"),
            )
            .expect("request DATA admission");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Data { .. })
        ));
        conn.transfer().drain(usize::MAX);
        let value = vec![b'a'; len];
        let fields = Fields::new(&[Entry::new(b"x", &value)]).encode_never();
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, &fields)
                    .try_headers(Boundary::End, frame::Block::End)
                    .expect("trailer frame"),
            )
            .expect("trailer admission");
        let event = Session::new(&mut conn).try_event().expect("decode input");
        if len == 991 {
            assert!(matches!(
                event,
                Some(Event::Trailers {
                    head,
                    boundary: Boundary::End,
                    ..
                }) if head.fields().get(b"x") == Some(value.as_slice())
            ));
            assert!(
                Wire::new(conn.output().0)
                    .try_reset()
                    .expect("protocol wire fixture")
                    .is_none()
            );
        } else {
            assert!(matches!(
                event,
                Some(Event::StreamReset {
                    error: ErrorCode::ProtocolError,
                    validation: Some(rejected),
                    ..
                }) if rejected.admit == sark_http::field::metadata::hpack::decode::Admission::Exceeded
            ));
        }
    }
}

#[test]
fn rejects_pseudo_trailer() {
    for field in [
        Entry::new(b":method", b"GET"),
        Entry::new(b"te", b"trailers"),
        Entry::new(b"content-length", b"0"),
    ] {
        let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
        let initial = Frame::new(
            1,
            &Request::new(&[]).try_encode().expect("protocol fixture"),
        )
        .try_headers(Boundary::More, frame::Block::End)
        .expect("protocol wire fixture");
        let _ = conn
            .ingress()
            .ingest(&initial)
            .expect("initial request HEADERS frame fits ingress");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Head { .. })
        ));
        let _ = conn
            .ingress()
            .ingest(
                &session::Frame::new(1, b"x")
                    .try_data(Boundary::More)
                    .expect("protocol wire fixture"),
            )
            .expect("request DATA frame fits ingress");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::Data { .. })
        ));
        conn.transfer().drain(usize::MAX);

        let block = Fields::new(&[field])
            .try_encode()
            .expect("protocol fixture");
        let trailing = Frame::new(1, &block)
            .try_headers(Boundary::End, frame::Block::End)
            .expect("protocol wire fixture");
        let _ = conn
            .ingress()
            .ingest(&trailing)
            .expect("pseudo trailer HEADERS frame fits ingress");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::StreamReset {
                stream_id, error: ErrorCode::ProtocolError, ..
            }) if stream_id == Id::new(1).expect("fixture domain")
        ));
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
    }
}

#[test]
fn validates_continuation() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
    let block = Fields::new(&[
        Entry::new(b":scheme", b"http"),
        Entry::new(b":path", b"/"),
        Entry::new(b":authority", b"x"),
    ])
    .try_encode()
    .expect("protocol fixture");
    let split = block.len() / 2;
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block[..split])
                .try_headers(Boundary::End, frame::Block::More)
                .expect("protocol wire fixture"),
        )
        .expect("partial request HEADERS frame fits ingress");
    assert!(conn.next().is_none());
    let _ = conn
        .ingress()
        .ingest(&{
            let mut out = Vec::new();
            Continuation::new(
                Id::new(1).expect("fixture domain"),
                frame::Block::End,
                &block[split..],
            )
            .expect("remaining request bytes form a valid CONTINUATION")
            .encode(&mut out)
            .expect("frame allocation");
            out
        })
        .expect("request CONTINUATION frame fits ingress");
    assert!(conn.next().is_none());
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
}

#[test]
fn rejects_split_limit() {
    let max = Request::new(&[]).size() - 1;
    let mut conn: Connection<ServerRole> = Settings::limited(max)
        .try_connect()
        .expect("header limit fixture");
    let block = Request::new(&[]).try_encode().expect("protocol fixture");
    let split = block.len() / 2;
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block[..split])
                .try_headers(Boundary::End, frame::Block::More)
                .expect("protocol wire fixture"),
        )
        .expect("partial oversized HEADERS frame fits ingress");
    assert!(conn.next().is_none());
    let _ = conn
        .ingress()
        .ingest(&{
            let mut out = Vec::new();
            Continuation::new(
                Id::new(1).expect("fixture domain"),
                frame::Block::End,
                &block[split..],
            )
            .expect("remaining oversized bytes form a valid CONTINUATION")
            .encode(&mut out)
            .expect("frame allocation");
            out
        })
        .expect("oversized CONTINUATION frame fits ingress");
    assert!(conn.next().is_none());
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
}
